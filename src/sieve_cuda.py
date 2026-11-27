"""Kernels CUDA para inicializar e marcar um segmento de candidatos."""

import numpy as np
from numba import cuda, int64


THREADS_PER_BLOCK = 128


@cuda.jit
def initialize_kernel(flags, length):
    """Cada thread inicializa uma posição; índice i representa start + i."""
    i = cuda.grid(1)
    if i < length:
        # 1 = candidato a primo; 0 = composto (marcado em uma fase futura).
        flags[i] = 1


@cuda.jit
def mark_composites_kernel(start, end, flags, base_primes, prime_count):
    """Cada thread percorre os múltiplos de um primo-base."""
    prime_index = cuda.grid(1)
    if prime_index < prime_count:
        p = base_primes[prime_index]
        first = ((start + p - 1) // p) * p
        if first < p * p:
            first = p * p

        for number in range(first, end + 1, p):
            index = number - start
            cuda.atomic.and_(flags, index, 0)



def initialize_segment(start, end):
    """Cria flags int32 para [start, end], ignorando valores abaixo de 2."""
    start = max(start, 2)
    length = end - start + 1

    if length <= 0:
        return start, cuda.device_array(0, dtype=np.int32)

    flags = cuda.device_array(length, dtype=np.int32)

    threads = THREADS_PER_BLOCK
    blocks = (length + threads - 1) // threads
    initialize_kernel[blocks, threads](flags, length)

    return start, flags


def mark_composites(start, end, flags, base_primes):
    """Marca no segmento os múltiplos dos primos-base e retorna as flags."""
    primes = [p for p in base_primes if 2 <= p and p * p <= end]
    if not primes or end < start:
        return flags

    device_primes = cuda.to_device(np.asarray(primes, dtype=np.int64))
    threads = 128
    blocks = (len(primes) + threads - 1) // threads
    mark_composites_kernel[blocks, threads](
        start, end, flags, device_primes, len(primes)
    )
    return flags


@cuda.jit
def reduce_segment_kernel(start, flags, length, partial_sums, partial_counts):
    """Calcula uma soma e uma contagem parciais por bloco."""
    thread = cuda.threadIdx.x
    index = cuda.grid(1)
    stride = cuda.gridsize(1)
    local_sum = int64(0)
    local_count = int64(0)

    while index < length:
        if flags[index] != 0:
            local_sum += int64(start + index)
            local_count += 1
        index += stride

    sums = cuda.shared.array(THREADS_PER_BLOCK, dtype=int64)
    counts = cuda.shared.array(THREADS_PER_BLOCK, dtype=int64)
    sums[thread] = local_sum
    counts[thread] = local_count
    cuda.syncthreads()

    offset = THREADS_PER_BLOCK // 2
    while offset > 0:
        if thread < offset:
            sums[thread] += sums[thread + offset]
            counts[thread] += counts[thread + offset]
        cuda.syncthreads()
        offset //= 2

    if thread == 0:
        partial_sums[cuda.blockIdx.x] = sums[0]
        partial_counts[cuda.blockIdx.x] = counts[0]


@cuda.jit
def finish_reduction_kernel(partial_sums, partial_counts, partial_count,
                            result_sum, result_count):
    """Combina os parciais de todos os blocos em um único resultado."""
    thread = cuda.threadIdx.x
    local_sum = int64(0)
    local_count = int64(0)

    index = thread
    while index < partial_count:
        local_sum += partial_sums[index]
        local_count += partial_counts[index]
        index += THREADS_PER_BLOCK

    sums = cuda.shared.array(THREADS_PER_BLOCK, dtype=int64)
    counts = cuda.shared.array(THREADS_PER_BLOCK, dtype=int64)
    sums[thread] = local_sum
    counts[thread] = local_count
    cuda.syncthreads()

    offset = THREADS_PER_BLOCK // 2
    while offset > 0:
        if thread < offset:
            sums[thread] += sums[thread + offset]
            counts[thread] += counts[thread + offset]
        cuda.syncthreads()
        offset //= 2

    if thread == 0:
        result_sum[0] = sums[0]
        result_count[0] = counts[0]


def reduce_segment(start, end, flags):
    """Retorna (soma, quantidade) dos candidatos que restaram no segmento."""
    length = end - start + 1
    if length <= 0:
        return 0, 0

    blocks = (length + THREADS_PER_BLOCK - 1) // THREADS_PER_BLOCK
    partial_sums = cuda.device_array(blocks, dtype=np.int64)
    partial_counts = cuda.device_array(blocks, dtype=np.int64)
    reduce_segment_kernel[blocks, THREADS_PER_BLOCK](
        start, flags, length, partial_sums, partial_counts
    )

    result_sum = cuda.device_array(1, dtype=np.int64)
    result_count = cuda.device_array(1, dtype=np.int64)
    finish_reduction_kernel[1, THREADS_PER_BLOCK](
        partial_sums, partial_counts, blocks, result_sum, result_count
    )
    cuda.synchronize()
    return int(result_sum.copy_to_host()[0]), int(result_count.copy_to_host()[0])


def sum_primes_in_range_cuda(start, end, base_primes):
    """Executa inicialização, marcação e redução e retorna (soma, quantidade)."""
    effective_start, flags = initialize_segment(start, end)
    mark_composites(effective_start, end, flags, base_primes)
    return reduce_segment(effective_start, end, flags)
