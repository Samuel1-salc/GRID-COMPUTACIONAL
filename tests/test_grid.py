# Testes de integração TCP entre Master e múltiplos Workers em modelo Pull com Heartbeat.

from __future__ import annotations

import socket
<<<<<<< HEAD
import sys
import threading
from queue import Empty, Queue
from types import ModuleType
import unittest
from unittest.mock import patch

from src.master import MasterNode
from src.protocol import LineBuffer, MessageType, decode_message, encode_message
=======
import threading
import unittest

from src.master import MasterNode
from src.protocol import LineBuffer, MessageType, encode_message
>>>>>>> 9228592f05e9ee550c4f2138662b3507556b6821
from src.sequential_baseline import run_sequential_baseline
from src.task_manager import TaskState
from src.worker import WorkerNode


class TestGridIntegration(unittest.TestCase):
    def test_master_with_multiple_workers_matches_baseline(self) -> None:
        n = 120_000
        chunk_size = 7_500
        baseline = run_sequential_baseline(n)

        master = MasterNode(
            host="127.0.0.1",
            port=0,
            total_n=n,
            chunk_size=chunk_size,
            lease_timeout_sec=5.0,
            verbose=False,
        )
        master_thread = threading.Thread(target=master.start, daemon=True)
        master_thread.start()
        self.assertTrue(master.wait_ready(timeout=5.0))

        try:
            workers = [
                WorkerNode(
                    worker_id=f"w-{i}",
                    master_host="127.0.0.1",
                    master_port=master.port,
                    heartbeat_interval_sec=0.05,
                    retry_interval_sec=0.05,
                    verbose=False,
                )
                for i in range(3)
            ]
            worker_threads = [
                threading.Thread(target=w.run, daemon=True) for w in workers
            ]
            for wt in worker_threads:
                wt.start()

            self.assertTrue(master.wait_until_finished(timeout=15.0))
            for wt in worker_threads:
                wt.join(timeout=5.0)
                self.assertFalse(wt.is_alive())

            summary = master.task_manager.get_summary()
            self.assertEqual(summary["total_sum"], baseline.prime_sum)
            self.assertEqual(summary["total_primes"], baseline.primes_count)
            self.assertEqual(sum(w.tasks_completed for w in workers), summary["total_tasks"])
        finally:
            master.stop()
            master_thread.join(timeout=3.0)

    def test_master_with_small_n_and_no_task_shutdown(self) -> None:
        master = MasterNode(
            host="127.0.0.1",
            port=0,
            total_n=1,
            chunk_size=10,
            lease_timeout_sec=2.0,
            verbose=False,
        )
        master_thread = threading.Thread(target=master.start, daemon=True)
        master_thread.start()
        self.assertTrue(master.wait_ready(timeout=5.0))

        try:
            worker = WorkerNode(
                worker_id="w-empty",
                master_host="127.0.0.1",
                master_port=master.port,
                verbose=False,
            )
            worker.run()
            self.assertEqual(worker.tasks_completed, 0)
            self.assertEqual(master.task_manager.total_sum, 0)
        finally:
            master.stop()
            master_thread.join(timeout=3.0)

    def test_get_task_before_register_is_rejected(self) -> None:
        master = MasterNode(
            host="127.0.0.1",
            port=0,
            total_n=100,
            chunk_size=50,
            lease_timeout_sec=5.0,
            verbose=False,
        )
        master_thread = threading.Thread(target=master.start, daemon=True)
        master_thread.start()
        self.assertTrue(master.wait_ready(timeout=5.0))

        try:
            with socket.create_connection(("127.0.0.1", master.port), timeout=2.0) as sock:
                sock.sendall(encode_message(MessageType.GET_TASK, worker_id="rogue"))
                data = sock.recv(4096)
                self.assertEqual(data, b"")

            self.assertEqual(master.task_manager.get_task(0).state, TaskState.PENDING)  # type: ignore[union-attr]
        finally:
            master.stop()
            master_thread.join(timeout=3.0)

    def test_duplicate_worker_id_disconnect_does_not_reclaim_new_session(self) -> None:
        master = MasterNode(
            host="127.0.0.1",
            port=0,
            total_n=100,
            chunk_size=30,
            lease_timeout_sec=10.0,
            verbose=False,
        )
        master_thread = threading.Thread(target=master.start, daemon=True)
        master_thread.start()
        self.assertTrue(master.wait_ready(timeout=5.0))

        try:
            s1 = socket.create_connection(("127.0.0.1", master.port), timeout=2.0)
            s2 = socket.create_connection(("127.0.0.1", master.port), timeout=2.0)
            try:
                buf1, buf2 = LineBuffer(), LineBuffer()
                s1.sendall(encode_message(MessageType.REGISTER, worker_id="dup-w"))
                self.assertEqual(buf1.feed(s1.recv(4096))[0]["type"], "REGISTERED")

                s2.sendall(encode_message(MessageType.REGISTER, worker_id="dup-w"))
                self.assertEqual(buf2.feed(s2.recv(4096))[0]["type"], "REGISTERED")

                s1.sendall(encode_message(MessageType.GET_TASK, worker_id="dup-w"))
                t1 = buf1.feed(s1.recv(4096))[0]
                self.assertEqual(t1["task_id"], 0)

                s2.sendall(encode_message(MessageType.GET_TASK, worker_id="dup-w"))
                t2 = buf2.feed(s2.recv(4096))[0]
                self.assertEqual(t2["task_id"], 1)

                # Fecha conexão antiga s1; apenas tarefa 0 deve voltar para PENDING
                s1.close()
                threading.Event().wait(0.15)
                self.assertEqual(master.task_manager.get_task(0).state, TaskState.PENDING)  # type: ignore[union-attr]
                self.assertEqual(master.task_manager.get_task(1).state, TaskState.IN_PROGRESS)  # type: ignore[union-attr]
            finally:
                s1.close()
                s2.close()
        finally:
            master.stop()
            master_thread.join(timeout=3.0)

    def test_worker_recv_next_respects_stop_on_socket_timeout(self) -> None:
        worker = WorkerNode(worker_id="w-timeout", verbose=False)

        class TimeoutSocket:
            def __init__(self) -> None:
                self.calls = 0

            def recv(self, _bufsize: int) -> bytes:
                self.calls += 1
                if self.calls >= 2:
                    worker.stop()
                raise socket.timeout("timed out")

        msg = worker._recv_next(TimeoutSocket(), LineBuffer())  # type: ignore[arg-type]
        self.assertIsNone(msg)
        self.assertTrue(worker._stop_event.is_set())

<<<<<<< HEAD
    def test_cuda_backend_finishes_before_worker_submits_result(self) -> None:
        backend_started = threading.Event()
        allow_backend_to_finish = threading.Event()
        backend_returned = threading.Event()
        responses: Queue[bytes] = Queue()
        sent_messages: list[dict[str, object]] = []
        sent_lock = threading.Lock()
        tasks_requested = 0

        def fake_cuda_sum(_start: int, _end: int, _base_primes: list[int]) -> tuple[int, int]:
            backend_started.set()
            allow_backend_to_finish.wait(timeout=5.0)
            backend_returned.set()
            return 112, 6

        class FakeSocket:
            def __enter__(self) -> "FakeSocket":
                return self

            def __exit__(self, *_args: object) -> None:
                return None

            def settimeout(self, _timeout: float) -> None:
                return None

            def sendall(self, data: bytes) -> None:
                nonlocal tasks_requested
                message = decode_message(data)
                with sent_lock:
                    sent_messages.append(message)
                if message["type"] == MessageType.REGISTER.value:
                    responses.put(encode_message(
                        MessageType.REGISTERED,
                        worker_id=message["worker_id"],
                        base_primes=[2, 3, 5],
                        lease_timeout_sec=5.0,
                    ))
                elif message["type"] == MessageType.GET_TASK.value:
                    if tasks_requested == 0:
                        tasks_requested += 1
                        responses.put(encode_message(
                            MessageType.TASK_ASSIGN,
                            task_id=0,
                            attempt_id=1,
                            start=10,
                            end=30,
                            deadline_ts=9999999999.0,
                        ))
                    else:
                        responses.put(encode_message(MessageType.NO_TASK, done=True))
                elif message["type"] == MessageType.SUBMIT_RESULT.value:
                    responses.put(encode_message(
                        MessageType.ACK,
                        task_id=message["task_id"],
                        attempt_id=message["attempt_id"],
                        accepted=True,
                    ))

            def recv(self, _size: int) -> bytes:
                try:
                    return responses.get(timeout=0.1)
                except Empty as exc:
                    raise socket.timeout() from exc

        cuda_module = ModuleType("src.sieve_cuda")
        cuda_module.sum_primes_in_range_cuda = fake_cuda_sum  # type: ignore[attr-defined]
        fake_socket = FakeSocket()
        worker = WorkerNode(
            worker_id="w-cuda-sync",
            master_host="127.0.0.1",
            master_port=5056,
            heartbeat_interval_sec=10.0,
            retry_interval_sec=0.05,
            verbose=False,
            backend="cuda",
        )
        worker_thread = threading.Thread(target=worker.run, daemon=True)

        try:
            with (
                patch.dict(sys.modules, {"src.sieve_cuda": cuda_module}),
                patch("src.worker.socket.create_connection", return_value=fake_socket),
            ):
                worker_thread.start()
                self.assertTrue(backend_started.wait(timeout=5.0))
                with sent_lock:
                    self.assertFalse(any(
                        m["type"] == MessageType.SUBMIT_RESULT.value for m in sent_messages
                    ))

                allow_backend_to_finish.set()
                worker_thread.join(timeout=5.0)

            self.assertFalse(worker_thread.is_alive())
            self.assertTrue(backend_returned.is_set())
            submit = next(
                message for message in sent_messages
                if message["type"] == MessageType.SUBMIT_RESULT.value
            )
            self.assertEqual(submit["partial_sum"], 112)
            self.assertEqual(submit["primes_count"], 6)
            self.assertEqual(worker.tasks_completed, 1)
            self.assertEqual(
                [m["type"] for m in sent_messages if m["type"] != MessageType.HEARTBEAT.value],
                ["REGISTER", "GET_TASK", "SUBMIT_RESULT", "GET_TASK"],
            )
        finally:
            allow_backend_to_finish.set()

=======
>>>>>>> 9228592f05e9ee550c4f2138662b3507556b6821

if __name__ == "__main__":
    unittest.main()
