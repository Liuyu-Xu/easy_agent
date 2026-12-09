"""Reusable single-job worker slots for synchronous callbacks."""

from concurrent.futures import ThreadPoolExecutor
import os
from threading import Lock


class _WorkerSlots:
    def __init__(self):
        self._reset()
        if hasattr(os, "register_at_fork"):
            os.register_at_fork(after_in_child=self._reset)

    def _reset(self):
        self._lock = Lock()
        self._idle = []
        self._busy = {}

    def submit(self, callback, /, *args, **kwargs):
        with self._lock:
            worker = self._idle.pop() if self._idle else ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="easy-agent-blocking",
            )
            future = worker.submit(callback, *args, **kwargs)
            self._busy[future] = worker
        future.add_done_callback(self._release)
        return future

    def _release(self, future):
        with self._lock:
            worker = self._busy.pop(future, None)
            if worker is None:
                return
            if len(self._idle) < min(32, (os.cpu_count() or 1) + 4):
                self._idle.append(worker)
                return
        worker.shutdown(wait=False)

    def retire(self, future):
        with self._lock:
            worker = self._busy.pop(future, None)
        if worker is not None:
            worker.shutdown(wait=False, cancel_futures=True)


_workers = _WorkerSlots()
