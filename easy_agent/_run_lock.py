"""Nonblocking, process-owned byte ranges for local RunStore claims."""

from contextlib import contextmanager
from hashlib import sha256
import os
from threading import Lock

if os.name == "nt":
    import msvcrt

    def _lock_range(fd, offset, acquire):
        os.lseek(fd, offset, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK if acquire else msvcrt.LK_UNLCK, 1)
else:
    import fcntl

    def _lock_range(fd, offset, acquire):
        mode = fcntl.LOCK_EX | fcntl.LOCK_NB if acquire else fcntl.LOCK_UN
        fcntl.lockf(fd, mode, 1, offset, os.SEEK_SET)


_guard = Lock()
_open_files = {}


def _reset_after_fork():
    global _guard, _open_files
    for fd, _ in _open_files.values():
        os.close(fd)
    _open_files = {}
    _guard = Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)


@contextmanager
def _claim_range(path, run_id):
    # Locks beyond EOF do not grow the file. Distinct runs can only collide
    # conservatively, by receiving a busy response until the range is released.
    offset = int.from_bytes(sha256(run_id.encode("ascii")).digest()[:8], "big") >> 1
    file_key = os.path.normcase(os.path.abspath(path))
    pid = os.getpid()
    with _guard:
        opened = file_key in _open_files
        if opened:
            fd, active = _open_files[file_key]
        else:
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
            fd, active = os.open(path, flags, 0o600), set()
        if offset in active:
            raise BlockingIOError("run already claimed")
        try:
            _lock_range(fd, offset, True)
        except OSError:
            if not opened:
                os.close(fd)
            raise
        active.add(offset)
        _open_files[file_key] = fd, active
    try:
        yield
    finally:
        if os.getpid() == pid:
            with _guard:
                try:
                    _lock_range(fd, offset, False)
                finally:
                    active.remove(offset)
                    # POSIX releases all of this process's locks on close.
                    if not active:
                        del _open_files[file_key]
                        os.close(fd)
