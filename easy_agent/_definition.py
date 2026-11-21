"""Internal synchronization for graph and shared tool declarations."""

import asyncio
from functools import wraps
from threading import RLock, get_ident

# Shared tools may have consumers in different graphs. One short-lived lock
# avoids graph/tool lock-order inversions; no business execution uses this lock.
DEFINITION_LOCK = RLock()


def editor_identity():
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    return get_ident(), task


def definition_locked(method):
    @wraps(method)
    def locked(self, *args, **kwargs):
        with DEFINITION_LOCK:
            return method(self, *args, **kwargs)
    return locked


def definition_view(method):
    @definition_locked
    @wraps(method)
    def read(self, *args, **kwargs):
        from .graph import Graph

        graph = self if isinstance(self, Graph) else self.owner
        if graph is not None:
            graph._check_definition_access()
        return method(self, *args, **kwargs)
    return read
