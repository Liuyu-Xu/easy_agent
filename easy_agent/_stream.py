"""Live delivery of run progress and provisional model text."""

from __future__ import annotations

import asyncio
from collections import deque
from contextvars import ContextVar


_ACTIVE_STREAM = ContextVar("easy_agent_stream", default=None)
_NODE_EVENTS = frozenset({"NodeAttemptStarted", "NodeSucceeded", "NodeFailed", "NodeTimedOut", "NodeAttemptFailed"})


class _Stream:
    def __init__(self, graph, mode):
        if mode not in {"node", "token", "both"}:
            raise ValueError("mode 必须是 node、token 或 both")
        self.graph = graph
        self.run_id = None
        self.wants_nodes = mode != "token"
        self.wants_tokens = mode != "node"
        self.items = deque()
        self.changed = asyncio.Event()
        self.space = asyncio.Event()

    def emit(self, item):
        self.items.append(item)
        self.changed.set()

    async def delta(self, node_id, execution_id, attempt, round_index, text):
        while len(self.items) >= 128:
            self.space.clear()
            await self.space.wait()
        self.emit({"type": "token", "run_id": self.run_id, "node_id": node_id,
                   "node_execution_id": execution_id, "attempt": attempt,
                   "round": round_index, "text": text})


def _attach_stream(graph, run_id):
    stream = _ACTIVE_STREAM.get()
    if stream is not None and stream.graph is graph and stream.run_id is None:
        stream.run_id = run_id


def _token_stream(run_id):
    stream = _ACTIVE_STREAM.get()
    if stream is not None and stream.wants_tokens and stream.run_id == run_id:
        return stream.delta
    return None


def _node_event(run_id, event_type, node_id, execution_id, attempt, data):
    if event_type not in _NODE_EVENTS:
        return
    stream = _ACTIVE_STREAM.get()
    if stream is not None and stream.wants_nodes and stream.run_id == run_id:
        stream.emit({"type": "node", "event_type": event_type, "run_id": run_id, "node_id": node_id,
                     "node_execution_id": execution_id, "attempt": attempt,
                     "data": dict(data or {})})


async def _astream(graph, inputs, mode, options):
    stream = _Stream(graph, mode)

    async def run():
        token = _ACTIVE_STREAM.set(stream)
        try:
            return await graph.arun(inputs, **options)
        finally:
            _ACTIVE_STREAM.reset(token)

    task = asyncio.create_task(run())
    task.add_done_callback(lambda _: stream.changed.set())
    try:
        while stream.items or not task.done():
            if stream.items:
                item = stream.items.popleft()
                stream.space.set()
                yield item
            else:
                stream.changed.clear()
                await stream.changed.wait()
        result = task.result()
        approval = getattr(result, "approval", None)
        if approval is not None and stream.wants_nodes:
            yield {"type": "node", "event_type": "ApprovalRequested", "run_id": stream.run_id,
                   "node_path": approval.node_path, "approval_id": approval.approval_id}
        yield {"type": "result", "run_id": stream.run_id, "result": result}
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        elif not task.cancelled():
            task.exception()
