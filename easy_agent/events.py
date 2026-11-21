"""Local JSONL event storage used by graph and node log views."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

from .errors import _safe_error, LoggingError


class EventStore:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory).resolve()
        self._lock = Lock()
        self._sequences: dict[str, int] = {}
        self._writers = {}

    def start_run(self, run_id: str) -> None:
        with self.open_writer(run_id):
            pass

    def append(
        self,
        run_id: str,
        event_type: str,
        *,
        category: str = "graph",
        span_id: str | None = None,
        node_id: str | None = None,
        node_execution_id: str | None = None,
        attempt: int | None = None,
        info_ids: list[str] | None = None,
        delivery_id: str | None = None,
        cause_event_id: str | None = None,
        fork_group_id: str | None = None,
        tool_call_id: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            sequence = self._sequences.get(run_id, 0) + 1
            self._sequences[run_id] = sequence
            event = {
                "event_id": uuid4().hex,
                "event_type": event_type,
                "category": category,
                "run_id": run_id,
                "trace_id": run_id,
                "span_id": span_id,
                "parent_span_id": None,
                "node_id": node_id,
                "node_execution_id": node_execution_id,
                "attempt": attempt,
                "info_ids": list(info_ids or []),
                "delivery_id": delivery_id,
                "cause_event_id": cause_event_id,
                "fork_group_id": fork_group_id,
                "session_id": None,
                "round_index": None,
                "tool_call_id": tool_call_id,
                "worker_id": "coordinator",
                "local_sequence": sequence,
                "commit_sequence": sequence,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "data": data or {},
            }
            try:
                self._write_event(run_id, event)
            except Exception:
                raise _safe_error(LoggingError,
                    "必要运行日志写入失败", run_id=run_id
                ) from None
            return event

    def _write_event(self, run_id: str, event: dict[str, Any]) -> None:
        line = json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n"
        writer = self._writers.get(run_id)
        if writer is not None:
            writer.write(line)
            return
        with self._path(run_id).open("a", encoding="utf-8") as handle:
            handle.write(line)

    @contextmanager
    def open_writer(self, run_id: str):
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            with self._lock:
                writer = self._path(run_id).open("x", encoding="utf-8")
                self._sequences[run_id] = 0
                self._writers[run_id] = writer
        except OSError:
            raise _safe_error(LoggingError, "无法创建运行日志", run_id=run_id) from None
        try:
            yield
        finally:
            try:
                with self._lock:
                    self._writers.pop(run_id).close()
            except OSError:
                raise _safe_error(LoggingError, "必要运行日志写入失败", run_id=run_id) from None

    def flush(self, run_id: str) -> None:
        try:
            with self._lock:
                writer = self._writers.get(run_id)
                if writer is not None:
                    writer.flush()
        except OSError:
            raise _safe_error(LoggingError, "必要运行日志写入失败", run_id=run_id) from None

    def _read_events(self, run_id: str):
        self.flush(run_id)
        path = self._path(run_id)
        if path.exists():
            with path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    yield json.loads(line)

    def query(
        self,
        *,
        run_id: str,
        category: str | None = None,
        node_id: str | None = None,
        node_execution_id: str | None = None,
        event_type: str | None = None,
        offset: int = 0,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if offset < 0 or limit <= 0:
            raise ValueError("offset 必须非负且 limit 必须为正数")
        filters = {
            name: value for name, value in (
                ("category", category), ("node_id", node_id),
                ("node_execution_id", node_execution_id), ("event_type", event_type),
            ) if value is not None
        }
        matched: list[dict[str, Any]] = []
        skipped = 0
        try:
            for event in self._read_events(run_id):
                if any(event[name] != value for name, value in filters.items()):
                    continue
                if skipped < offset:
                    skipped += 1
                    continue
                matched.append(event)
                if len(matched) >= limit:
                    break
        except Exception:
            raise _safe_error(LoggingError, "无法读取运行日志", run_id=run_id) from None
        return matched

    def _path(self, run_id: str) -> Path:
        safe = "".join(char for char in run_id if char.isalnum() or char in "-_")
        if safe != run_id or not safe:
            raise _safe_error(LoggingError, "run_id 包含非法字符", run_id=run_id)
        return self.directory / f"{safe}.jsonl"
