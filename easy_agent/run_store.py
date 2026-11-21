"""Local, transactional checkpoints and audit records for workflow runs."""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import dataclass, replace
from functools import cached_property
from hashlib import sha256
from heapq import heapify
from itertools import chain
import json
from pathlib import Path
import sqlite3
from threading import Lock, local
from time import perf_counter, time
from typing import Any, Literal, Mapping

from ._checkpoint import _delta, _dump, _expand, _msgpack, _unpack
from ._runtime import _ApprovalWait, _Retry, _RunState, _SyncLoop, _WorkItem
from .errors import GraphValidationError, LoggingError, ResultError, _safe_error
from .events import EventStore
from .info import Info


_TERMINAL = frozenset({"SUCCEEDED", "FAILED", "CANCELLED", "INTERRUPTED"})
_EVENT_NULLS = dict.fromkeys((
    "span_id", "parent_span_id", "node_id", "node_execution_id", "attempt",
    "delivery_id", "cause_event_id", "fork_group_id", "session_id", "round_index", "tool_call_id",
))


@dataclass(frozen=True)
class ApprovalDecision:
    approval_id: str
    digest: str
    decision: Literal["approved", "rejected"]
    reviewer: str
    permissions: frozenset[str]

    def __post_init__(self) -> None:
        for value in (self.approval_id, self.digest, self.reviewer):
            if not isinstance(value, str) or not value.strip():
                raise ValueError("审批 ID、内容摘要和审批人必须是非空字符串")
        if self.decision not in ("approved", "rejected"):
            raise ValueError("decision 必须是 approved 或 rejected")
        if not isinstance(self.permissions, (set, frozenset)) or any(
            not isinstance(permission, str) or not permission.strip() for permission in self.permissions
        ):
            raise TypeError("permissions 必须是非空权限字符串的集合")
        object.__setattr__(self, "permissions", frozenset(self.permissions))


@dataclass(frozen=True)
class ApprovalRequest:
    approval_id: str
    node_path: str
    permission: str
    expires_at: float | None
    info: Info[Any]

    @property
    def digest(self) -> str:
        return self.info.content_hash


@dataclass(frozen=True)
class RunStatus:
    run_id: str
    status: str
    budgets: Mapping[str, int]
    outputs: tuple[Info[Any], ...]
    approval: ApprovalRequest | None = None
    error_type: str | None = None
    active_node: str | None = None


@dataclass(frozen=True)
class RunCheckpoint:
    checkpoint_id: int
    status: str
    next_nodes: tuple[str, ...]
    budgets: Mapping[str, int]
    error_type: str | None


def _snapshot(state: _RunState, outputs: tuple[Info[Any], ...], known: set[str]):
    infos = {info.id: info for info in outputs if info.id not in known}

    def ref(info):
        if info is None:
            return None
        if info.id not in known:
            infos.setdefault(info.id, info)
        return info.id

    def work(item):
        if item is not None:
            ref(item.info)
            return item.checkpoint_data

    now, monotonic = time(), perf_counter()
    claimed = tuple(state.claimed.values())
    snapshot = {
        "format": 1,
        "budgets": state.budget_counts(),
        "ready": [work(item) for item in (*state.admitted.values(), *state.ready)],
        "claimed": work(claimed[0]) if claimed else None,
        "active_node": state.plan.nodes[claimed[0].node_id].name if claimed else None,
        "delayed": [[work(retry.item), now + retry.ready_at - monotonic, retry.delay]
                    for retry in sorted(state.delayed)],
        "waiting": (
            {**vars(state.waiting), "item": work(state.waiting.item)} if state.waiting else None
        ),
        "candidates": [[node, ref(info)] for node, info in state.candidates],
        "automatic_join_group": state.automatic_join_group,
        "join_buffers": [[list(key), {source: ref(info) for source, info in bucket.items()}]
                         for key, bucket in state.join_buffers.items()],
        "completed_joins": [list(key) for key in sorted(state.completed_joins)],
        "joined_infos": [
            [[group, [list(item) for item in refs]], ref(info)]
            for (group, refs), info in state.joined_infos.items()
        ],
        "decisions": dict(state.decisions),
        "outputs": [ref(info) for info in state.outputs],
        "error_type": state.error_type,
        "completion_sequence": state.completion_sequence,
        "reception_sequence": state.reception_sequence,
    }
    if len(claimed) > 1:
        snapshot["claimed_tail"] = [work(item) for item in claimed[1:]]
    return snapshot, infos


def _restore(plan, run_id, status, snapshot, events, read_info) -> _RunState:
    def ref(info_id):
        return None if info_id is None else read_info(info_id)

    def work(data):
        return None if data is None else _WorkItem(**{**data, "info": ref(data["info"])})

    now, monotonic = time(), perf_counter()
    waiting = snapshot["waiting"]
    claimed = [work(item) for item in (snapshot["claimed"], *snapshot.get("claimed_tail", ())) if item]
    delayed = [
        _Retry(work(item), monotonic + max(0.0, wall_time - now), delay, i)
        for i, (item, wall_time, delay) in enumerate(snapshot["delayed"])
    ]
    heapify(delayed)
    return _RunState(
        plan, run_id, events, **snapshot["budgets"], status=status,
        ready=deque(work(item) for item in snapshot["ready"]),
        claimed={item.execution_id: item for item in claimed},
        delayed=delayed,
        waiting=(
            _ApprovalWait(**{**waiting, "item": work(waiting["item"])}) if waiting else None
        ),
        candidates=[(node, ref(info)) for node, info in snapshot["candidates"]],
        automatic_join_group=snapshot.get("automatic_join_group"),
        join_buffers={tuple(key): {source: ref(info) for source, info in bucket.items()}
                      for key, bucket in snapshot["join_buffers"]},
        completed_joins={tuple(key) for key in snapshot["completed_joins"]},
        joined_infos={(group, tuple(tuple(item) for item in refs)): ref(info)
                      for (group, refs), info in snapshot["joined_infos"]},
        decisions=snapshot["decisions"],
        outputs=[ref(info) for info in snapshot["outputs"]],
        error_type=snapshot["error_type"],
        completion_sequence=snapshot["completion_sequence"],
        reception_sequence=snapshot["reception_sequence"],
    )


def _snapshot_info_ids(snapshot):
    for item in chain(snapshot["ready"], snapshot.get("claimed_tail", ())):
        yield item["info"]
    if snapshot["claimed"] is not None:
        yield snapshot["claimed"]["info"]
    if snapshot["waiting"] is not None:
        yield snapshot["waiting"]["item"]["info"]
    for item, _, _ in snapshot["delayed"]:
        yield item["info"]
    for _, bucket in snapshot["join_buffers"]:
        yield from (info_id for info_id in bucket.values() if info_id is not None)
    for _, info_id in chain(snapshot["candidates"], snapshot["joined_infos"]):
        yield info_id
    yield from snapshot["outputs"]


@dataclass(frozen=True)
class _CheckpointWrite:
    run_id: str
    status: str
    image: dict[str, Any]
    info_rows: tuple[tuple[str, str, str | bytes], ...]
    event_rows: tuple[tuple[str, int, str | bytes], ...]
    config_rows: tuple[tuple[str, str], ...]
    history: bool
    create: tuple | None
    before: tuple[_CheckpointWrite, ...] = ()

    @cached_property
    def snapshot(self) -> str:
        return _dump(self.image)


class _StoreWriter:
    def __init__(self, store):
        self.store = store
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="easy-agent-sqlite")
        self.session = None
        self.users = 0

    def _run(self, fn, args):
        if self.session is None:
            session = self.store._session()
            session.__enter__()
            self.session = session
        return fn(*args)

    async def call(self, fn, *args):
        future = asyncio.get_running_loop().run_in_executor(self.pool, self._run, fn, args)
        cancelled = False
        while True:
            try:
                result = await asyncio.shield(future)
                break
            except asyncio.CancelledError:
                if future.cancelled():
                    raise
                cancelled = True
        if cancelled:
            raise asyncio.CancelledError()
        return result

    def _close(self):
        self.session.__exit__(None, None, None)

    async def close(self):
        try:
            if self.session is not None:
                await self.call(self._close)
        finally:
            self.pool.shutdown(wait=True)


class _SyncSession:
    def __init__(self, store):
        self.writer = store._write_session()
        self.runner = None

    def run(self, coroutine):
        if self.runner is None:
            runner = _SyncLoop()
            try:
                runner.run(self.writer.__aenter__())
            except BaseException:
                coroutine.close()
                runner.close()
                raise
            self.runner = runner
        return self.runner.run(coroutine)

    def close(self):
        if self.runner is not None:
            with closing(self.runner) as runner:
                runner.run(self.writer.__aexit__(None, None, None))


def _wal_fixed(version: tuple[int, ...]) -> bool:
    return version >= (3, 51, 3) or version[:2] == (3, 50) and version >= (3, 50, 7) or (
        version[:2] == (3, 44) and version >= (3, 44, 6)
    )


class RunStore:
    """SQLite storage on one host. The database contains the workflow's Info data."""

    def __init__(self, path: str | Path, *, codec: Literal["json", "msgpack"] = "json") -> None:
        if codec not in ("json", "msgpack"):
            raise ValueError("codec 必须是 json 或 msgpack")
        self._msgpack = _msgpack() if codec == "msgpack" else None
        self.path = Path(path).resolve()
        new_database = not self.path.exists()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._locks = self.path.with_name(self.path.name + ".locks")
        self._locks.mkdir(exist_ok=True)
        self._connections = local()
        self._writer_lock = Lock()
        self._writer = None
        with self._connect() as connection:
            if new_database and _wal_fixed(sqlite3.sqlite_version_info):
                connection.execute("PRAGMA journal_mode=WAL").fetchone()
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS easy_agent_runs (
                    run_id TEXT PRIMARY KEY, workflow TEXT NOT NULL,
                    revision TEXT NOT NULL, fingerprint TEXT NOT NULL,
                    options TEXT NOT NULL, status TEXT NOT NULL, snapshot TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS easy_agent_run_infos (
                    run_id TEXT NOT NULL, info_id TEXT NOT NULL, data TEXT NOT NULL,
                    PRIMARY KEY (run_id, info_id)
                );
                CREATE TABLE IF NOT EXISTS easy_agent_events (
                    run_id TEXT NOT NULL, sequence INTEGER NOT NULL, data TEXT NOT NULL,
                    PRIMARY KEY (run_id, sequence)
                );
                CREATE TABLE IF NOT EXISTS easy_agent_event_configs (
                    digest TEXT PRIMARY KEY, data TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS easy_agent_run_checkpoints (
                    run_id TEXT NOT NULL, checkpoint_id INTEGER NOT NULL,
                    status TEXT NOT NULL, snapshot TEXT NOT NULL,
                    PRIMARY KEY (run_id, checkpoint_id)
                );
            """)

    @contextmanager
    def _session(self):
        try:
            current = getattr(self._connections, "current", None)
            if current is not None:
                yield current
                return
            with closing(sqlite3.connect(self.path)) as connection:
                connection.row_factory = sqlite3.Row
                connection.execute("PRAGMA synchronous=FULL")
                if connection.execute("PRAGMA journal_mode").fetchone()[0] == "delete":
                    connection.execute("PRAGMA journal_mode=TRUNCATE").fetchone()
                self._connections.current = connection
                try:
                    yield connection
                finally:
                    del self._connections.current
        except sqlite3.Error:
            raise _safe_error(LoggingError, "无法读写运行存储") from None

    @contextmanager
    def _connect(self):
        with self._session() as connection, connection:
            yield connection

    @contextmanager
    def session(self):
        """Reuse the calling thread's connection and synchronous resume resources."""
        with self._session():
            if getattr(self._connections, "sync_session", None) is not None:
                yield self
                return
            with closing(_SyncSession(self)) as session:
                self._connections.sync_session = session
                try:
                    yield self
                finally:
                    del self._connections.sync_session

    def _run_sync(self, coroutine):
        session = getattr(self._connections, "sync_session", None)
        return asyncio.run(coroutine) if session is None else session.run(coroutine)

    @asynccontextmanager
    async def _write_session(self):
        with self._writer_lock:
            if self._writer is None:
                self._writer = _StoreWriter(self)
            writer = self._writer
            writer.users += 1
        try:
            yield writer.call
        finally:
            with self._writer_lock:
                writer.users -= 1
                last = writer.users == 0
                if last:
                    self._writer = None
            if last:
                await writer.close()

    @contextmanager
    def _claim(self, run_id: str):
        if (not isinstance(run_id, str) or len(run_id) != 32
                or any(char not in "0123456789abcdef" for char in run_id)):
            raise _safe_error(ResultError, "无效 run_id")
        # A separate lock database uses the OS lifetime of the connection.
        # The actual checkpoint database remains available to readers and writers.
        try:
            lock = sqlite3.connect(self._locks / run_id, timeout=0)
            try:
                lock.execute("BEGIN IMMEDIATE")
            except BaseException:
                lock.close()
                raise
        except sqlite3.Error:
            raise _safe_error(GraphValidationError, "运行正被推进或无法取得运行锁", run_id=run_id) from None
        with closing(lock):
            yield

    def _load(self, run_id: str, *, include_snapshot: bool = True) -> dict[str, Any]:
        columns = "*" if include_snapshot else "workflow, revision, fingerprint, options"
        with self._connect() as connection:
            row = connection.execute(
                f"SELECT {columns} FROM easy_agent_runs WHERE run_id = ?", (run_id,),
            ).fetchone()
        if row is None:
            raise _safe_error(ResultError, "运行记录不存在", run_id=run_id)
        record = dict(row)
        if include_snapshot:
            record["snapshot"] = json.loads(record["snapshot"])
            if record["snapshot"].get("format") != 1:
                raise _safe_error(ResultError, "运行检查点格式不兼容", run_id=run_id)
        record["options"] = json.loads(record["options"])
        return record

    def _prepare(self, state, infos, events, known, *, create=None) -> _CheckpointWrite:
        keep_checkpoint = not state.claimed or state.status in _TERMINAL
        try:
            snapshot, records = _snapshot(state, infos, known)
            if keep_checkpoint:
                pending = (*state.admitted.values(), *state.ready, *(retry.item for retry in state.delayed))
                if state.waiting is not None:
                    pending = (state.waiting.item, *pending)
                snapshot["next_nodes"] = [] if state.status in _TERMINAL else [
                    state.plan.nodes[item.node_id].name for item in pending
                ]
            info_rows = tuple((state.run_id, key, self._encode(info.to_dict())) for key, info in records.items())
            config_rows = {}
            event_rows = tuple(
                (state.run_id, event["commit_sequence"], self._encode(_compact_event(event, config_rows)))
                for event in events
            )
        except (TypeError, ValueError, RecursionError):
            raise _safe_error(LoggingError, "检查点数据无法序列化", run_id=state.run_id) from None
        return _CheckpointWrite(
            state.run_id, state.status, snapshot, info_rows, event_rows, tuple(config_rows.items()),
            keep_checkpoint, create,
        )

    def _encode(self, value) -> str | bytes:
        if self._msgpack is not None:
            try:
                return self._msgpack.packb(value)
            except self._msgpack.MsgpackEncodeError:
                pass  # JSON also represents Python integers outside MessagePack's 64-bit range.
        return _dump(value)

    def _save(self, write: _CheckpointWrite) -> None:
        failure = False
        with self._connect() as connection:
            if not write.before:
                self._write_head(connection, write)
                latest = self._latest_checkpoint(connection, write.run_id) if write.history else None
                self._append_records(connection, (write,), latest)
                return
            connection.execute("BEGIN IMMEDIATE")
            latest = None
            if write.history or any(previous.history for previous in write.before):
                latest = self._latest_checkpoint(connection, write.run_id)
            latest = self._append_records(connection, write.before, latest)
            connection.execute("SAVEPOINT checkpoint_tail")
            try:
                self._write_head(connection, write)
                self._append_records(connection, (write,), latest)
            except sqlite3.Error:
                # Preserve the completed prefix if beginning the next step or publishing fails.
                connection.execute("ROLLBACK TO checkpoint_tail")
                self._write_head(connection, replace(write.before[-1], create=write.create))
                failure = True
            connection.execute("RELEASE checkpoint_tail")
        if failure:
            raise _safe_error(LoggingError, "无法读写运行存储", run_id=write.run_id)

    def _write_head(self, connection, write: _CheckpointWrite) -> None:
        if write.create is not None:
            connection.execute(
                "INSERT INTO easy_agent_runs VALUES (?, ?, ?, ?, ?, ?, ?)",
                (write.run_id, *write.create, write.status, write.snapshot),
            )
        else:
            connection.execute(
                "UPDATE easy_agent_runs SET status = ?, snapshot = ? WHERE run_id = ?",
                (write.status, write.snapshot, write.run_id),
            )

    def _latest_checkpoint(self, connection, run_id):
        row = connection.execute(
            "SELECT checkpoint_id, status, snapshot FROM easy_agent_run_checkpoints "
            "WHERE run_id = ? ORDER BY checkpoint_id DESC LIMIT 1", (run_id,),
        ).fetchone()
        return (0, None, None) if row is None else (row[0], row[1], json.loads(row[2]))

    def _append_records(self, connection, writes, latest):
        for statement, attr in (
            ("INSERT OR IGNORE INTO easy_agent_run_infos VALUES (?, ?, ?)", "info_rows"),
            ("INSERT OR IGNORE INTO easy_agent_event_configs VALUES (?, ?)", "config_rows"),
            ("INSERT INTO easy_agent_events VALUES (?, ?, ?)", "event_rows"),
        ):
            rows = [getattr(write, attr) for write in writes if getattr(write, attr)]
            if rows:
                connection.executemany(statement, chain.from_iterable(rows))
        if latest is None:
            return None
        checkpoint_id, status, image = latest
        history = []
        for write in writes:
            if write.history and (write.status != status or write.image != image):
                checkpoint_id += 1
                status, image = write.status, write.image
                history.append((checkpoint_id, write))
        if history:
            connection.executemany(
                "INSERT INTO easy_agent_run_checkpoints VALUES (?, ?, ?, ?)", self._history_rows(history),
            )
        return checkpoint_id, status, image

    @staticmethod
    def _history_rows(history):
        base_id, first = history[0]
        last_id = history[-1][0]
        for checkpoint_id, write in history:
            snapshot = (
                _delta(base_id, first.image, write.image)
                if len(history) >= 8 and base_id < checkpoint_id < last_id else write.snapshot
            )
            yield write.run_id, checkpoint_id, write.status, snapshot

    def _load_checkpoint(self, run_id: str, checkpoint_id: int) -> tuple[str, dict[str, Any]]:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT status, snapshot FROM easy_agent_run_checkpoints WHERE run_id = ? AND checkpoint_id = ?",
                (run_id, checkpoint_id),
            ).fetchone()
            if row is None:
                raise _safe_error(ResultError, "运行中的检查点不存在", run_id=run_id)
            snapshot = json.loads(row["snapshot"])
            if snapshot["format"] == 2:
                anchor = connection.execute(
                    "SELECT snapshot FROM easy_agent_run_checkpoints WHERE run_id = ? AND checkpoint_id = ?",
                    (run_id, snapshot["base"]),
                ).fetchone()
                snapshot = _expand(snapshot, json.loads(anchor[0]) if anchor is not None else None)
        return row["status"], snapshot

    def history(self, run_id: str) -> tuple[RunCheckpoint, ...]:
        """List committed checkpoints, newest first."""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT checkpoint_id, status, snapshot FROM easy_agent_run_checkpoints "
                "WHERE run_id = ? ORDER BY checkpoint_id", (run_id,),
            ).fetchall()
        history = []
        anchor = None
        for row in rows:
            snapshot = json.loads(row["snapshot"])
            if snapshot["format"] == 2:
                snapshot = _expand(snapshot, anchor)
            else:
                anchor = snapshot
            history.append(RunCheckpoint(
                row["checkpoint_id"], row["status"], tuple(snapshot["next_nodes"]),
                snapshot["budgets"], snapshot["error_type"],
            ))
        return tuple(reversed(history))

    def _find_infos(self, run_id, info_ids, *, required=True):
        ids = tuple(dict.fromkeys(info_ids))
        if not ids:
            return {}
        infos = {}
        with self._connect() as connection:
            for offset in range(0, len(ids), 256):
                batch = ids[offset:offset + 256]
                placeholders = ",".join("?" for _ in batch)
                for row in connection.execute(
                    f"SELECT info_id, data FROM easy_agent_run_infos WHERE run_id = ? AND info_id IN ({placeholders})",
                    (run_id, *batch),
                ):
                    infos[row[0]] = Info._from_checkpoint(_unpack(row[1]))
        if required and len(infos) != len(ids):
            raise _safe_error(ResultError, "运行中的 Info 不存在", run_id=run_id)
        return infos

    def get_info(self, run_id: str, info_id: str) -> Info[Any]:
        return self._find_infos(run_id, (info_id,))[info_id]

    def get_run(self, run_id: str) -> RunStatus:
        with self._session():
            record = self._load(run_id)
            snapshot = record["snapshot"]
            pending = snapshot["waiting"]
            approval_info = () if pending is None else (pending["item"]["info"],)
            infos = self._find_infos(run_id, chain(snapshot["outputs"], approval_info))
            approval = None
            if pending is not None:
                approval = ApprovalRequest(
                    pending["approval_id"], pending["node_path"], pending["permission"],
                    pending["expires_at"], infos[pending["item"]["info"]],
                )
            return RunStatus(
                run_id, record["status"], snapshot["budgets"],
                tuple(infos[info_id] for info_id in snapshot["outputs"]),
                approval, snapshot["error_type"], snapshot["active_node"],
            )

    def logs(self, *, run_id: str, **filters: Any) -> list[dict[str, Any]]:
        return _CheckpointEvents(self).query(run_id=run_id, **filters)


def _compact_event(event, configs):
    data = {
        key: value for key, value in event.items()
        if value is not None and key not in ("run_id", "trace_id", "local_sequence", "commit_sequence", "worker_id")
    }
    if not data["info_ids"]:
        del data["info_ids"]
    if event["event_type"] == "GraphRunStarted" and "config" in event["data"]:
        record = dict(event["data"])
        config = _dump(record.pop("config"), sort_keys=True)
        digest = sha256(config.encode("utf-8")).hexdigest()
        configs[digest] = config
        data["config_digest"] = digest
        data["data"] = record
    return data


class _CheckpointEvents(EventStore):
    """Buffer a transition's events until its checkpoint commits."""

    def __init__(self, store: RunStore, run_id: str | None = None) -> None:
        super().__init__(store.path.parent)
        self._store = store
        self.pending: list[dict[str, Any]] = []
        if run_id is not None:
            with store._connect() as connection:
                self._sequences[run_id] = connection.execute(
                    "SELECT COALESCE(MAX(sequence), 0) FROM easy_agent_events WHERE run_id = ?", (run_id,),
                ).fetchone()[0]

    def _write_event(self, _run_id: str, event: dict[str, Any]) -> None:
        self.pending.append(event)

    def _read_events(self, run_id: str):
        with self._store._connect() as connection:
            for row in connection.execute(
                "SELECT sequence, data FROM easy_agent_events WHERE run_id = ? ORDER BY sequence", (run_id,),
            ):
                event = _unpack(row["data"])
                if "run_id" in event:  # Full events from existing databases.
                    yield event
                    continue
                digest = event.pop("config_digest", None)
                if digest is not None:
                    event["data"]["config"] = json.loads(connection.execute(
                        "SELECT data FROM easy_agent_event_configs WHERE digest = ?", (digest,),
                    ).fetchone()[0])
                yield {
                    **_EVENT_NULLS, "worker_id": "coordinator", "info_ids": [],
                    "run_id": run_id, "trace_id": run_id,
                    "local_sequence": row["sequence"], "commit_sequence": row["sequence"], **event,
                }
