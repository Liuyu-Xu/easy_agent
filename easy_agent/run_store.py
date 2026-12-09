"""Local, transactional checkpoints and audit records for workflow runs."""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, asynccontextmanager, closing, contextmanager
from contextvars import ContextVar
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
from types import MappingProxyType
from typing import Any, Callable, Literal, Mapping

from ._checkpoint import (
    _MAX_DELTA_CHAIN, _compress_snapshot, _delta, _dump, _expand, _msgpack,
    _read_snapshot, _snapshot_size_floor, _unpack,
)
from ._run_lock import _claim_range
from ._runtime import _ApprovalWait, _Retry, _RunState, _SyncLoop, _WorkItem
from .errors import GraphValidationError, LoggingError, ResultError, _safe_error
from .events import EventStore
from .info import Info
from .config import _validate_int


_TERMINAL = frozenset({"SUCCEEDED", "FAILED", "CANCELLED", "INTERRUPTED"})
_EVENT_NULLS = dict.fromkeys((
    "span_id", "parent_span_id", "node_id", "node_execution_id", "attempt",
    "delivery_id", "cause_event_id", "fork_group_id", "session_id", "round_index", "tool_call_id",
))


def _references_previous(frame, checkpoint_id, previous_id):
    base = frame.get("base")
    return (frame.get("previous") is True and type(base) is int
            and 0 < base == checkpoint_id - 1 == previous_id)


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

    def __post_init__(self):
        object.__setattr__(self, "budgets", MappingProxyType(dict(self.budgets)))


@dataclass(frozen=True)
class RunCheckpoint:
    checkpoint_id: int
    status: str
    next_nodes: tuple[str, ...]
    budgets: Mapping[str, int]
    error_type: str | None

    def __post_init__(self):
        object.__setattr__(self, "budgets", MappingProxyType(dict(self.budgets)))


def _snapshot(state: _RunState, outputs: tuple[Info[Any], ...], known: set[str]):
    infos = {info.id: info for info in outputs if info.id not in known}

    def ref(info):
        if info is None:
            return None
        info_id = info.id
        if info_id not in known:
            infos.setdefault(info_id, info)
        return info_id

    def work(item):
        # Work items are frozen. Snapshots can share their encoded fields
        # without rebuilding the entire ready queue for every logical step.
        fields = item._checkpoint_fields
        info_id = fields["info"]
        if info_id not in known:
            infos.setdefault(info_id, item.info)
        return fields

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
    if state.start_inputs:
        snapshot["start_inputs"] = [ref(info) for info in state.start_inputs]
    if state.pending_start_nodes is not None:
        snapshot["pending_start_nodes"] = list(state.pending_start_nodes)
    return snapshot, infos


def _restore(plan, run_id, status, snapshot, events, read_info) -> _RunState:
    def ref(info_id):
        return None if info_id is None else read_info(info_id)

    def work(data):
        return None if data is None else _WorkItem(**{**data, "info": ref(data["info"])})

    now, monotonic = time(), perf_counter()
    waiting = snapshot["waiting"]
    pending_start_nodes = snapshot.get("pending_start_nodes")
    claimed = [work(item) for item in (snapshot["claimed"], *snapshot.get("claimed_tail", ())) if item]
    delayed = [
        _Retry(work(item), monotonic + max(0.0, wall_time - now), delay, i)
        for i, (item, wall_time, delay) in enumerate(snapshot["delayed"])
    ]
    heapify(delayed)
    return _RunState(
        plan, run_id, events, **snapshot["budgets"], status=status,
        ready=deque(work(item) for item in snapshot["ready"]),
        start_inputs=tuple(ref(info_id) for info_id in snapshot.get("start_inputs", ())),
        pending_start_nodes=tuple(pending_start_nodes) if pending_start_nodes is not None else None,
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
    yield from snapshot.get("start_inputs", ())


def _pending_node_ids(snapshot):
    yield from snapshot.get("pending_start_nodes", ())
    if snapshot["waiting"] is not None:
        yield snapshot["waiting"]["item"]["node_id"]
    yield from (item["node_id"] for item in snapshot["ready"])
    yield from (item["node_id"] for item, _, _ in snapshot["delayed"])


@dataclass(frozen=True)
class _InheritedInfos:
    run_id: str
    roots: tuple[str, ...]


@dataclass(frozen=True)
class _CheckpointWrite:
    run_id: str
    status: str
    image: dict[str, Any]
    info_rows: tuple[tuple[str, str, str | bytes, str], ...]
    event_rows: tuple[tuple, ...]
    config_rows: tuple[tuple[str, str], ...]
    history: bool
    create: tuple | None
    before: tuple[_CheckpointWrite, ...] = ()
    inherited: _InheritedInfos | None = None
    encode_snapshot: Callable[[dict], str | bytes] = _dump

    @cached_property
    def snapshot(self) -> str | bytes:
        return self.encode_snapshot(self.image)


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
        session, self.session = self.session, None
        session.__exit__(None, None, None)

    async def close(self):
        try:
            if self.session is not None:
                await self.call(self._close)
        finally:
            self.pool.shutdown(wait=False)

    def close_sync(self):
        try:
            if self.session is not None:
                self.pool.submit(self._close).result()
        finally:
            self.pool.shutdown(wait=True)


class _SyncSession:
    def __init__(self, store):
        self.store = store
        self.writer = None
        self.runner = None
        self.connection = None
        self.connections = ExitStack()

    def get_runner(self):
        if self.runner is None:
            self.runner = _SyncLoop()
        return self.runner

    def get_connection(self):
        if self.connection is None:
            self.connection = self.connections.enter_context(self.store._connection_scope())
        return self.connection

    def close(self):
        with self.connections:
            try:
                if self.runner is not None:
                    self.runner.close()
            finally:
                if self.writer is not None and self.store._release_writer(self.writer):
                    self.writer.close_sync()


def _wal_fixed(version: tuple[int, ...]) -> bool:
    return version >= (3, 51, 3) or version[:2] == (3, 50) and version >= (3, 50, 7) or (
        version[:2] == (3, 44) and version >= (3, 44, 6)
    )


class RunStore:
    """SQLite storage on one host. The database contains the workflow's Info data."""

    def __init__(
        self, path: str | Path, *, codec: Literal["json", "msgpack"] = "json",
        sync_mode: Literal["full", "normal"] = "full", busy_timeout_ms: int = 5000,
        snapshot_compression_threshold: int | None = None,
        info_compression_threshold: int | None = None,
    ) -> None:
        if codec not in ("json", "msgpack"):
            raise ValueError("codec 必须是 json 或 msgpack")
        if sync_mode not in ("full", "normal"):
            raise ValueError("sync_mode 必须是 full 或 normal")
        _validate_int("busy_timeout_ms", busy_timeout_ms, minimum=0)
        if busy_timeout_ms > 2**31 - 1:
            raise ValueError("busy_timeout_ms 超出 SQLite 支持的范围")
        if snapshot_compression_threshold is not None:
            _validate_int("snapshot_compression_threshold", snapshot_compression_threshold)
        if info_compression_threshold is not None:
            _validate_int("info_compression_threshold", info_compression_threshold)
        self._sync_mode = sync_mode.upper()
        self._busy_timeout_ms = busy_timeout_ms
        self._compression_threshold = snapshot_compression_threshold
        self._info_compression_threshold = info_compression_threshold
        self._msgpack = _msgpack() if codec == "msgpack" else None
        self.path = Path(path).resolve()
        try:
            new_database = self.path.stat().st_size == 0
        except FileNotFoundError:
            new_database = True
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_path = self.path.with_name(self.path.name + ".lock")
        self._connections = local()
        self._writer_lock = Lock()
        self._writer = None
        self._async_contexts = ContextVar("easy_agent_store_contexts", default=())
        journal_mode = ("WAL" if _wal_fixed(sqlite3.sqlite_version_info) else "TRUNCATE") if new_database else None
        with self._connect(journal_mode=journal_mode) as connection:
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS easy_agent_runs (
                    run_id TEXT PRIMARY KEY, workflow TEXT NOT NULL,
                    revision TEXT NOT NULL, fingerprint TEXT NOT NULL,
                    options TEXT NOT NULL, status TEXT NOT NULL, snapshot TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS easy_agent_run_infos (
                    run_id TEXT NOT NULL, info_id TEXT NOT NULL, data TEXT NOT NULL,
                    parents TEXT,
                    PRIMARY KEY (run_id, info_id)
                );
                CREATE TABLE IF NOT EXISTS easy_agent_events (
                    run_id TEXT NOT NULL, sequence INTEGER NOT NULL, data TEXT NOT NULL,
                    category TEXT, event_type TEXT, node_id TEXT, node_execution_id TEXT,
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
            self._migrate_columns(connection)

    @staticmethod
    def _migrate_columns(connection):
        required = {"easy_agent_run_infos": ("parents",),
                    "easy_agent_events": ("category", "event_type", "node_id", "node_execution_id")}

        def missing():
            for table, names in required.items():
                existing = {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}
                yield from ((table, name) for name in names if name not in existing)

        if any(missing()):
            connection.execute("BEGIN IMMEDIATE")
            for table, name in missing():
                connection.execute(f"ALTER TABLE {table} ADD COLUMN {name} TEXT")
        connection.execute("CREATE INDEX IF NOT EXISTS easy_agent_events_type ON easy_agent_events (run_id, event_type, sequence)")
        connection.execute("CREATE INDEX IF NOT EXISTS easy_agent_events_node ON easy_agent_events (run_id, node_id, sequence)")

    @contextmanager
    def _session(self, *, journal_mode=None):
        current = getattr(self._connections, "current", None)
        if current is not None:
            yield current
            return
        session = getattr(self._connections, "sync_session", None)
        if session is not None:
            yield session.get_connection()
        else:
            with self._connection_scope(journal_mode=journal_mode) as connection:
                yield connection

    @contextmanager
    def _connection_scope(self, *, journal_mode=None):
        connection = None
        try:
            connection = sqlite3.connect(self.path, timeout=self._busy_timeout_ms / 1000)
            connection.row_factory = sqlite3.Row
            connection.execute(f"PRAGMA synchronous={self._sync_mode}")
            connection.execute("PRAGMA temp_store=MEMORY")
            connection.execute("PRAGMA cache_size=-16000")
            if journal_mode is None and connection.execute("PRAGMA journal_mode").fetchone()[0] == "delete":
                journal_mode = "TRUNCATE"
            if journal_mode is not None:
                connection.execute(f"PRAGMA journal_mode={journal_mode}").fetchone()
        except sqlite3.Error:
            if connection is not None:
                connection.close()
            raise _safe_error(LoggingError, "无法读写运行存储") from None
        with closing(connection):
            self._connections.current = connection
            try:
                yield connection
            finally:
                del self._connections.current

    @contextmanager
    def _connect(self, *, journal_mode=None):
        try:
            with self._session(journal_mode=journal_mode) as connection:
                try:
                    with connection:
                        yield connection
                except BaseException:
                    if connection.in_transaction:
                        connection.rollback()
                    raise
        except sqlite3.Error:
            raise _safe_error(LoggingError, "无法读写运行存储") from None

    def __enter__(self):
        context = self.session()
        entered = context.__enter__()
        if not hasattr(self._connections, "contexts"):
            self._connections.contexts = []
        self._connections.contexts.append(context)
        return entered

    def __exit__(self, *exception):
        return self._connections.contexts.pop().__exit__(*exception)

    @contextmanager
    def session(self):
        """Reuse the calling thread's connection and synchronous resume resources."""
        if getattr(self._connections, "sync_session", None) is not None:
            yield self
            return
        with closing(_SyncSession(self)) as session:
            self._connections.sync_session = session
            try:
                yield self
            finally:
                del self._connections.sync_session

    async def __aenter__(self):
        context = self.asession()
        entered = await context.__aenter__()
        self._async_contexts.set((*self._async_contexts.get(), context))
        return entered

    async def __aexit__(self, *exception):
        contexts = self._async_contexts.get()
        self._async_contexts.set(contexts[:-1])
        return await contexts[-1].__aexit__(*exception)

    @asynccontextmanager
    async def asession(self):
        """Keep the SQLite writer available across asynchronous operations."""
        async with self._write_session():
            yield self

    def _active_sync_runner(self):
        session = getattr(self._connections, "sync_session", None)
        return session.get_runner() if session is not None else None

    def _run_sync(self, coroutine):
        try:
            runner = self._active_sync_runner()
        except BaseException:
            coroutine.close()
            raise
        return asyncio.run(coroutine) if runner is None else runner.run(coroutine)

    @asynccontextmanager
    async def _write_session(self):
        with self._writer_lock:
            if self._writer is None:
                self._writer = _StoreWriter(self)
            writer = self._writer
            writer.users += 1
            session = getattr(self._connections, "sync_session", None)
            if session is not None and session.writer is None:
                session.writer = writer
                writer.users += 1
        try:
            yield writer.call
        finally:
            if self._release_writer(writer):
                await writer.close()

    def _release_writer(self, writer):
        with self._writer_lock:
            writer.users -= 1
            if writer.users:
                return False
            self._writer = None
            return True

    @contextmanager
    def _claim(self, run_id: str):
        if (not isinstance(run_id, str) or len(run_id) != 32
                or any(char not in "0123456789abcdef" for char in run_id)):
            raise _safe_error(ResultError, "无效 run_id")
        with ExitStack() as scope:
            try:
                scope.enter_context(_claim_range(self._lock_path, run_id))
            except OSError:
                raise _safe_error(GraphValidationError, "运行正被推进或无法取得运行锁", run_id=run_id) from None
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
            record["snapshot"] = _read_snapshot(record["snapshot"])
            if record["snapshot"].get("format") != 1:
                raise _safe_error(ResultError, "运行检查点格式不兼容", run_id=run_id)
        record["options"] = json.loads(record["options"])
        return record

    def _prepare(self, state, infos, events, known, *, create=None, inherited=None) -> _CheckpointWrite:
        keep_checkpoint = not state.claimed or state.status in _TERMINAL
        try:
            snapshot, records = _snapshot(state, infos, known)
            if keep_checkpoint and state.store_next_nodes:
                pending = (*state.admitted.values(), *state.ready, *(retry.item for retry in state.delayed))
                if state.waiting is not None:
                    pending = (state.waiting.item, *pending)
                snapshot["next_nodes"] = [] if state.status in _TERMINAL else [
                    state.plan.nodes[item.node_id].name for item in pending
                ]
            info_rows = tuple(
                (state.run_id, key, _compress_snapshot(self._encode(info.to_dict()), self._info_compression_threshold),
                 _dump(info.parent_ids) if info.parent_ids else "[]")
                for key, info in records.items()
            )
            config_rows = {}
            event_rows = tuple(
                (state.run_id, event["commit_sequence"], self._encode(_compact_event(event, config_rows)),
                 event["category"], event["event_type"], event["node_id"], event["node_execution_id"])
                for event in events
            )
        except (TypeError, ValueError, RecursionError):
            raise _safe_error(LoggingError, "检查点数据无法序列化", run_id=state.run_id) from None
        return _CheckpointWrite(
            state.run_id, state.status, snapshot, info_rows, event_rows, tuple(config_rows.items()),
            keep_checkpoint, create, inherited=inherited, encode_snapshot=self._encode_snapshot,
        )

    def _encode_snapshot(self, value):
        return _compress_snapshot(self._encode(value), self._compression_threshold)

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
            if connection.in_transaction:
                connection.rollback()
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
        return (0, None, None) if row is None else (row[0], row[1], _read_snapshot(row[2]))

    def _append_records(self, connection, writes, latest):
        for write in writes:
            if write.inherited is not None:
                self._copy_lineage(connection, write.run_id, write.inherited)
        for statement, attr in (
            ("INSERT OR IGNORE INTO easy_agent_run_infos (run_id, info_id, data, parents) VALUES (?, ?, ?, ?)", "info_rows"),
            ("INSERT OR IGNORE INTO easy_agent_event_configs VALUES (?, ?)", "config_rows"),
            ("INSERT INTO easy_agent_events (run_id, sequence, data, category, event_type, node_id, node_execution_id) "
             "VALUES (?, ?, ?, ?, ?, ?, ?)", "event_rows"),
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
    def _copy_lineage(connection, branch_id, inherited):
        connection.create_function("easy_agent_info_parents", 1, lambda raw: _dump(_unpack(raw)["parent_ids"]))
        connection.execute("""
            WITH RECURSIVE lineage(id) AS (
                SELECT value FROM json_each(?)
                UNION
                SELECT parent.value
                FROM lineage
                JOIN easy_agent_run_infos AS item ON item.run_id = ? AND item.info_id = lineage.id
                JOIN json_each(COALESCE(item.parents, easy_agent_info_parents(item.data))) AS parent
            )
            INSERT OR IGNORE INTO easy_agent_run_infos (run_id, info_id, data, parents)
            SELECT ?, item.info_id, item.data, item.parents
            FROM lineage
            JOIN easy_agent_run_infos AS item ON item.run_id = ? AND item.info_id = lineage.id
        """, (_dump(inherited.roots), inherited.run_id, branch_id, inherited.run_id))

    def _history_rows(self, history):
        previous, depth = None, 0
        wide_batch = len(history) >= 8
        for checkpoint_id, write in history:
            if wide_batch and previous is not None and checkpoint_id < history[-1][0] and depth < _MAX_DELTA_CHAIN:
                frame = _delta(checkpoint_id - 1, previous, write.image)
                frame["previous"] = True
                delta = self._encode(frame)
                delta_bytes = len(delta) if isinstance(delta, bytes) or delta.isascii() else len(delta.encode("utf-8"))
                full_bytes = _snapshot_size_floor(write.image)
                full = None
                if delta_bytes * 100 > full_bytes * 85:
                    full = self._encode(write.image)
                    full_bytes = len(full) if isinstance(full, bytes) or full.isascii() else len(full.encode("utf-8"))
                if delta_bytes * 100 <= full_bytes * 85:
                    snapshot = _compress_snapshot(delta, self._compression_threshold, delta_bytes)
                    depth += 1
                else:
                    assert full is not None
                    snapshot = _compress_snapshot(full, self._compression_threshold, full_bytes)
                    depth = 0
            else:
                snapshot, depth = write.snapshot, 0
            previous = write.image
            yield write.run_id, checkpoint_id, write.status, snapshot

    def _load_checkpoint(self, run_id: str, checkpoint_id: int) -> tuple[str, dict[str, Any]]:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT status, snapshot FROM easy_agent_run_checkpoints WHERE run_id = ? AND checkpoint_id = ?",
                (run_id, checkpoint_id),
            ).fetchone()
            if row is None:
                raise _safe_error(ResultError, "运行中的检查点不存在", run_id=run_id)
            snapshot = _read_snapshot(row["snapshot"])
            if snapshot["format"] == 2:
                if snapshot.get("previous") is True:
                    snapshot = self._load_delta_chain(connection, run_id, checkpoint_id, snapshot)
                elif type(snapshot.get("base")) is not int or not 0 < snapshot["base"] < checkpoint_id:
                    raise _safe_error(ResultError, "检查点增量基准无效", run_id=run_id)
                else:
                    anchor = connection.execute(
                        "SELECT snapshot FROM easy_agent_run_checkpoints WHERE run_id = ? AND checkpoint_id = ?",
                        (run_id, snapshot["base"]),
                    ).fetchone()
                    snapshot = _expand(snapshot, _read_snapshot(anchor[0]) if anchor is not None else None)
        return row["status"], snapshot

    @staticmethod
    def _load_delta_chain(connection, run_id, checkpoint_id, snapshot):
        frames = [snapshot]
        rows = connection.execute(
            "SELECT checkpoint_id, snapshot FROM easy_agent_run_checkpoints WHERE run_id = ? "
            "AND checkpoint_id < ? AND checkpoint_id >= ? ORDER BY checkpoint_id DESC",
            (run_id, checkpoint_id, checkpoint_id - _MAX_DELTA_CHAIN),
        )
        for number, raw in rows:
            if _references_previous(snapshot, checkpoint_id, number):
                snapshot, checkpoint_id = _read_snapshot(raw), number
                if snapshot["format"] == 1:
                    for frame in reversed(frames):
                        snapshot = _expand(frame, snapshot)
                    return snapshot
                frames.append(snapshot)
            else:
                break
        raise _safe_error(ResultError, "检查点增量基准无效", run_id=run_id)

    def history(self, run_id: str) -> tuple[RunCheckpoint, ...]:
        """List committed checkpoints, newest first."""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT checkpoint_id, status, snapshot FROM easy_agent_run_checkpoints "
                "WHERE run_id = ? ORDER BY checkpoint_id", (run_id,),
            ).fetchall()
            history = []
            anchor = anchor_id = previous = previous_id = names = None
            depth = 0
            for row in rows:
                snapshot = _read_snapshot(row["snapshot"])
                if snapshot["format"] == 2:
                    if (depth < _MAX_DELTA_CHAIN and previous_id is not None and anchor_id == previous_id - depth
                            and _references_previous(snapshot, row["checkpoint_id"], previous_id)):
                        snapshot = _expand(snapshot, previous)
                        depth += 1
                    elif (snapshot.get("previous") is True or type(snapshot.get("base")) is not int
                          or snapshot["base"] != anchor_id):
                        raise _safe_error(ResultError, "检查点增量基准无效", run_id=run_id)
                    else:
                        snapshot = _expand(snapshot, anchor)
                else:
                    anchor = snapshot
                    anchor_id = row["checkpoint_id"]
                    depth = 0
                previous, previous_id = snapshot, row["checkpoint_id"]
                if "next_nodes" in snapshot:
                    next_nodes = tuple(snapshot["next_nodes"])
                elif row["status"] in _TERMINAL:
                    next_nodes = ()
                else:
                    if names is None:
                        names = self._load(run_id, include_snapshot=False)["options"].get("node_names", {})
                    try:
                        next_nodes = tuple(names[key] for key in _pending_node_ids(snapshot))
                    except KeyError:
                        raise _safe_error(ResultError, "检查点引用未知的节点", run_id=run_id) from None
                history.append(RunCheckpoint(
                    row["checkpoint_id"], row["status"], next_nodes, snapshot["budgets"], snapshot["error_type"],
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

    def query(self, *, run_id, category=None, node_id=None, node_ids=None, node_execution_id=None, event_type=None,
              offset=0, limit=100):
        if offset < 0 or limit <= 0:
            raise ValueError("offset 必须非负且 limit 必须为正数")
        if node_ids is not None and not node_ids:
            return []
        filters = {"category": category, "node_id": node_id,
                   "node_execution_id": node_execution_id, "event_type": event_type}
        conditions = [(name, value) for name, value in filters.items() if value is not None]
        try:
            with self._store._session() as connection:
                legacy = (conditions or node_ids is not None) and connection.execute(
                    "SELECT 1 FROM easy_agent_events WHERE run_id = ? AND event_type IS NULL LIMIT 1", (run_id,),
                ).fetchone() is not None
                if legacy:
                    return super().query(run_id=run_id, **filters, node_ids=node_ids, offset=offset, limit=limit)
                where = "".join(f" AND {name} = ?" for name, _ in conditions)
                arguments = [value for _, value in conditions]
                if node_ids is not None:
                    # Keep a single bound parameter for wide subgraphs.
                    where += " AND node_id IN (SELECT value FROM json_each(?))"
                    arguments.append(_dump(sorted(node_ids)))
                return list(self._read_rows(connection, run_id, where + " ORDER BY sequence LIMIT ? OFFSET ?",
                                            (*arguments, limit, offset)))
        except Exception:
            raise _safe_error(LoggingError, "无法读取运行日志", run_id=run_id) from None

    def _read_events(self, run_id: str):
        with self._store._session() as connection:
            yield from self._read_rows(connection, run_id, " ORDER BY sequence")

    @staticmethod
    def _read_rows(connection, run_id, suffix, arguments=()):
        for row in connection.execute(
            "SELECT sequence, data FROM easy_agent_events WHERE run_id = ?" + suffix, (run_id, *arguments),
        ):
            event = _unpack(row["data"])
            if "run_id" in event:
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
