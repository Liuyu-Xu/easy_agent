"""Advance a stored run with the same coordinator used by in-memory Graphs."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack, asynccontextmanager, nullcontext
from dataclasses import asdict, replace
from functools import partial
from hashlib import sha256
import json
from time import time
from uuid import uuid4

from ._checkpoint import _dump
from ._runtime import _RunState, _initial_work, _is_local_run
from .errors import (
    ConfigurationError, EasyAgentError, GraphValidationError, LoggingError, PermissionDeniedError,
    ResultError, UnsupportedFeatureError, _safe_error,
)
from .info import Info
from .run_store import (
    ApprovalDecision, ApprovalRequest, RunStatus, RunStore, _CheckpointEvents, _TERMINAL,
    _restore, _snapshot_info_ids,
)


_MAX_STAGED_CHECKPOINTS = 32


def _compile(graph, options):
    from .graph import Graph

    if graph._execution not in {"sequential", "async"}:
        raise _safe_error(UnsupportedFeatureError, "持久化仅支持 sequential 和 async 业务节点")
    plan = graph._compile(
        for_run=True, max_steps_override=options["max_steps"], max_concurrency_override=options.get("max_concurrency"),
        max_model_requests=options["max_model_requests"], max_tool_calls=options["max_tool_calls"],
    )
    public = plan.config.public_values
    cacheable = getattr(graph.to_dict, "__func__", None) is Graph.to_dict and not any(
        node.tools for node in plan.nodes.values()
    )
    cached = graph._fingerprint_cache if cacheable else None
    if cached is not None and cached[0] == public:
        return plan, cached[1]
    exported = graph.to_dict()
    del exported["graph"]["id"], exported["graph"]["log_dir"]
    definition = {
        "structure": exported,
        "revisions": {"root": graph._revision, "subgraphs": graph._subgraph_revisions},
        "configuration": dict(public),
        "approval": {node.name: asdict(node.approval) for node in plan.nodes.values() if node.approval},
        "tools": {node.name: [tool.spec for tool in node.tools] for node in plan.nodes.values() if node.tools},
    }
    fingerprint = sha256(json.dumps(definition, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    if cacheable:
        object.__setattr__(graph, "_fingerprint_cache", (public, fingerprint))
    return plan, fingerprint


def _require_store(store, revision):
    if not isinstance(store, RunStore):
        raise TypeError("store 必须是 RunStore")
    if revision is None:
        raise _safe_error(ConfigurationError, "持久化运行须指定工作流 revision")


def start_run(graph, inputs, store, options) -> str:
    _require_store(store, graph._revision)
    if not isinstance(inputs, list) or any(not isinstance(info, Info) for info in inputs):
        raise TypeError("Graph 输入必须为 Info 列表")
    run_id = uuid4().hex
    with store._session(), graph._run_scope():
        state, create = _new_state(graph, inputs, store, run_id, options)
        store._save(store._prepare(state, (), (), set(), create=create))
    return run_id


def _new_state(graph, inputs, store, run_id, options):
    plan, fingerprint = _compile(graph, options)
    if len(inputs) != len(plan.start_ids):
        raise _safe_error(GraphValidationError, "输入数量与入口数量不一致")
    state = _RunState(plan, run_id, _CheckpointEvents(store), status="READY", ready=_initial_work(plan, inputs))
    return state, (graph._workflow_name, graph._revision, fingerprint, _dump(options))


def _load_plan(graph, record, run_id):
    if (record["workflow"], record["revision"]) != (graph._workflow_name, graph._revision):
        raise _safe_error(ConfigurationError, "工作流名称或版本不匹配", run_id=run_id)
    plan, fingerprint = _compile(graph, record["options"])
    if record["fingerprint"] != fingerprint:
        raise _safe_error(ConfigurationError, "工作流定义或有效配置发生变化", run_id=run_id)
    return plan


def _check_fork(graph, store, new_input):
    _require_store(store, graph._revision)
    if new_input is not None and not isinstance(new_input, Info):
        raise TypeError("new_input 必须是 Info")


def fork_run(graph, run_id, checkpoint_id, store, new_input) -> str:
    _check_fork(graph, store, new_input)
    branch_id = uuid4().hex
    with store._session(), graph._run_scope():
        record = store._load(run_id, include_snapshot=False)
        plan, create = _fork_plan(graph, record, run_id)
        state, inherited = _fork_state(store, plan, run_id, checkpoint_id, branch_id, new_input)
        store._save(store._prepare(state, inherited, state.events.pending, set(), create=create))
    return branch_id


def _fork_plan(graph, record, run_id):
    plan = _load_plan(graph, record, run_id)
    create = (record["workflow"], record["revision"], record["fingerprint"], _dump(record["options"]))
    return plan, create


def _fork_state(store, plan, run_id, checkpoint_id, branch_id, new_input):
    status, snapshot = store._load_checkpoint(run_id, checkpoint_id)
    if not snapshot["next_nodes"]:
        raise _safe_error(ResultError, "请选择有后续节点的检查点", run_id=run_id)
    events = _CheckpointEvents(store)
    inherited = store._find_infos(run_id, _snapshot_info_ids(snapshot))
    state = _restore(plan, branch_id, status, snapshot, events, inherited.__getitem__)
    # A fork inherits the automatic merge buckets already keyed by the source run.
    state.automatic_join_group = state.automatic_join_group or run_id
    if state.waiting is not None:
        state.ready.appendleft(replace(state.waiting.item, execution_id=None))
        state.waiting = None
    if new_input is not None:
        if len(state.ready) != 1 or state.delayed or state.decisions:
            raise _safe_error(ResultError, "替换输入须有唯一待执行节点且尚无审批决定", run_id=run_id)
        item = state.ready[0]
        updated = Info._runtime_info(
            new_input, schema_id=new_input.schema_id, schema_version=new_input.schema_version,
            labels=new_input.labels, parent_ids=(item.info.id,), origin_kind="fork_input",
            run_id=branch_id, producer_node_id=None, producer_execution_id=None,
        )
        state.ready[0] = replace(item, info=updated)

    parents = {parent for info in inherited.values() for parent in info.parent_ids} - inherited.keys()
    seen = set(inherited)
    while parents:
        seen.update(parents)
        loaded = store._find_infos(run_id, parents, required=False)
        inherited.update(loaded)
        parents = {parent for info in loaded.values() for parent in info.parent_ids} - seen

    state.status = "READY"
    events.append(
        branch_id, "RunForked", category="audit",
        data={"source_run_id": run_id, "source_checkpoint_id": checkpoint_id,
              "input_replaced": new_input is not None},
    )
    return state, tuple(inherited.values())


def _apply_decision(state: _RunState, decision: ApprovalDecision | None) -> bool:
    if decision is not None:
        previous = state.decisions.get(decision.approval_id)
        if previous is not None:
            if previous["permission"] not in decision.permissions:
                raise _safe_error(PermissionDeniedError, "审批人缺少该审批权限", run_id=state.run_id)
            if any(previous[key] != getattr(decision, key) for key in ("digest", "reviewer", "decision")):
                raise _safe_error(ResultError, "该审批已记录不同决定", run_id=state.run_id)
            return state.waiting is None

    pending = state.waiting
    if pending is None:
        if decision is not None:
            raise _safe_error(ResultError, "此运行没有对应的待审批请求", run_id=state.run_id)
        return True
    digest = pending.item.info.content_hash
    expired = pending.expires_at is not None and time() >= pending.expires_at
    if decision is None:
        if not expired:
            return False
        outcome, reviewer = "expired", None
    else:
        if pending.approval_id != decision.approval_id or digest != decision.digest:
            raise _safe_error(ResultError, "审批 ID 或内容摘要不匹配", run_id=state.run_id)
        if pending.permission not in decision.permissions:
            raise _safe_error(PermissionDeniedError, "审批人缺少该审批权限", run_id=state.run_id)
        if expired:
            raise _safe_error(ResultError, "审批已到期", run_id=state.run_id)
        outcome, reviewer = decision.decision, decision.reviewer

    resolution = {
        "decision": outcome, "reviewer": reviewer,
        "digest": digest, "permission": pending.permission,
    }
    state.decisions[pending.approval_id] = resolution
    state.ready.appendleft(replace(pending.item, decision=outcome))
    state.waiting = None
    state.status = "RUNNING"
    state.events.append(
        state.run_id, "ApprovalResolved", category="audit", node_id=pending.item.node_id,
        node_execution_id=pending.item.execution_id, info_ids=[pending.item.info.id],
        data={**resolution, "approval_id": pending.approval_id, "node_path": pending.node_path},
    )
    return True


def _status(state: _RunState) -> RunStatus:
    pending = state.waiting
    approval = None if pending is None else ApprovalRequest(
        pending.approval_id, pending.node_path, pending.permission, pending.expires_at, pending.item.info,
    )
    active = next(iter(state.claimed.values()), None)
    return RunStatus(
        state.run_id, state.status, state.budget_counts(), tuple(state.outputs), approval, state.error_type,
        state.plan.nodes[active.node_id].name if active is not None else None,
    )


def _read_state(plan, store, run_id, record):
    events = _CheckpointEvents(store, run_id)
    snapshot = record["snapshot"]
    infos = store._find_infos(run_id, _snapshot_info_ids(snapshot))
    state = _restore(plan, run_id, record["status"], snapshot, events, infos.__getitem__)
    return state, set(infos)


async def resume_run(graph, run_id: str, store: RunStore, decision: ApprovalDecision | None) -> RunStatus:
    _require_store(store, graph._revision)
    if decision is not None and not isinstance(decision, ApprovalDecision):
        raise TypeError("decision 必须是 ApprovalDecision")
    with nullcontext() if _is_local_run(graph) else graph._run_scope():
        async with _writing(graph, run_id, store) as (write, _):
            record = await write(store._load, run_id)
            plan = _load_plan(graph, record, run_id)
            state, known = await write(_read_state, plan, store, run_id, record)
            return await _advance(graph, store, write, state, known, record["fingerprint"], decision)


async def run_new(graph, inputs, run_id, store, options):
    _require_store(store, graph._revision)
    state, create = _new_state(graph, inputs, store, run_id, options)
    async with _writing(graph, run_id, store, registered=False) as (write, scope):
        return await _advance(graph, store, write, state, set(), create[2], None, create=create, scope=scope)


async def advance_fork(graph, run_id, checkpoint_id, store, new_input):
    _check_fork(graph, store, new_input)
    branch_id = uuid4().hex
    with nullcontext() if _is_local_run(graph) else graph._run_scope():
        async with _writing(graph, branch_id, store, registered=False) as (write, scope):
            record = await write(partial(store._load, include_snapshot=False), run_id)
            plan, create = _fork_plan(graph, record, run_id)
            state, inherited = await write(_fork_state, store, plan, run_id, checkpoint_id, branch_id, new_input)
            return await _advance(
                graph, store, write, state, set(), create[2], None, create=create, scope=scope, inherited=inherited,
            )


@asynccontextmanager
async def _writing(graph, run_id, store, *, registered=True):
    with ExitStack() as scope:
        if registered:
            scope.enter_context(store._claim(run_id))
        if _is_local_run(graph):
            with store._session():
                yield _write_direct, scope
        else:
            async with store._write_session() as write:
                yield write, scope


async def _write_direct(operation, *args):
    return operation(*args)


async def _advance(
    graph, store, write, state, known, fingerprint, decision, *, create=None, scope=None, inherited=(),
):
    events, run_id = state.events, state.run_id
    lock = asyncio.Lock()
    pending_infos = {}
    staged = []
    write_failure = None
    last_checkpoint = None

    async def checkpoint(infos, defer):
        nonlocal last_checkpoint, write_failure, create
        pending_infos.update((info.id, info) for info in infos if info.id not in known)
        async with lock:
            if write_failure is not None:
                raise write_failure
            if not defer and len(state.admitted) + len(state.claimed) > 1:
                # Let admissions and call reservations already runnable in this loop turn join the commit.
                await asyncio.sleep(0)
            if state.status in {"FAILED", "CANCELLED"} and (state.admitted or state.claimed):
                return  # The coordinator clears in-flight work before saving the terminal state.
            event_count = len(events.pending)
            try:
                prepared = store._prepare(state, tuple(pending_infos.values()), events.pending, known)
                saved_state = (prepared.status, prepared.image)
                if prepared.info_rows or event_count or saved_state != last_checkpoint:
                    staged.append(prepared)
                    last_checkpoint = saved_state
                    for _, info_id, _ in prepared.info_rows:
                        known.add(info_id)
                        pending_infos.pop(info_id, None)
                    del events.pending[:event_count]
                state.checkpoint_pending = bool(staged)
                if staged and (not defer or len(staged) >= _MAX_STAGED_CHECKPOINTS):
                    batch = replace(staged[-1], before=tuple(staged[:-1]), create=create)
                    if create is not None and batch.status == "RUNNING":
                        scope.enter_context(store._claim(run_id))
                    create = None
                    staged.clear()
                    state.checkpoint_pending = False
                    await write(store._save, batch)
            except LoggingError as failure:
                write_failure = failure
                raise

    state.save_checkpoint = checkpoint
    if not _apply_decision(state, decision) or state.status in _TERMINAL:
        return _status(state)
    if state.claimed:
        state.status = "INTERRUPTED"
        state.error_type = "InterruptedAttempt"
        for item in state.claimed.values():
            events.append(run_id, "GraphRunInterrupted", node_id=item.node_id,
                          node_execution_id=item.execution_id, attempt=item.attempt,
                          data={"node_path": state.plan.nodes[item.node_id].name, **state.budget_counts()})
        await state.checkpoint()
        return _status(state)

    try:
        if create is not None:
            await state.checkpoint(*inherited, defer=True)
        if state.status == "READY":
            graph._log_run_started(state.plan, run_id, (item.info for item in state.ready), events, fingerprint)
        else:
            events.append(run_id, "GraphRunResumed", data=state.budget_counts())
        state.status = "RUNNING"
        await state.checkpoint(defer=True)
        outputs = await graph._run_plan(state)
        if state.status != "WAITING_APPROVAL":
            state.outputs = outputs
            state.status = "SUCCEEDED"
            events.append(run_id, "GraphRunSucceeded", info_ids=[item.id for item in outputs],
                          data=state.budget_counts())
            await state.checkpoint(*outputs)
    except asyncio.CancelledError:
        if state.status not in _TERMINAL:
            graph._stop_run(state, "CANCELLED")
        if state.status == "CANCELLED":
            state.claimed.clear()
            state.admitted.clear()
            await state.checkpoint()
        raise
    except LoggingError:
        # The last committed checkpoint stays authoritative if a write fails.
        raise
    except Exception as failure:
        safe = _safe_error(EasyAgentError, "持久化运行失败", run_id=run_id, cause=failure)
        graph._stop_run(state, "FAILED", safe)
        state.status = "FAILED"
        state.claimed.clear()
        state.admitted.clear()
        state.waiting = None
        state.outputs = []
        state.error_type = type(safe).__name__
        await state.checkpoint()
    finally:
        await state.close()
    return _status(state)
