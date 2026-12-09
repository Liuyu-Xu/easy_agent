"""Advance a stored run with the same coordinator used by in-memory Graphs."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack, asynccontextmanager
from dataclasses import asdict, replace
from functools import partial
from hashlib import sha256
import json
from time import time
from uuid import uuid4

from ._checkpoint import _dump
from ._runtime import _RunState, _initial_ready_nodes, _seed_initial_work
from .config import _validate_int
from .errors import (
    ConfigurationError, EasyAgentError, GraphValidationError, LoggingError, PermissionDeniedError,
    ResultError, UnsupportedFeatureError, _safe_error,
)
from .events import EventStore
from .info import Info
from .run_store import (
    ApprovalDecision, ApprovalRequest, RunStatus, RunStore, _CheckpointEvents, _TERMINAL,
    _InheritedInfos, _pending_node_ids, _restore, _snapshot_info_ids,
)


_MAX_STAGED_CHECKPOINTS = 32


def _schema_contract(schema):
    if schema is None:
        return None
    contract = {"type": f"{schema.__module__}.{schema.__qualname__}"}
    export = getattr(schema, "model_json_schema", None)
    if callable(export):
        try:
            contract["json_schema"] = export()
            _dump(contract, sort_keys=True)
        except Exception:
            raise _safe_error(ConfigurationError, "无法导出持久化节点的 JSON Schema") from None
    return contract


def _compile(graph, options, *, legacy=False):
    from .graph import Graph
    from .tools import Tool

    if graph._execution not in {"sequential", "async"}:
        raise _safe_error(UnsupportedFeatureError, "持久化仅支持 sequential 和 async 业务节点")
    plan = graph._compile(
        for_run=True, max_steps_override=options["max_steps"], max_concurrency_override=options.get("max_concurrency"),
        max_model_requests=options["max_model_requests"], max_tool_calls=options["max_tool_calls"], legacy=legacy,
    )
    public = plan.config.public_values
    cacheable = not legacy and getattr(graph.to_dict, "__func__", None) is Graph.to_dict and not any(
        node.tools or node.input_schema is not None or node.output_schema is not None
        for node in plan.nodes.values()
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
    if not legacy:
        definition["node_contracts"] = {}
        for node_id, node in plan.declarations.items():
            name = plan.nodes[node_id].name
            contract = {"input_schema": _schema_contract(node.input_schema),
                        "output_schema": _schema_contract(node.output_schema)}
            if isinstance(node, Tool):
                contract["tool"] = {"name": node.tool_name, "description": node.description,
                                    "side_effect": node.side_effect}
            definition["node_contracts"][name] = contract
    fingerprint = sha256(json.dumps(definition, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    if not legacy:
        fingerprint = "v2:" + fingerprint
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
        store._save(store._prepare(state, (), state.events.pending, set(), create=create))
    return run_id


def _new_state(graph, inputs, store, run_id, options):
    plan, fingerprint = _compile(graph, options)
    if len(inputs) != len(plan.start_slots):
        raise _safe_error(GraphValidationError, "输入数量与入口数量不一致")
    state = _RunState(plan, run_id, _CheckpointEvents(store), status="READY", store_next_nodes=False)
    if any(slot.port is not None or plan.nodes[slot.node_id].relay for slot in plan.start_slots):
        state.start_inputs = tuple(inputs)
        state.pending_start_nodes = _initial_ready_nodes(plan)
    else:
        _seed_initial_work(plan, inputs, state)
    return state, (graph._workflow_name, graph._revision, fingerprint, _stored_options(options, plan))


def _stored_options(options, plan):
    return _dump({**options, "node_names": {node.node_id: node.name for node in plan.nodes.values()}})


def _load_plan(graph, record, run_id):
    if (record["workflow"], record["revision"]) != (graph._workflow_name, graph._revision):
        raise _safe_error(ConfigurationError, "工作流名称或版本不匹配", run_id=run_id)
    plan, fingerprint = _compile(graph, record["options"], legacy=not record["fingerprint"].startswith("v2:"))
    if record["fingerprint"] != fingerprint:
        raise _safe_error(ConfigurationError, "工作流定义或有效配置发生变化", run_id=run_id)
    return plan


def _check_fork(graph, store, checkpoint_id, new_input):
    _require_store(store, graph._revision)
    _validate_int("checkpoint_id", checkpoint_id)
    if new_input is not None and not isinstance(new_input, Info):
        raise TypeError("new_input 必须是 Info")


def fork_run(graph, run_id, checkpoint_id, store, new_input) -> str:
    _check_fork(graph, store, checkpoint_id, new_input)
    with store._session(), graph._run_scope():
        return _register_fork(graph, run_id, checkpoint_id, store, new_input)


def _register_fork(graph, run_id, checkpoint_id, store, new_input):
    branch_id = uuid4().hex
    record = store._load(run_id, include_snapshot=False)
    plan, create = _fork_plan(graph, record, run_id)
    state, inherited = _fork_state(graph, store, plan, run_id, checkpoint_id, branch_id, new_input)
    store._save(store._prepare(state, (), state.events.pending, set(inherited.roots),
                               create=create, inherited=inherited))
    return branch_id


async def afork_run(graph, run_id, checkpoint_id, store, new_input):
    _check_fork(graph, store, checkpoint_id, new_input)
    with graph._run_scope():
        async with store._write_session() as write:
            return await write(_register_fork, graph, run_id, checkpoint_id, store, new_input)


def _fork_plan(graph, record, run_id):
    plan = _load_plan(graph, record, run_id)
    create = (record["workflow"], record["revision"], record["fingerprint"], _stored_options(record["options"], plan))
    return plan, create


def _fork_state(graph, store, plan, run_id, checkpoint_id, branch_id, new_input):
    status, snapshot = store._load_checkpoint(run_id, checkpoint_id)
    if status in _TERMINAL or not any(_pending_node_ids(snapshot)):
        raise _safe_error(ResultError, "请选择有后续节点的检查点", run_id=run_id)
    events = _CheckpointEvents(store)
    inherited = store._find_infos(run_id, _snapshot_info_ids(snapshot))
    state = _restore(plan, branch_id, status, snapshot, events, inherited.__getitem__)
    state.store_next_nodes = False
    # A fork inherits the automatic merge buckets already keyed by the source run.
    state.automatic_join_group = state.automatic_join_group or run_id
    if state.waiting is not None:
        state.ready.appendleft(replace(state.waiting.item, execution_id=None))
        state.waiting = None
    if new_input is not None:
        pending = state.pending_start_nodes
        if len(state.ready if pending is None else pending) != 1 or state.delayed or state.decisions:
            raise _safe_error(ResultError, "替换输入须有唯一待执行节点且尚无审批决定", run_id=run_id)
        if pending is not None:
            # Resolve the input being replaced for lineage without emitting
            # deliveries for work the branch will never consume.
            state.events = EventStore(store.path.parent, mode="off")
            _seed_pending_work(graph, state)
            state.events = events
            state.reception_sequence = 0
        item = state.ready[0]
        updated = Info._runtime_info(
            new_input, schema_id=new_input.schema_id, schema_version=new_input.schema_version,
            labels=new_input.labels, parent_ids=(item.info.id,), origin_kind="fork_input",
            run_id=branch_id, producer_node_id=None, producer_execution_id=None,
        )
        state.ready[0] = replace(item, info=updated, delivery_id=item.delivery_id if pending is None else None)
        state.start_inputs = ()

    state.status = "READY"
    events.append(
        branch_id, "RunForked", category="audit",
        data={"source_run_id": run_id, "source_checkpoint_id": checkpoint_id,
              "input_replaced": new_input is not None},
    )
    return state, _InheritedInfos(run_id, tuple(inherited))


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
    state.store_next_nodes = "node_names" not in record["options"]
    return state, set(infos)


async def resume_run(graph, run_id: str, store: RunStore, decision: ApprovalDecision | None) -> RunStatus:
    _require_store(store, graph._revision)
    if decision is not None and not isinstance(decision, ApprovalDecision):
        raise TypeError("decision 必须是 ApprovalDecision")
    with graph._run_scope():
        async with _writing(run_id, store) as (write, _):
            record = await write(store._load, run_id)
            plan = _load_plan(graph, record, run_id)
            state, known = await write(_read_state, plan, store, run_id, record)
            return await _advance(graph, store, write, state, known, record["fingerprint"], decision)


async def run_new(graph, inputs, run_id, store, options):
    _require_store(store, graph._revision)
    state, create = _new_state(graph, inputs, store, run_id, options)
    async with _writing(run_id, store, registered=False) as (write, scope):
        return await _advance(graph, store, write, state, set(), create[2], None, create=create, scope=scope)


async def advance_fork(graph, run_id, checkpoint_id, store, new_input):
    _check_fork(graph, store, checkpoint_id, new_input)
    branch_id = uuid4().hex
    with graph._run_scope():
        async with _writing(branch_id, store, registered=False) as (write, scope):
            record = await write(partial(store._load, include_snapshot=False), run_id)
            plan, create = _fork_plan(graph, record, run_id)
            state, inherited = await write(_fork_state, graph, store, plan, run_id, checkpoint_id, branch_id, new_input)
            return await _advance(
                graph, store, write, state, set(inherited.roots), create[2], None,
                create=create, scope=scope, inherited=inherited,
            )


@asynccontextmanager
async def _writing(run_id, store, *, registered=True):
    with ExitStack() as scope:
        if registered:
            scope.enter_context(store._claim(run_id))
        async with store._write_session() as write:
            yield write, scope


def resume_run_sync(graph, run_id, *, store, decision=None):
    _require_store(store, graph._revision)
    if decision is not None and not isinstance(decision, ApprovalDecision):
        raise TypeError("decision 必须是 ApprovalDecision")
    with store._claim(run_id), store._session():
        record = store._load(run_id)
        plan = _load_plan(graph, record, run_id)
        state, known = _read_state(plan, store, run_id, record)
        return _advance_sync(graph, store, state, known, record["fingerprint"], decision)


def run_new_sync(graph, inputs, run_id, store, options):
    state, create = _new_state(graph, inputs, store, run_id, options)
    with store._session(), ExitStack() as scope:
        return _advance_sync(graph, store, state, set(), create[2], None, create=create, scope=scope)


def advance_fork_sync(graph, run_id, checkpoint_id, store, new_input):
    _check_fork(graph, store, checkpoint_id, new_input)
    with store._session(), ExitStack() as scope:
        record = store._load(run_id, include_snapshot=False)
        plan, create = _fork_plan(graph, record, run_id)
        state, inherited = _fork_state(graph, store, plan, run_id, checkpoint_id, uuid4().hex, new_input)
        return _advance_sync(
            graph, store, state, set(inherited.roots), create[2], None,
            create=create, scope=scope, inherited=inherited,
        )


class _CheckpointBatch:
    """Stage logical transitions until the next required durable boundary."""

    def __init__(self, store, state, known, create, scope, inherited):
        self.store, self.state, self.known = store, state, known
        self.create, self.scope, self.inherited = create, scope, inherited
        self.pending_infos = {}
        self.staged = []
        self.error = None
        self.last_checkpoint = None

    def add_infos(self, infos):
        self.pending_infos.update((info.id, info) for info in infos if info.id not in self.known)

    def stage(self, defer):
        if self.error is not None:
            raise self.error
        state = self.state
        if state.status in {"FAILED", "CANCELLED"} and (state.admitted or state.claimed):
            return None
        events = state.events.pending
        staged = self.staged
        prepared = self.store._prepare(state, tuple(self.pending_infos.values()), events, self.known,
                                       inherited=self.inherited)
        checkpoint = prepared.status, prepared.image
        if prepared.info_rows or events or checkpoint != self.last_checkpoint or self.inherited is not None:
            staged.append(prepared)
            self.inherited = None
            self.last_checkpoint = checkpoint
            for _, info_id, _, _ in prepared.info_rows:
                self.known.add(info_id)
                self.pending_infos.pop(info_id, None)
            events.clear()
        state.checkpoint_pending = bool(staged)
        if not staged or defer and len(staged) < _MAX_STAGED_CHECKPOINTS:
            return None
        batch = replace(staged[-1], before=tuple(staged[:-1]), create=self.create)
        if self.create is not None and batch.status == "RUNNING":
            self.scope.enter_context(self.store._claim(state.run_id))
        self.create = None
        staged.clear()
        state.checkpoint_pending = False
        return batch

    def commit(self, *infos, defer=False):
        self.add_infos(infos)
        batch = self.stage(defer)
        if batch is not None:
            self.store._save(batch)


def _decision_state(state, decision):
    if not _apply_decision(state, decision) or state.status in _TERMINAL:
        return "done"
    if not state.claimed:
        return "run"
    state.status = "INTERRUPTED"
    state.error_type = "InterruptedAttempt"
    for item in state.claimed.values():
        state.events.append(state.run_id, "GraphRunInterrupted", node_id=item.node_id,
                            node_execution_id=item.execution_id, attempt=item.attempt,
                            data={"node_path": state.plan.nodes[item.node_id].name, **state.budget_counts()})
    return "interrupted"


def _seed_pending_work(graph, state):
    _seed_initial_work(state.plan, state.start_inputs, state)
    graph._drain_relays(state)
    state.pending_start_nodes = None


def _begin_advance(graph, state, fingerprint):
    if state.status == "READY":
        graph._log_run_started(
            state.plan, state.run_id, state.start_inputs or (item.info for item in state.ready),
            state.events, fingerprint,
        )
        if state.pending_start_nodes is not None:
            _seed_pending_work(graph, state)
        state.start_inputs = ()
    else:
        state.events.append(state.run_id, "GraphRunResumed", data=state.budget_counts())
    state.status = "RUNNING"


def _complete_advance(state, outputs):
    state.outputs = outputs
    state.status = "SUCCEEDED"
    state.events.append(state.run_id, "GraphRunSucceeded", info_ids=[item.id for item in outputs],
                        data=state.budget_counts())


def _cancel_advance(graph, state):
    if state.status not in _TERMINAL:
        graph._stop_run(state, "CANCELLED")
    if state.status == "CANCELLED":
        state.claimed.clear()
        state.admitted.clear()
        return True
    return False


def _fail_advance(graph, state, failure):
    safe = _safe_error(EasyAgentError, "持久化运行失败", run_id=state.run_id, cause=failure)
    graph._stop_run(state, "FAILED", safe)
    state.status = "FAILED"
    state.claimed.clear()
    state.admitted.clear()
    state.waiting = None
    state.outputs = []
    state.error_type = type(safe).__name__


def _advance_sync(graph, store, state, known, fingerprint, decision, *, create=None, scope=None, inherited=None):
    batch = _CheckpointBatch(store, state, known, create, scope, inherited)
    action = _decision_state(state, decision)
    if action != "run":
        if action == "interrupted":
            batch.commit()
        return _status(state)
    try:
        if create is not None:
            batch.commit(defer=True)
        _begin_advance(graph, state, fingerprint)
        batch.commit(defer=True)
        outputs = graph._run_plan_sync(state, batch.commit)
        if state.status != "WAITING_APPROVAL":
            _complete_advance(state, outputs)
            batch.commit(*outputs)
    except asyncio.CancelledError:
        if _cancel_advance(graph, state):
            batch.commit()
        raise
    except LoggingError:
        raise
    except Exception as failure:
        _fail_advance(graph, state, failure)
        batch.commit()
    return _status(state)


async def _advance(
    graph, store, write, state, known, fingerprint, decision, *, create=None, scope=None, inherited=None,
):
    batch = _CheckpointBatch(store, state, known, create, scope, inherited)
    lock = asyncio.Lock()
    confirmed = (state.steps, state.model_requests, state.tool_calls)

    async def checkpoint(infos, defer, reservation=None):
        nonlocal confirmed
        batch.add_infos(infos)
        async with lock:
            if (reservation is not None and batch.error is None
                    and all(needed <= saved for needed, saved in zip(reservation, confirmed))):
                return
            if not defer and state.admitted:
                # Give concurrent valid reservations in this turn one commit.
                await asyncio.sleep(0)
            try:
                prepared = batch.stage(defer)
                if prepared is not None:
                    await write(store._save, prepared)
                    budgets = prepared.image["budgets"]
                    confirmed = budgets["steps"], budgets["model_requests"], budgets["tool_calls"]
            except LoggingError as failure:
                batch.error = failure
                raise

    async def confirm():
        await checkpoint((), False, (state.steps, state.model_requests, state.tool_calls))

    state.save_checkpoint = checkpoint
    state.confirm_durable = confirm
    action = _decision_state(state, decision)
    if action != "run":
        if action == "interrupted":
            await state.checkpoint()
        return _status(state)
    try:
        if create is not None:
            await state.checkpoint(defer=True)
        _begin_advance(graph, state, fingerprint)
        await state.checkpoint(defer=True)
        outputs = await graph._run_plan(state)
        if state.status != "WAITING_APPROVAL":
            _complete_advance(state, outputs)
            await state.checkpoint(*outputs)
    except asyncio.CancelledError:
        if _cancel_advance(graph, state):
            await state.checkpoint()
        raise
    except LoggingError:
        # A failed commit leaves the latest committed checkpoint authoritative.
        raise
    except Exception as failure:
        _fail_advance(graph, state, failure)
        await state.checkpoint()
    finally:
        await state.close()
    return _status(state)
