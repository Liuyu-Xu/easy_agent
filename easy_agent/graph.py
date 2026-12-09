"""Graph configuration and public execution entry points."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from contextlib import ExitStack, aclosing, closing, contextmanager
from functools import partial
from hashlib import sha256
import json
import os
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from .config import _UNSET, _normalize_name_set, _resolve_attempts, _validate_config_value, _validate_int, normalize_env_file
from .errors import EasyAgentError, GraphValidationError, OwnershipError, PermissionDeniedError, UnsupportedFeatureError, _safe_error
from .events import EventStore
from .graph_node import GraphNode, build_graph_node, iter_leaf_declarations
from .info import Info
from .node import Node, _is_async_callable
from .run_store import ApprovalDecision, RunStatus, RunStore
from .tools import Tool
from ._compiled import _CompiledGraph, _function_tool_state
from ._compiler import _CompilerMixin
from ._definition import DEFINITION_LOCK, definition_view
from ._durable import (
    _check_fork, _require_store, advance_fork, advance_fork_sync, afork_run, fork_run, resume_run, resume_run_sync,
    run_new, run_new_sync, start_run,
)
from ._graph_definition import _GraphDefinitionMixin
from ._plan import _EndRef, _Plan
from ._routing import _RoutingMixin
from ._runtime import (
    _ModelSession, _RunState, _SyncLoop, _seed_initial_work, _sync_model_driver, _sync_model_runner,
    _in_sync_loop, _validate_inputs,
)
from ._scheduler import _SchedulerMixin
from ._schema import _BUILTIN_SCHEMAS, _SchemaMixin
from ._stream import _astream, _attach_stream
from ._toolcall import _ToolCallMixin


class Graph(_GraphDefinitionMixin, _CompilerMixin, _SchedulerMixin, _RoutingMixin, _SchemaMixin, _ToolCallMixin):
    """Owns nodes and executes the workflow they declare."""

    VERSION = "0.3"

    def __init__(
        self,
        *,
        name: str | None = None,
        revision: str | None = None,
        env_file: str | os.PathLike[str] | None = None,
        execution: str = "sequential",
        provider: str | None = None,
        model: str | None = None,
        base_url: str | None = None,
        api_key_env: str | object = _UNSET,
        temperature: float | None = None,
        max_output_tokens: int | None = None,
        input_token_budget: int | None = None,
        timeout: float | None = None,
        max_attempts: int | object = _UNSET,
        retry: int | object = _UNSET,
        max_concurrency: int = 1,
        schedule: str = "fifo",
        log_dir: str | os.PathLike[str] | None = None,
        audit: Literal["jsonl", "memory", "off"] = "jsonl",
        inline_replay_safe: bool = False,
        trust_env: bool = False,
        allowed_tools: set[str] | frozenset[str] | None = None,
        allowed_permissions: set[str] | frozenset[str] | None = None,
    ) -> None:
        if name is not None and (
            not isinstance(name, str) or not name.isidentifier() or name.startswith("_")
        ):
            raise ValueError("Graph 名称必须是公开标识符")
        if revision is not None and (
            name is None or not isinstance(revision, str) or not revision.strip()
        ):
            raise ValueError("指定 revision 时须提供图名称和非空版本字符串")
        if execution not in {"sequential", "async", "multiprocess", "hybrid", "auto"}:
            raise ValueError(f"未知 execution：{execution}")
        if schedule not in {"fifo", "critical_path"} or schedule == "critical_path" and execution != "async":
            raise ValueError("schedule 须为 fifo，或与 async 一起使用 critical_path")
        _validate_int("max_concurrency", max_concurrency)
        if not isinstance(trust_env, bool):
            raise TypeError("trust_env 必须是 bool")
        if not isinstance(inline_replay_safe, bool):
            raise TypeError("inline_replay_safe 必须是 bool")
        if inline_replay_safe and timeout is not None:
            raise ValueError("inline_replay_safe 不能与 Graph timeout 同时启用")
        if inline_replay_safe and execution == "async":
            raise ValueError("inline_replay_safe 仅适用于 sequential 执行")
        resolved_max_attempts = _resolve_attempts(max_attempts, retry, default=3)
        declared_defaults = (
            ("provider", provider), ("model", model), ("base_url", base_url),
            ("api_key_env", None if api_key_env is _UNSET else api_key_env),
            ("timeout", timeout), ("temperature", temperature),
            ("max_output_tokens", max_output_tokens),
            ("input_token_budget", input_token_budget),
        )
        for field_name, field_value in declared_defaults:
            _validate_config_value(field_name, field_value)
        object.__setattr__(self, "_explicit_defaults", frozenset(
            key for key, value in (*declared_defaults, ("max_attempts", resolved_max_attempts
            if max_attempts is not _UNSET or retry is not _UNSET else None))
            if value is not None or key == "api_key_env" and api_key_env is not _UNSET
        ))

        object.__setattr__(self, "_api_key_env_explicit", api_key_env is not _UNSET)
        if api_key_env is _UNSET:
            api_key_env = "EASY_AGENT_API_KEY"
        object.__setattr__(self, "_graph_id", uuid4().hex)
        object.__setattr__(self, "_workflow_name", name)
        object.__setattr__(self, "_revision", revision)
        object.__setattr__(self, "_subgraph_revisions", {})
        object.__setattr__(self, "_attached", False)
        object.__setattr__(self, "_graph_node_ref", None)
        object.__setattr__(self, "_nodes", {})
        object.__setattr__(self, "_nodes_by_id", {})
        object.__setattr__(self, "_involved", False)
        object.__setattr__(self, "_nested_joins", False)
        object.__setattr__(self, "_port_edges", ())
        object.__setattr__(self, "_start_slots", None)
        object.__setattr__(self, "_end_slots", None)
        object.__setattr__(self, "_max_steps", None)
        object.__setattr__(self, "_end_ref", _EndRef(self._graph_id))
        object.__setattr__(self, "_execution", execution)
        object.__setattr__(self, "_schedule", schedule)
        object.__setattr__(self, "_trust_env", trust_env)
        object.__setattr__(self, "_inline_replay_safe", inline_replay_safe)
        object.__setattr__(self, "_topology_cache", None)
        object.__setattr__(self, "_local_topology_cache", None)
        object.__setattr__(self, "_plan_cache", {})
        object.__setattr__(self, "_plan_cache_stamp", None)
        object.__setattr__(self, "_tool_declarations_cache", None)
        object.__setattr__(self, "_native_support_cache", None)
        object.__setattr__(self, "_plan_inputs", None)
        object.__setattr__(self, "_env_cache", {})
        object.__setattr__(self, "_definition_generation", object())
        object.__setattr__(self, "_fingerprint_cache", None)
        object.__setattr__(self, "_definition_digest", None)
        object.__setattr__(self, "_env_file", normalize_env_file(env_file))
        object.__setattr__(
            self,
            "_graph_defaults",
            {
                "provider": provider,
                "model": model,
                "base_url": base_url,
                "api_key_env": api_key_env,
                "temperature": 0 if temperature is None else temperature,
                "max_output_tokens": (
                    10000 if max_output_tokens is None else max_output_tokens
                ),
                "input_token_budget": input_token_budget,
                "timeout": 180.0 if timeout is None else timeout,
                "max_attempts": resolved_max_attempts,
            },
        )
        object.__setattr__(self, "_max_concurrency", max_concurrency)
        object.__setattr__(self, "_allowed_tools", _normalize_name_set("allowed_tools", allowed_tools))
        object.__setattr__(
            self, "_allowed_permissions", _normalize_name_set("allowed_permissions", allowed_permissions)
        )
        object.__setattr__(self, "_declared_allowed_tools", None if allowed_tools is None else self._allowed_tools)
        object.__setattr__(self, "_declared_allowed_permissions",
                           None if allowed_permissions is None else self._allowed_permissions)
        log_path = log_dir if log_dir is not None else Path(".easy_agent") / "logs"
        object.__setattr__(self, "_event_store", EventStore(log_path, mode=audit))
        object.__setattr__(self, "_last_run_id", None)
        object.__setattr__(self, "_active_runs", 0)
        object.__setattr__(self, "_edit_depth", 0)
        object.__setattr__(self, "_edit_owner", None)
        object.__setattr__(self, "_edit_journal", None)
        object.__setattr__(self, "_cleanups", {})

    def validate(self) -> None:
        self._require_root()
        self._compile(
            max_steps_override=None,
            max_concurrency_override=None,
            for_run=False,
        )

    def as_node(self, name: str | None = None, *, input_count: int | None = None,
                output_count: int | None = None, input_keys: list[str] | tuple[str, ...] | None = None,
                output_keys: list[str] | tuple[str, ...] | None = None) -> GraphNode:
        """Validate and freeze this graph as a node with inferred input and output channels."""
        return build_graph_node(
            self, name, input_count=input_count, output_count=output_count,
            input_keys=input_keys, output_keys=output_keys,
        )

    @definition_view
    def compile(
        self, *, max_steps=None, max_concurrency=None, max_model_requests=None, max_tool_calls=None,
    ):
        """Freeze an in-memory plan, its account snapshot and run limits."""
        self._require_root()
        if self._execution not in {"sequential", "async"}:
            raise _safe_error(UnsupportedFeatureError, "compile 仅支持 sequential 和 async")
        if any(node._approval_spec is not None for node in iter_leaf_declarations(self)):
            raise _safe_error(UnsupportedFeatureError, "审批节点须通过持久化入口运行")
        plan = self._compile(
            max_steps_override=max_steps, max_concurrency_override=max_concurrency, for_run=True,
            max_model_requests=max_model_requests, max_tool_calls=max_tool_calls,
        )
        scopes = self._compile_topology().scopes
        tools = tuple(
            (plan.nodes[node_id].name, node, scopes.get(node_id), tool,
             tool.tool_name if isinstance(tool, Tool) else tool.__name__,
             tool._declaration_state() if isinstance(tool, Tool) else _function_tool_state(tool))
            for node_id, node in plan.declarations.items() for tool in node.tools
        )
        return _CompiledGraph(self, plan, self._definition_generation, tools, self._supports_native())

    def start_run(
        self, inputs: list[Info[Any]], *, store: RunStore, max_steps: int | None = None,
        max_model_requests: int | None = None, max_tool_calls: int | None = None,
    ) -> str:
        """Save a versioned workflow's input and budgets before executing it."""
        return start_run(self, inputs, store, {
            "max_steps": max_steps, "max_model_requests": max_model_requests, "max_tool_calls": max_tool_calls,
        })

    def resume_run(
        self, run_id: str, *, store: RunStore, decision: ApprovalDecision | None = None,
    ) -> RunStatus:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            _require_store(store, self._revision)
            if decision is not None and not isinstance(decision, ApprovalDecision):
                raise TypeError("decision 必须是 ApprovalDecision")
            return self._sync_entry(self.aresume_run, partial(resume_run_sync, self), _sync_model_driver(self.id, store._run_sync),
                                    run_id, store=store, decision=decision)
        raise RuntimeError("检测到正在运行的异步事件循环；请使用 await graph.aresume_run(...)")

    async def aresume_run(
        self, run_id: str, *, store: RunStore, decision: ApprovalDecision | None = None,
    ) -> RunStatus:
        """Advance a stored run to its next approval or terminal state."""
        return await resume_run(self, run_id, store, decision)

    def fork_run(
        self, run_id: str, checkpoint_id: int, *, store: RunStore, new_input: Info[Any] | None = None,
        advance: bool = False,
    ) -> str | RunStatus:
        """Start a separate run from a checkpoint, optionally advancing it immediately."""
        if not advance:
            return fork_run(self, run_id, checkpoint_id, store, new_input)
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            _check_fork(self, store, checkpoint_id, new_input)
            return self._sync_entry(self._advance_fork, partial(advance_fork_sync, self), _sync_model_driver(self.id, store._run_sync),
                                    run_id, checkpoint_id, store, new_input)
        raise RuntimeError("检测到正在运行的异步事件循环；请使用 await graph.afork_run(...)")

    async def _advance_fork(self, run_id, checkpoint_id, store, new_input) -> RunStatus:
        return await advance_fork(self, run_id, checkpoint_id, store, new_input)

    async def afork_run(
        self, run_id: str, checkpoint_id: int, *, store: RunStore, new_input: Info[Any] | None = None,
        advance: bool = False,
    ) -> str | RunStatus:
        """Register a checkpoint branch asynchronously and optionally advance it."""
        if advance:
            return await self._advance_fork(run_id, checkpoint_id, store, new_input)
        return await afork_run(self, run_id, checkpoint_id, store, new_input)

    def run(
        self,
        inputs: list[Info[Any]],
        *,
        store: RunStore | None = None,
        max_steps: int | None = None,
        max_concurrency: int | None = None,
        max_model_requests: int | None = None,
        max_tool_calls: int | None = None,
    ) -> list[Info[Any]] | RunStatus:
        """Execute once; inputs and outputs follow the declared boundary order."""
        if store is not None and not isinstance(store, RunStore):
            raise TypeError("store 必须是 RunStore")
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            if type(self) is Graph:
                _validate_inputs(inputs)
            driver = store._run_sync if isinstance(store, RunStore) else asyncio.run
            return self._sync_entry(
                self.arun, self._run_sync_native, _sync_model_driver(self.id, driver), inputs,
                max_steps=max_steps, max_concurrency=max_concurrency,
                max_model_requests=max_model_requests, max_tool_calls=max_tool_calls,
                **({"store": store} if store is not None else {}),
            )
        raise RuntimeError(
            "检测到正在运行的异步事件循环；请使用 await graph.arun(inputs)"
        )

    __call__ = run

    def model_session(self):
        """Keep model connections open across runs in one sync or async context."""
        return _ModelSession(self.id)

    async def astream(self, inputs, *, mode="node", **options):
        """Yield node progress, optional model text, then the final run result."""
        async with aclosing(_astream(self, inputs, mode, options)) as stream:
            async for item in stream:
                yield item

    def stream(self, inputs, *, mode="node", **options):
        """Synchronous iterator for the same live events as astream."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError("检测到正在运行的异步事件循环；请使用 graph.astream(...)")
        runner = _sync_model_runner(self.id)
        store = options.get("store")
        if runner is None and isinstance(store, RunStore):
            runner = store._active_sync_runner()
        with ExitStack() as scope:
            if runner is None:
                runner = scope.enter_context(closing(_SyncLoop()))
            yield from runner.iterate(self.astream(inputs, mode=mode, **options))

    def _sync_entry(self, entry, native, driver, *args, **kwargs):
        if type(self) is not Graph or self._execution != "sequential":
            return driver(entry(*args, **kwargs))
        with ExitStack() as lease:
            with DEFINITION_LOCK:
                synchronous = getattr(entry, "__func__", None) in {
                    Graph.arun, Graph.aresume_run, Graph._advance_fork,
                } and self._supports_native()
                if synchronous:
                    lease.enter_context(self._run_scope())
            if synchronous:
                return native(*args, **kwargs)
            coroutine = entry(*args, **kwargs)
            return driver(_in_sync_loop(coroutine) if self._inline_replay_safe else coroutine)

    def _supports_native(self):
        supported = self._native_support_cache
        if supported is None:
            supported = type(self) is Graph and self._execution == "sequential" and all(
                (node._approval_spec is not None or not _is_async_callable(node.process))
                and node.input_schema in _BUILTIN_SCHEMAS and node.output_schema in _BUILTIN_SCHEMAS
                for node in iter_leaf_declarations(self)
            )
            object.__setattr__(self, "_native_support_cache", supported)
        return supported

    def _run_sync_native(self, inputs, *, store=None, **options):
        initial, run_id = tuple(inputs), None
        try:
            if store is not None:
                _require_store(store, self._revision)
            run_id = uuid4().hex
            if store is not None:
                return run_new_sync(self, initial, run_id, store, options)
            with self._memory_state(initial, run_id, **options) as state:
                state.outputs = self._run_plan_sync(state)
                return state.outputs
        except Exception as exc:
            raise _safe_error(EasyAgentError, "Graph 运行失败", run_id=run_id, cause=exc) from None

    async def arun(
        self,
        inputs: list[Info[Any]],
        *,
        store: RunStore | None = None,
        max_steps: int | None = None,
        max_concurrency: int | None = None,
        max_model_requests: int | None = None,
        max_tool_calls: int | None = None,
    ) -> list[Info[Any]] | RunStatus:
        """Execute asynchronously through the same ordered boundary protocol."""
        _validate_inputs(inputs)
        if store is not None and not isinstance(store, RunStore):
            raise TypeError("store 必须是 RunStore")
        initial = tuple(inputs)
        run_id = None
        try:
            if self._execution in {"multiprocess", "hybrid", "auto"}:
                raise _safe_error(UnsupportedFeatureError,
                    f"execution={self._execution!r} 尚不支持；当前仅支持 sequential 和 async"
                )
            with self._run_scope():
                if store is not None:
                    _require_store(store, self._revision)
                run_id = uuid4().hex
                _attach_stream(self, run_id)
                if store is not None:
                    return await run_new(self, initial, run_id, store, {
                        "max_steps": max_steps, "max_concurrency": max_concurrency,
                        "max_model_requests": max_model_requests, "max_tool_calls": max_tool_calls,
                    })
                return await self._arun_frozen(
                    initial,
                    run_id=run_id,
                    max_steps=max_steps,
                    max_concurrency=max_concurrency,
                    max_model_requests=max_model_requests,
                    max_tool_calls=max_tool_calls,
                )
        except Exception as exc:
            raise _safe_error(
                EasyAgentError, "Graph 运行失败", run_id=run_id, cause=exc,
            ) from None

    async def _arun_frozen(
        self,
        inputs: tuple[Info[Any], ...],
        *,
        run_id: str,
        **options,
    ) -> list[Info[Any]]:
        with self._memory_state(inputs, run_id, **options) as state:
            try:
                state.outputs = await self._run_plan(state)
                return state.outputs
            finally:
                await state.close()

    @contextmanager
    def _memory_state(self, inputs, run_id, *, max_steps=None, max_concurrency=None,
                      max_model_requests=None, max_tool_calls=None, plan=None):
        state: _RunState | None = None
        with self._event_store.open_writer(run_id):
            object.__setattr__(self, "_last_run_id", run_id)
            try:
                if plan is None:
                    plan = self._compile(
                        max_steps_override=max_steps, max_concurrency_override=max_concurrency,
                        for_run=True, max_model_requests=max_model_requests, max_tool_calls=max_tool_calls,
                    )
                if len(inputs) != len(plan.start_slots):
                    raise _safe_error(GraphValidationError,
                        f"输入数量 {len(inputs)} 与入口数量 {len(plan.start_slots)} 不匹配")
                if plan.has_approval:
                    raise _safe_error(UnsupportedFeatureError, "审批节点须通过持久化入口运行", run_id=run_id)
                self._log_run_started(
                    plan, run_id, inputs, self._event_store,
                    self._topology_digest(plan) if self._event_store.enabled else "",
                )
                state = _RunState(plan, run_id, self._event_store)
                _seed_initial_work(plan, inputs, state)
                self._drain_relays(state)
                yield state
                state.status = "SUCCEEDED"
                if self._event_store.enabled:
                    self._event_store.append(
                        run_id, "GraphRunSucceeded", info_ids=[info.id for info in state.outputs],
                        data=state.budget_counts(),
                    )
            except asyncio.CancelledError:
                if state is None or not state.terminal_logged:
                    self._event_store.append(
                        run_id, "GraphRunCancelled", data=state.budget_counts() if state else {},
                    )
                raise
            except Exception as exc:
                error = _safe_error(EasyAgentError, "Graph 运行失败", run_id=run_id, cause=exc)
                if isinstance(error, PermissionDeniedError):
                    self._event_store.append(
                        run_id,
                        "PermissionDenied",
                        category="audit",
                        data={"error_type": type(error).__name__},
                    )
                if state is None or not state.terminal_logged:
                    counts = state.budget_counts() if state else {}
                    self._event_store.append(
                        run_id, "GraphRunFailed", data={**counts, "error_type": type(error).__name__},
                    )
                raise error from None

    def _topology_digest(self, plan: _Plan) -> str:
        cacheable = getattr(self.to_dict, "__func__", None) is Graph.to_dict and not any(
            node.tools for node in plan.nodes.values()
        )
        if cacheable and self._definition_digest is not None:
            return self._definition_digest
        definition = json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True)
        digest = sha256(definition.encode("utf-8")).hexdigest()
        if cacheable:
            object.__setattr__(self, "_definition_digest", digest)
        return digest

    def _log_run_started(
        self, plan: _Plan, run_id: str, inputs: Iterable[Info[Any]], events: EventStore,
        topology_hash: str,
    ) -> None:
        if not events.enabled:
            return
        events.append(
            run_id, "GraphRunStarted",
            data={
                "graph_id": self.id, "graph_version": self.VERSION,
                "topology_hash": topology_hash, "execution": self._execution,
                "config": plan.config.log_view(),
                "allowed_tools": sorted(self._allowed_tools),
                "allowed_permissions": sorted(self._allowed_permissions),
            },
        )
        for secret_name, source in plan.config.secret_sources.items():
            events.append(
                run_id, "SecretReferenceResolved", category="audit",
                data={
                    "secret_reference": secret_name, "source": source,
                    "resolved": secret_name in plan.config.secret_values,
                },
            )
        for info in inputs:
            events.append(
                run_id, "InfoConsumed", info_ids=[info.id],
                data={"content_hash": info.content_hash, "schema_id": info.schema_id,
                      "origin_kind": info.origin_kind},
            )

    def logs(
        self,
        *,
        run_id: str | None = None,
        node: Node | None = None,
        category: str | None | object = _UNSET,
        node_execution_id: str | None = None,
        event_type: str | None = None,
        offset: int = 0,
        limit: int = 100,
        store: RunStore | None = None,
    ) -> list[dict[str, Any]]:
        if store is not None:
            if not isinstance(store, RunStore):
                raise TypeError("store 必须是 RunStore")
            if run_id is None:
                raise ValueError("查询 SQLite 日志须指定 run_id")
        selected_run = self._last_run_id if run_id is None else run_id
        if selected_run is None:
            return []
        if node is not None and not isinstance(node, GraphNode) and node.owner is not self:
            raise _safe_error(OwnershipError, "只能查询当前 Graph 所属 Node 的日志")
        if category is _UNSET:
            category = "node" if node is not None else "graph"
        if category not in {None, "graph", "node", "model", "audit"}:
            raise ValueError("category 必须是 graph、node、model、audit 或 None")
        node_ids = None
        if isinstance(node, GraphNode):
            with DEFINITION_LOCK:
                node_ids = self._compile_topology().groups.get(node)
                if node_ids is None:
                    raise _safe_error(OwnershipError, "只能查询当前 Graph 及其内部 GraphNode 的日志")
        query = self._event_store.query if store is None else store.logs
        return query(
            run_id=selected_run,
            category=category,
            node_id=node.id if node is not None and node_ids is None else None,
            node_ids=node_ids,
            node_execution_id=node_execution_id,
            event_type=event_type,
            offset=offset,
            limit=limit,
        )

    def audit(
        self,
        *,
        run_id: str | None = None,
        offset: int = 0,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        return self.logs(run_id=run_id, category="audit", offset=offset, limit=limit)
