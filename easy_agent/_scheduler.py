"""Sequential and asynchronous scheduling with deadline-aware resource ownership."""

from __future__ import annotations

import asyncio
from concurrent.futures import Future, TimeoutError as FutureTimeoutError
from contextlib import suppress
from dataclasses import replace
from functools import partial
from heapq import heappop, heappush
from inspect import isawaitable
from random import uniform
from time import perf_counter, sleep, time
from typing import Any
from uuid import uuid4

from .errors import (
    _AttemptDeadlineExpired, _LimitReached, ExecutionLimitError,
    NodeExecutionError, NodeTimeoutError, UnsupportedFeatureError, _safe_error,
)
from .info import Info, plain_data
from .node import Node, _is_async_callable
from ._api import ModelAttempt, bind_model_attempt
from ._definition import DEFINITION_LOCK
from ._plan import _NodePlan
from ._runtime import _ApprovalWait, _Outcome, _Retry, _RunState, _WorkItem, _on_sync_loop
from ._schema import _BUILTIN_SCHEMAS, _SchemaMixin
from ._workers import _workers


class _SchedulerMixin:
    def _run_plan_sync(self, state, checkpoint=None):
        try:
            while state.ready or state.delayed:
                self._release_delayed(state)
                if not state.ready:
                    sleep(max(0, state.delayed[0].ready_at - perf_counter()))
                    continue
                item = state.ready.popleft()
                node = state.plan.nodes[item.node_id]
                if checkpoint is not None:
                    item = replace(item, execution_id=item.execution_id or uuid4().hex)
                    if node.approval is not None and item.decision is None:
                        self._set_approval_wait(state, node, item)
                        checkpoint()
                        return []
                    state.admitted[item.execution_id] = item
                outcome = self._execute_item_sync(state, item, node, checkpoint)
                state.completion_sequence += 1
                if isinstance(outcome, _Retry):
                    heappush(state.delayed, replace(outcome, sequence=state.completion_sequence))
                    state.claimed.pop(outcome.item.execution_id, None)
                    if checkpoint is not None:
                        checkpoint()
                    continue
                outcome = self._commit_outcome(state, outcome, state.completion_sequence)
                split_outputs = self._dispatch_outcome(state, outcome)
                state.claimed.pop(outcome.node_execution_id, None)
                if checkpoint is not None:
                    checkpoint(outcome.output, *split_outputs, defer=True)
        except asyncio.CancelledError:
            self._stop_run(state, "CANCELLED")
            raise
        except BaseException as failure:
            self._stop_run(state, "FAILED", failure)
            raise
        return self._publish_results(state)

    def _execute_item_sync(self, state, item, node, checkpoint):
        execution_id = item.execution_id or uuid4().hex
        started, timeout, deadline, event_id = self._start_attempt(state, item, node, execution_id, item.attempt)
        try:
            if self._claim_attempt(state, node, item, execution_id, checkpoint is not None):
                checkpoint()
            if checkpoint is None and not node.replay_safe and not node.is_tool:
                state.events.flush(state.run_id)
            self._validate_schema(item.info, node.input_schema, "输入", state.run_id)
            self._check_deadline(deadline)
            if node.approval is not None:
                result = Info._from_fields((("decision", item.decision), ("input", item.info)))
            else:
                if node.is_tool:
                    state.reserve_tool_calls()
                    (checkpoint or (lambda: state.events.flush(state.run_id)))()
                    self._check_deadline(deadline)
                if node.inline:
                    result = node.process(item.info)
                else:
                    future = self._register_blocking_future(
                        state, _workers.submit(node.process, item.info), execution_id=execution_id, attempt=item.attempt,
                    )
                    try:
                        result = future.result(timeout=max(0.0, deadline - perf_counter()))
                    except FutureTimeoutError:
                        if not future.done():
                            future.cancel()
                            raise _AttemptDeadlineExpired() from None
                        # The callback itself can raise TimeoutError.
                        result = future.result()
            self._check_deadline(deadline)
            if not isinstance(result, Info):
                raise _safe_error(NodeExecutionError, f"节点 {node.name} 的 process() 必须返回 Info", run_id=state.run_id)
            normalized = self._validate_schema(result, node.output_schema, "输出", state.run_id)
            output = self._formalize_output(
                input_info=item.info, returned=result, normalized_info=normalized,
                run_id=state.run_id, node_id=item.node_id, node_execution_id=execution_id,
            )
            return _Outcome(item, node, output, execution_id, event_id, item.attempt, started, deadline)
        except (Exception, asyncio.CancelledError) as failure:
            return self._attempt_failed(state, item, node, execution_id, started, timeout, failure)

    async def _run_plan(self, state: _RunState) -> list[Info[Any]]:
        plan = state.plan
        if state.completions is None:
            state.completions = asyncio.Queue()
        ready = state.ready
        task_nodes: dict[asyncio.Task, str] = {}
        active_by_node: dict[str, int] = {}
        state.inline_on_loop = self._inline_replay_safe and _on_sync_loop()
        run_limit = 1 if self._execution == "sequential" else plan.config.max_concurrency
        draining_for_approval = False

        def completed(task):
            state.completion_sequence += 1
            state.completions.put_nowait((state.completion_sequence, task))

        watchdog = asyncio.create_task(self._stall_watchdog(state)) if state.trace_enabled else None
        try:
            while ready or task_nodes or state.delayed:
                self._release_delayed(state)
                slots = run_limit - len(task_nodes)
                if (not draining_for_approval and plan.priority is not None and state.ready_needs_order
                        and len(ready) > slots > 0):
                    ordered = sorted(ready, key=lambda item: plan.priority[item.node_id], reverse=True)
                    ready.clear()
                    ready.extend(ordered)
                    state.ready_needs_order = False
                queued = len(ready)
                for _ in range(queued):
                    if len(task_nodes) >= run_limit:
                        break
                    item = ready.popleft()
                    node_plan = plan.nodes[item.node_id]
                    node_limit = node_plan.max_parallelism or plan.config.max_concurrency
                    active = active_by_node.get(item.node_id, 0)
                    if active >= node_limit:
                        state.enqueue(node_plan, item)
                        continue
                    if state.save_checkpoint is not None:
                        item = replace(item, execution_id=item.execution_id or uuid4().hex)
                        if node_plan.approval is not None and item.decision is None:
                            if task_nodes:
                                ready.appendleft(item)
                                state.ready_needs_order = True
                                draining_for_approval = True
                                break
                            self._set_approval_wait(state, node_plan, item)
                            await state.checkpoint()
                            return []
                        state.admitted[item.execution_id] = item
                    task = asyncio.create_task(self._execute_item(state, item))
                    state.owned_tasks.add(task)
                    task.add_done_callback(completed)
                    task_nodes[task] = item.node_id
                    active_by_node[item.node_id] = active + 1
                # A due retry can wake the coordinator without occupying a business slot.
                if state.checkpoint_pending and not state.admitted and state.completions.empty():
                    await state.checkpoint()
                delay = max(0.0, state.delayed[0].ready_at - perf_counter()) if state.delayed else None
                try:
                    sequence, task = await asyncio.wait_for(state.completions.get(), timeout=delay)
                except asyncio.TimeoutError:
                    continue
                node_id = task_nodes.pop(task)
                active_by_node[node_id] -= 1
                try:
                    outcome = task.result()
                except asyncio.CancelledError:
                    if state.terminal_error is not None:
                        raise state.terminal_error
                    raise
                finally:
                    state.owned_tasks.discard(task)
                if isinstance(outcome, _Retry):
                    # Backoff does not hold a concurrency slot.
                    heappush(state.delayed, replace(outcome, sequence=sequence))
                    state.claimed.pop(outcome.item.execution_id, None)
                    await state.checkpoint()
                    continue
                outcome = self._commit_outcome(state, outcome, sequence)
                split_outputs = self._dispatch_outcome(state, outcome)
                state.claimed.pop(outcome.node_execution_id, None)
                await state.checkpoint(outcome.output, *split_outputs, defer=True)
        except asyncio.CancelledError:
            self._enter_terminal(state, "CANCELLED")
            raise
        except BaseException as exc:
            self._enter_terminal(state, "FAILED", exc)
            raise
        finally:
            try:
                if state.status in {"CANCELLED", "FAILED"}:
                    self._stop_run(state, state.status, state.terminal_error)
            finally:
                await self._drain_run(state, watchdog)

        return self._publish_results(state)

    async def _drain_run(self, state, watchdog):
        if watchdog is not None:
            watchdog.cancel()
            await asyncio.gather(watchdog, return_exceptions=True)
        # A stopped coordinator must also observe failures already queued
        # as done; pending-only cleanup leaves sibling failures unhandled.
        for task in tuple(state.owned_tasks):
            if task.done():
                if not task.cancelled():
                    task.exception()
                state.owned_tasks.discard(task)
        pending = state.owned_tasks
        with state.blocking_lock:
            blocked = any(not future.done() for future in state.blocking_futures)
        if pending or blocked:
            self._retain_cleanup(state)
            for task in pending:
                task.cancel()
            # Finite cleanup and forceful isolation remain specification
            # dependencies. Shield keeps repeated cancellation from erasing
            # actual ownership; done callbacks release leases on exit.
            if pending:
                await asyncio.shield(
                    asyncio.gather(*pending, return_exceptions=True)
                )


    def _set_approval_wait(self, state: _RunState, node_plan: _NodePlan, item: _WorkItem) -> None:
        spec = node_plan.approval
        assert spec is not None
        request = _ApprovalWait(
            uuid4().hex, node_plan.name, spec.permission,
            None if spec.expires_in is None else time() + spec.expires_in, item,
        )
        state.waiting = request
        state.status = "WAITING_APPROVAL"
        state.events.append(
            state.run_id, "ApprovalRequested", category="audit", node_id=item.node_id,
            node_execution_id=item.execution_id, info_ids=[item.info.id],
            data={
                "approval_id": request.approval_id, "node_path": request.node_path,
                "permission": request.permission, "expires_at": request.expires_at,
                "digest": item.info.content_hash,
            },
        )

    async def _execute_item(
        self, state: _RunState, item: _WorkItem
    ) -> _Outcome | _Retry:
        node_plan = state.plan.nodes[item.node_id]
        execution_id = item.execution_id or uuid4().hex
        attempt = item.attempt
        started_at, timeout, deadline, event_id = self._start_attempt(state, item, node_plan, execution_id, attempt)
        business: asyncio.Task | None = None
        try:
            if self._claim_attempt(state, node_plan, item, execution_id, state.save_checkpoint is not None):
                await state.confirm_checkpoint()
            if state.status != "RUNNING":
                raise state.terminal_error or asyncio.CancelledError()
            if state.save_checkpoint is None and not node_plan.replay_safe and (
                node_plan.input_schema is not None
                or not node_plan.is_tool and getattr(node_plan.process, "__func__", None) is not Node.process
            ):
                state.events.flush(state.run_id)
            async def call_process():
                normalized = await self._check_schema(
                    state, item.info, node_plan.input_schema, "输入", execution_id, attempt, deadline,
                )
                if normalized is not item.info and normalized.content_hash != item.info.content_hash:
                    raise _safe_error(UnsupportedFeatureError,
                        "输入 Schema 改变了业务数据；派生 Info 来源协议尚未定稿", run_id=state.run_id,
                    )
                self._check_deadline(deadline)
                if node_plan.approval is not None:
                    return Info._from_fields((("decision", item.decision), ("input", item.info)))
                if node_plan.is_tool:
                    await state.consume_tool_call()
                    self._check_deadline(deadline)
                if not node_plan.async_process:
                    if node_plan.inline and state.inline_on_loop:
                        return node_plan.process(item.info)
                    return await self._call_blocking(
                        state, execution_id, attempt, deadline, node_plan.process, item.info,
                    )

                context = ModelAttempt(
                    run_id=state.run_id, node_id=item.node_id,
                    declaration_id=node_plan.declaration_id,
                    node_execution_id=execution_id, attempt=attempt,
                    config=node_plan.effective_config,
                    api_key=state.plan.config.secret_values.get(
                        node_plan.effective_config.get("_secret_id")
                    ),
                    deadline=deadline, output_schema=node_plan.output_schema,
                    event_store=state.events, task=asyncio.current_task(),
                    consume_model_request=state.consume_model_request,
                    clients=partial(state.clients_for_model, self.id),
                    hub_contract=node_plan.hub_contract,
                    tool_runner=(
                        partial(self._run_tool_round, state, node_plan, execution_id, attempt, deadline)
                        if node_plan.tools else None
                    ),
                    tool_specs=[descriptor.spec for descriptor in node_plan.tools],
                    map_runner=partial(self._run_map, state, execution_id, attempt, deadline),
                    is_running=lambda: state.status == "RUNNING",
                )
                with bind_model_attempt(context):
                    return await node_plan.process(item.info)

            async def execute():
                result = await call_process()
                self._check_deadline(deadline)
                if not isinstance(result, Info):
                    raise _safe_error(NodeExecutionError,
                        f"节点 {node_plan.name} 的 process() 必须返回 Info", run_id=state.run_id,
                    )
                normalized = await self._check_schema(
                    state, result, node_plan.output_schema, "输出", execution_id, attempt, deadline,
                )
                return self._formalize_output(
                    input_info=item.info, returned=result, normalized_info=normalized,
                    run_id=state.run_id, node_id=item.node_id, node_execution_id=execution_id,
                )

            business = asyncio.create_task(execute())
            state.owned_tasks.add(business)
            done, _ = await asyncio.wait({business}, timeout=max(0, deadline - perf_counter()))
            if not done:
                raise _AttemptDeadlineExpired()
            output = business.result()
            if state.status != "RUNNING":
                raise state.terminal_error or asyncio.CancelledError()
            self._check_deadline(deadline)
            return _Outcome(
                item=item, node_plan=node_plan, output=output,
                node_execution_id=execution_id, event_id=event_id,
                attempt=attempt, started_at=started_at, deadline=deadline,
            )
        except (Exception, asyncio.CancelledError) as failure:
            return self._attempt_failed(state, item, node_plan, execution_id, started_at, timeout, failure)
        finally:
            # An abandoned thread keeps its task tracked so cleanup can hold the
            # definition lease until it really returns.
            if business is not None and business.done():
                state.owned_tasks.discard(business)

    def _start_attempt(self, state, item, node_plan, execution_id, attempt):
        if attempt == 1 and state.trace_enabled:
            for event in ("NodeReady", "NodeQueued"):
                state.events.append(
                    state.run_id, event, category="node", span_id=execution_id,
                    node_id=node_plan.node_id, node_execution_id=execution_id,
                    info_ids=[item.info.id], delivery_id=item.delivery_id,
                    cause_event_id=item.cause_event_id,
                    data={"node_name": node_plan.name},
                )
        if state.status != "RUNNING":
            raise asyncio.CancelledError()
        started_at = perf_counter()
        timeout = node_plan.effective_config["timeout"]
        deadline = started_at + float(timeout)
        state.active_attempts.add(execution_id)
        if not state.trace_enabled:
            return started_at, timeout, deadline, None
        started = state.events.append(
            state.run_id, "NodeAttemptStarted", category="node",
            span_id=execution_id, node_id=item.node_id,
            node_execution_id=execution_id, attempt=attempt,
            info_ids=[item.info.id], delivery_id=item.delivery_id,
            data={"node_name": node_plan.name},
        )
        return started_at, timeout, deadline, started["event_id"]

    def _claim_attempt(self, state, node_plan, item, execution_id, durable):
        state.consume_step()
        if durable:
            state.claimed[execution_id] = state.admitted.pop(execution_id)
            schema = node_plan.input_schema
            local_schema = schema is None or (
                type(item.info) is Info and type(schema) is type and schema in _BUILTIN_SCHEMAS
                and getattr(self._validate_schema, "__func__", None) is _SchemaMixin._validate_schema
                and getattr(self._check_schema, "__func__", None) is _SchemaMixin._check_schema
            )
            combines_reservation = local_schema and (
                node_plan.approval is not None or node_plan.is_tool
                or getattr(node_plan.process, "__func__", None) is Node.process
            )
            can_replay = self._execution == "sequential" and node_plan.replay_safe
            return not (combines_reservation or can_replay)
        return False

    def _attempt_failed(self, state, item, node_plan, execution_id, started_at, timeout, failure):
        attempt = item.attempt
        if type(failure) is _LimitReached:
            exceeded = failure
            error = _safe_error(ExecutionLimitError, str(exceeded), run_id=state.run_id)
            self._enter_terminal(state, "FAILED", error)
            state.events.append(
                state.run_id, "NodeFailed", category="node",
                span_id=execution_id, node_id=item.node_id,
                node_execution_id=execution_id, attempt=attempt,
                info_ids=[item.info.id],
                data={"error_type": type(error).__name__,
                      "reason": exceeded.name, "limit": exceeded.limit, "used": exceeded.used,
                      "attempts_used": attempt},
            )
            raise error from None
        if type(failure) is _AttemptDeadlineExpired:
            with state.blocking_lock:
                running = [
                    future
                    for future, attempt_key in state.blocking_futures.items()
                    if attempt_key == (execution_id, attempt) and not future.done()
                ]
            for future in running:
                _workers.retire(future)
            thread_running = bool(running)
            error = _safe_error(NodeTimeoutError,
                f"节点 {node_plan.name} 第 {attempt} 次尝试超过 "
                f"{float(timeout):g} 秒；本次 Graph 运行停止", run_id=state.run_id
            )
            self._enter_terminal(state, "FAILED", error)
            state.events.append(
                state.run_id, "NodeTimedOut", category="node",
                span_id=execution_id, node_id=item.node_id,
                node_execution_id=execution_id, attempt=attempt,
                info_ids=[item.info.id],
                data={"timeout_seconds": timeout,
                      "duration_ms": round((perf_counter() - started_at) * 1000, 3),
                      "deadline_enforced": not thread_running,
                      "blocking_thread_still_running": thread_running},
            )
            raise error from None
        if isinstance(failure, asyncio.CancelledError):
            if not state.terminal_logged:
                state.events.append(
                    state.run_id, "NodeCancelled", category="node",
                    span_id=execution_id, node_id=item.node_id,
                    node_execution_id=execution_id, attempt=attempt,
                    info_ids=[item.info.id],
                    data={"duration_ms": round((perf_counter() - started_at) * 1000, 3)},
                )
            raise failure
        error = _safe_error(
            NodeExecutionError, "节点执行失败", run_id=state.run_id, cause=failure,
        )
        duration = round((perf_counter() - started_at) * 1000, 3)
        max_attempts = node_plan.effective_config["max_attempts"]
        retryable = bool(getattr(error, "_easy_agent_retryable", False))
        if retryable and attempt < max_attempts and state.status == "RUNNING":
            state.active_attempts.remove(execution_id)
            delay = self._backoff_delay(attempt)
            state.events.append(
                state.run_id, "NodeAttemptFailed", category="node",
                span_id=execution_id, node_id=item.node_id,
                node_execution_id=execution_id, attempt=attempt,
                info_ids=[item.info.id],
                data={"error_type": type(error).__name__,
                      "duration_ms": duration,
                      "next_attempt": attempt + 1,
                      "retry_delay_seconds": round(delay, 3)},
            )
            return _Retry(
                item=replace(item, execution_id=execution_id,
                             attempt=attempt + 1),
                ready_at=perf_counter() + delay,
                delay=delay,
            )
        state.events.append(
            state.run_id, "NodeFailed", category="node",
            span_id=execution_id, node_id=item.node_id,
            node_execution_id=execution_id, attempt=attempt,
            info_ids=[item.info.id],
            data={"error_type": type(error).__name__,
                  "duration_ms": duration,
                  "attempts_used": attempt},
        )
        raise error from None


    async def _call_blocking(self, state, execution_id, attempt, deadline, callback, /, *args, **kwargs):
        self._check_deadline(deadline)
        future = self._register_blocking_future(
            state, _workers.submit(callback, *args, **kwargs),
            execution_id=execution_id, attempt=attempt,
        )
        return await asyncio.wrap_future(future)

    async def _run_subactivities(self, state, execute, items, limit):
        if state.subactivity_slots is None:
            state.subactivity_slots = asyncio.Semaphore(state.plan.config.max_concurrency)
        pending = iter(enumerate(items))
        results = [None] * len(items)

        async def worker():
            for index, item in pending:
                async with state.subactivity_slots:
                    if state.status != "RUNNING":
                        raise asyncio.CancelledError()
                    results[index] = await execute(item)

        tasks = [asyncio.create_task(worker()) for _ in range(min(limit, len(items)))]
        state.owned_tasks.update(tasks)
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            try:
                await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))
            finally:
                state.owned_tasks.difference_update(task for task in tasks if task.done())
        return results

    async def _run_map(self, state, execution_id, attempt, deadline, mapper, limit, info):
        async_mapper = _is_async_callable(mapper)

        async def execute(value):
            self._check_deadline(deadline)
            item = Info(value)
            if async_mapper:
                result = await mapper(item)
            else:
                result = await self._call_blocking(state, execution_id, attempt, deadline, mapper, item)
                if isawaitable(result):
                    result = await result
            self._check_deadline(deadline)
            if not isinstance(result, Info):
                raise _safe_error(NodeExecutionError, "MapNode.mapper 必须返回 Info")
            return plain_data(result)

        return Info(await self._run_subactivities(
            state, execute, info.data, min(limit, 1 if self._execution == "sequential" else state.plan.config.max_concurrency),
        ))


    def _register_blocking_future(
        self, state: _RunState, future: Future, *, execution_id: str, attempt: int,
    ) -> Future:
        """Track a blocking future until it finishes, then forget it.

        Registering before awaiting keeps the definition lease alive while the
        thread still reads node declarations.
        """

        with state.blocking_lock:
            state.blocking_futures[future] = (execution_id, attempt)

        def forget(done: Future) -> None:
            with state.blocking_lock:
                del state.blocking_futures[done]

        future.add_done_callback(forget)
        return future

    @staticmethod
    def _backoff_delay(attempt: int) -> float:
        """Full-jitter exponential backoff; first retry waits 0-0.5s."""

        return uniform(0.0, min(8.0, 0.5 * (2 ** (attempt - 1))))

    async def _stall_watchdog(self, state: _RunState) -> None:
        """Report event-loop stalls so unexplained timeouts stay attributable."""

        interval, threshold = 0.05, 0.1
        expected = perf_counter() + interval
        while state.status == "RUNNING":
            await asyncio.sleep(interval)
            now = perf_counter()
            stall = now - expected
            if stall >= threshold:
                with suppress(Exception):  # Diagnostics must never fail a run.
                    state.events.append(
                        state.run_id, "EventLoopBlocked",
                        data={"stall_ms": round(stall * 1000, 3),
                              "in_flight": sorted(state.active_attempts)},
                    )
            expected = now + interval

    @staticmethod
    def _check_deadline(deadline: float) -> None:
        if perf_counter() >= deadline:
            raise _AttemptDeadlineExpired()

    def _commit_outcome(self, state: _RunState, outcome: _Outcome, sequence: int) -> _Outcome:
        if state.status != "RUNNING":
            if state.terminal_error is not None:
                raise state.terminal_error
            raise asyncio.CancelledError()
        try:
            self._check_deadline(outcome.deadline)
        except _AttemptDeadlineExpired:
            error = _safe_error(NodeTimeoutError, "候选输出提交超过尝试期限", run_id=state.run_id)
            self._enter_terminal(state, "FAILED", error)
            state.events.append(
                state.run_id, "NodeTimedOut", category="node",
                node_id=outcome.item.node_id,
                node_execution_id=outcome.node_execution_id, attempt=outcome.attempt,
                data={"completion_sequence": sequence},
            )
            raise error from None
        output, item = outcome.output, outcome.item
        if not state.trace_enabled:
            state.active_attempts.remove(outcome.node_execution_id)
            return outcome
        if output is not item.info and state.events.enabled:
            state.events.append(
                state.run_id, "InfoProduced", category="node",
                node_id=item.node_id, node_execution_id=outcome.node_execution_id,
                span_id=outcome.node_execution_id, attempt=outcome.attempt,
                info_ids=[output.id, item.info.id], cause_event_id=outcome.event_id,
                data={"content_hash": output.content_hash, "schema_id": output.schema_id},
            )
        succeeded = state.events.append(
            state.run_id, "NodeSucceeded", category="node",
            node_id=item.node_id, node_execution_id=outcome.node_execution_id,
            span_id=outcome.node_execution_id, attempt=outcome.attempt,
            info_ids=[output.id], cause_event_id=outcome.event_id,
            data={"duration_ms": round((perf_counter() - outcome.started_at) * 1000, 3),
                  "completion_sequence": sequence},
        )
        state.active_attempts.remove(outcome.node_execution_id)
        event_id = succeeded["event_id"]
        if event_id == outcome.event_id:
            return outcome
        return _Outcome(item, outcome.node_plan, output, outcome.node_execution_id, event_id,
                        outcome.attempt, outcome.started_at, outcome.deadline)

    def _enter_terminal(self, state: _RunState, status: str, error: BaseException | None = None) -> None:
        if state.status == "RUNNING":
            state.status = status
            state.terminal_error = error
            state.active_attempts.clear()
            self._retain_cleanup(state)
    def _stop_run(self, state: _RunState, status: str, error: BaseException | None = None) -> None:
        self._enter_terminal(state, status, error)
        if state.status not in {"CANCELLED", "FAILED"} or state.terminal_logged:
            return
        for fail in tuple(state.active_tool_calls.values()):
            fail("cancelled" if state.status == "CANCELLED" else "attempt_failed")
        data = state.budget_counts()
        if state.terminal_error is not None:
            data["error_type"] = type(state.terminal_error).__name__
        state.events.append(
            state.run_id,
            "GraphRunCancelled" if state.status == "CANCELLED" else "GraphRunFailed",
            data=data,
        )
        state.terminal_logged = True

    def _retain_cleanup(self, state: _RunState) -> None:
        with DEFINITION_LOCK:
            pending: set[asyncio.Task | Future] = {task for task in state.owned_tasks if not task.done()}
            with state.blocking_lock:
                pending.update(future for future in state.blocking_futures if not future.done())
            if not pending:
                return
            entry = self._cleanups.get(state.run_id)
            if entry is None:
                tools = self._tool_declarations()
                for tool in tools:
                    object.__setattr__(tool, "_definition_leases", tool._definition_leases + 1)
                entry = set(), tools
                self._cleanups[state.run_id] = entry
            tracked, _ = entry
            pending.difference_update(tracked)
            tracked.update(pending)

        for resource in pending:
            resource.add_done_callback(lambda done: self._cleanup_finished(state, done))

    def _cleanup_finished(self, state: _RunState, resource: asyncio.Task | Future) -> None:
        if isinstance(resource, asyncio.Task):
            if not resource.cancelled():
                resource.exception()  # Observe failures even after repeated cancellation.
            state.owned_tasks.discard(resource)
        with DEFINITION_LOCK:
            pending, tools = self._cleanups[state.run_id]
            pending.remove(resource)
            if not pending:
                del self._cleanups[state.run_id]
                for tool in tools:
                    object.__setattr__(tool, "_definition_leases", tool._definition_leases - 1)

    @staticmethod
    def _release_delayed(state: _RunState) -> None:
        if state.delayed:
            now = perf_counter()
            while state.delayed and state.delayed[0].ready_at <= now:
                item = heappop(state.delayed).item
                state.enqueue(state.plan.nodes[item.node_id], item)
