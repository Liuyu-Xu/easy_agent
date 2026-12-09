"""OpenAI-compatible Chat Completions and private per-attempt context."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from hashlib import sha256
import json
from time import perf_counter
from typing import Any, Awaitable, Callable, Mapping
from urllib.parse import urlsplit

import httpx

from .config import _valid_api_key
from .errors import (
    _AttemptDeadlineExpired,
    _safe_error,
    _LimitReached,
    ConfigurationError,
    NodeExecutionError,
    UnsupportedFeatureError,
)
from .info import Info, plain_data
from .hub import _HubContract
from ._json import load_object
from ._sse import _read_chat_sse
from ._stream import _token_stream


@dataclass(frozen=True)
class ModelAttempt:
    run_id: str
    node_id: str
    node_execution_id: str
    attempt: int
    config: Mapping[str, Any]
    api_key: str | None = field(repr=False)
    deadline: float
    output_schema: type | None
    event_store: Any = field(repr=False)
    task: asyncio.Task = field(repr=False)
    consume_model_request: Callable[[Callable[[], None]], Awaitable[None]] = field(repr=False)
    clients: Callable[[], _ModelClients] = field(repr=False)
    hub_contract: _HubContract | None = None
    tool_runner: Any = field(default=None, repr=False)
    tool_specs: Any = field(default=None, repr=False)
    map_runner: Any = field(default=None, repr=False)
    is_running: Callable[[], bool] = field(default=lambda: True, repr=False)
    declaration_id: str | None = None


_ATTEMPT: ContextVar[ModelAttempt | None] = ContextVar("easy_agent_model_attempt", default=None)
_CLIENT_POOLS = ContextVar("easy_agent_client_pools", default={})


@contextmanager
def bind_model_attempt(context: ModelAttempt):
    token = _ATTEMPT.set(context)
    try:
        yield
    finally:
        _ATTEMPT.reset(token)


def endpoint_url(base_url: Any) -> str:
    if not isinstance(base_url, str) or not base_url.strip():
        raise _safe_error(ConfigurationError, "内置模型节点缺少有效 base_url")
    try:
        parsed = urlsplit(base_url)
        _ = parsed.port
        local = parsed.hostname in {"localhost", "127.0.0.1", "::1"}
        if (not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment
                or parsed.scheme not in {"https", "http"}
                or (parsed.scheme == "http" and not local)):
            raise ValueError()
    except ValueError:
        raise _safe_error(ConfigurationError, "模型 base_url 必须是无认证信息的 HTTPS 地址；HTTP 仅允许本地测试") from None
    normalized = base_url.rstrip("/")
    if normalized.endswith("/chat/completions"):
        return normalized
    return normalized + "/chat/completions"


def validate_model_config(
    config: Mapping[str, Any],
    *,
    output_schema: type | None,
    api_key: str | None,
    require_secret: bool,
    hub_contract: _HubContract | None = None,
) -> str:
    if config.get("provider") not in {None, "deepseek", "openai_compatible"}:
        raise _safe_error(UnsupportedFeatureError, "内置模型支持 deepseek 或 openai_compatible")
    if output_schema not in {None, str, dict} and not (
        callable(getattr(output_schema, "model_validate", None))
        and callable(getattr(output_schema, "model_json_schema", None))
    ):
        raise _safe_error(UnsupportedFeatureError, "模型输出 Schema 须为 str、dict 或 Pydantic 对象模型")
    if not isinstance(config.get("model"), str) or not config["model"].strip():
        raise _safe_error(ConfigurationError, "内置模型节点缺少有效 model")
    url = endpoint_url(config.get("base_url"))
    temperature = config.get("temperature")
    if not 0 <= temperature <= 2:
        raise _safe_error(ConfigurationError, "内置模型 temperature 必须是 0 到 2 的有限数值")
    if require_secret and not _valid_api_key(api_key):
        raise _safe_error(ConfigurationError, "内置模型节点缺少有效 API 密钥，请检查 api_key_env 和 env_file")
    return url


def _structured_format(schema, provider):
    if schema in {None, str}:
        return None, None
    if schema is dict:
        return {"type": "json_object"}, "Return a JSON object."
    try:
        shape = schema.model_json_schema()
        if not isinstance(shape, dict):
            raise TypeError()
        resolved = shape
        if "$ref" in shape:
            resolved = shape.get("$defs", {}).get(shape["$ref"].removeprefix("#/$defs/"), {})
        if resolved.get("type") != "object":
            raise TypeError()
        rendered = json.dumps(shape, ensure_ascii=True, sort_keys=True, allow_nan=False)
    except Exception:
        raise _safe_error(ConfigurationError, "模型输出 Schema 必须能导出 JSON 对象定义") from None
    if provider == "openai_compatible":
        return {"type": "json_schema", "json_schema": {"name": "response", "schema": shape}}, None
    return {"type": "json_object"}, "Return a JSON object that follows this schema.\n" + rendered


def _client(*, trust_env: bool = False) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        follow_redirects=False,
        trust_env=trust_env,
    )


def _cleanup_task(coroutine):
    task = asyncio.create_task(coroutine)
    task._easy_agent_cleanup = True
    return task


async def _await_cleanup(coroutine):
    task = _cleanup_task(coroutine)
    cancelled = False
    while True:
        try:
            await asyncio.shield(task)
            break
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError()


@dataclass
class _ClientEntry:
    client: httpx.AsyncClient
    stack: AsyncExitStack
    users: int = 0


async def _open_client(trust_env):
    client = _client(trust_env=True) if trust_env else _client()
    stack = AsyncExitStack()
    try:
        await stack.enter_async_context(client)
    except BaseException:
        await _await_cleanup(client.aclose())
        raise
    return _ClientEntry(client, stack)


class _ModelClients:
    _max_cached_clients = 16

    def __init__(self):
        self._clients = OrderedDict()
        self._lock = asyncio.Lock()
        self._idle = asyncio.Event()
        self._idle.set()
        self._leases = 0
        self._closing = False
        self.loop = asyncio.get_running_loop()

    def acquire(self):
        if self._closing or asyncio.get_running_loop() is not self.loop:
            return False
        self._leases += 1
        self._idle.clear()
        return True

    def release(self):
        self._leases -= 1
        if not self._leases:
            self._idle.set()

    @asynccontextmanager
    async def borrow(self, key, *, trust_env=False):
        async with self._lock:
            entry = self._clients.get(key)
            if entry is None:
                if len(self._clients) >= self._max_cached_clients:
                    idle_key = next((account for account, cached in self._clients.items() if cached.users == 0), None)
                    if idle_key is not None:
                        idle = self._clients.pop(idle_key)
                        await _await_cleanup(idle.stack.aclose())
                if len(self._clients) < self._max_cached_clients:
                    entry = self._clients[key] = await _open_client(trust_env)
            if entry is not None:
                self._clients.move_to_end(key)
                entry.users += 1
        if entry is None:
            entry = await _open_client(trust_env)
            try:
                yield entry.client
            finally:
                await _await_cleanup(entry.stack.aclose())
        else:
            try:
                yield entry.client
            finally:
                entry.users -= 1

    async def close(self):
        self._closing = True
        await self._idle.wait()
        async with self._lock, AsyncExitStack() as cleanup:
            for entry in self._clients.values():
                cleanup.push_async_callback(entry.stack.aclose)
            self._clients.clear()


class _ModelClientScope:
    def __init__(self, loop):
        self.loop = loop
        self.pool = None
        self.closing = False

    def acquire(self):
        if self.closing or asyncio.get_running_loop() is not self.loop:
            return None
        if self.pool is None:
            self.pool = _ModelClients()
        self.pool.acquire()
        return self.pool

    async def close(self):
        self.closing = True
        if self.pool is not None:
            await _await_cleanup(self.pool.close())


@asynccontextmanager
async def _amodel_session(graph_id):
    pools = _CLIENT_POOLS.get()
    current = pools.get(graph_id)
    if current is not None and current.loop is asyncio.get_running_loop() and not current.closing:
        yield
        return
    scope = _ModelClientScope(asyncio.get_running_loop())
    token = _CLIENT_POOLS.set({**pools, graph_id: scope})
    try:
        yield
    finally:
        _CLIENT_POOLS.reset(token)
        await scope.close()


def _clients_for(graph_id):
    scope = _CLIENT_POOLS.get().get(graph_id)
    pool = scope.acquire() if scope is not None else None
    return (pool, True) if pool is not None else (_ModelClients(), False)


def _event(context: ModelAttempt, event_type: str, data: dict[str, Any]) -> None:
    context.event_store.append(
        context.run_id, event_type, category="model",
        span_id=context.node_execution_id, node_id=context.node_id,
        node_execution_id=context.node_execution_id, attempt=context.attempt,
        data=data,
    )


_RETRYABLE_HTTP_STATUS = frozenset({408, 409, 425, 429})
_MAX_TOOL_ROUNDS = 64
_MAX_RESPONSE_BYTES = 10 * 1024 * 1024


def _failure(message: str, *, retryable: bool = False) -> NodeExecutionError:
    """Build a safe adapter error and record whether retrying is allowed."""

    error = _safe_error(NodeExecutionError, message)
    error._easy_agent_retryable = retryable
    return error


def _usage(payload: dict[str, Any], maximum: int) -> dict[str, int | None] | None:
    usage = payload.get("usage")
    if not isinstance(usage, dict):
        return None
    safe_usage: dict[str, int | None] = {}
    for name in ("prompt_tokens", "completion_tokens", "total_tokens"):
        value = usage.get(name)
        safe_usage[name] = value if type(value) is int and value >= 0 else None
    details = usage.get("completion_tokens_details")
    reasoning = details.get("reasoning_tokens") if isinstance(details, dict) else None
    safe_usage["reasoning_tokens"] = (
        reasoning if type(reasoning) is int and reasoning >= 0 else None
    )
    completion = safe_usage["completion_tokens"]
    if completion is not None and completion > maximum:
        raise _failure("模型报告的输出 Token 用量超过本轮剩余预算")
    return safe_usage


def _tool_calls(message: Mapping[str, Any], round_index: int) -> list[dict[str, Any]]:
    raw = message.get("tool_calls")
    if not raw:
        return []
    if not isinstance(raw, list):
        raise _failure("模型响应中的 tool_calls 结构非法")
    calls: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, item in enumerate(raw):
        if not isinstance(item, dict) or item.get("type") not in {None, "function"}:
            raise _failure("模型响应中的 tool_calls 结构非法")
        function = item.get("function")
        if not isinstance(function, dict):
            raise _failure("模型响应中的 tool_calls 缺少 function")
        name = function.get("name")
        if not isinstance(name, str) or not name.strip():
            raise _failure("模型响应中的工具名称非法")
        arguments = function.get("arguments", "")
        if isinstance(arguments, dict):
            arguments = json.dumps(arguments, ensure_ascii=False, sort_keys=True)
        if not isinstance(arguments, str):
            raise _failure("模型响应中的工具参数非法")
        call_id = item.get("id")
        if not isinstance(call_id, str) or not call_id:
            call_id = f"call_{round_index}_{index}"
        if call_id in seen:
            raise _failure("同一轮模型响应包含重复工具调用 ID")
        seen.add(call_id)
        calls.append({
            "id": call_id,
            "type": "function",
            "function": {"name": name, "arguments": arguments},
        })
    return calls


def _parse_payload(payload: Any, maximum: int, round_index: int = 1) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise _failure("模型响应不是合法的 Chat Completions 对象")
    choices = payload.get("choices")
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        raise _failure("模型响应必须包含一个 choice")
    choice = choices[0]
    message = choice.get("message")
    if not isinstance(message, dict):
        raise _failure("模型响应缺少 message")
    usage = _usage(payload, maximum)
    reported = payload.get("model")
    calls = _tool_calls(message, round_index)
    finish_reason = choice.get("finish_reason")
    content = message.get("content")
    if calls:
        if finish_reason != "tool_calls":
            raise _failure("模型未正常完成工具请求，拒绝执行截断或中止调用")
        content = content if isinstance(content, str) else ""
    elif finish_reason != "stop":
        raise _failure("模型未正常完成文本输出，拒绝发布截断或中止结果")
    elif not isinstance(content, str) or not content.strip():
        raise _failure("模型响应缺少有效文本正文")
    return {
        "calls": calls,
        "content": content,
        "usage": usage,
        "reported_model": reported if isinstance(reported, str) and reported else None,
        "finish_reason": finish_reason,
    }


async def _post(context: ModelAttempt, url: str, body: dict[str, Any]):
    stream = body["stream"]
    try:
        trust_env = context.config.get("trust_env", False)
        fingerprint = sha256(context.api_key.encode("utf-8")).digest()
        account = context.config.get("_secret_id"), fingerprint, url, trust_env
        async with context.clients().borrow(account, trust_env=trust_env) as client:
            remaining = context.deadline - perf_counter()
            if remaining <= 0:
                raise _AttemptDeadlineExpired()
            async with client.stream(
                "POST", url, json=body,
                headers={"Authorization": "Bearer " + context.api_key, "Accept-Encoding": "identity"},
                timeout=remaining,
            ) as response:
                if response.status_code != 200:
                    return httpx.Response(response.status_code)
                if response.headers.get("content-encoding", "identity").strip().lower() != "identity":
                    raise _failure("模型响应采用了未请求的内容编码")
                chunks = _bounded_chunks(response, context.deadline)
                if stream:
                    if response.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "text/event-stream":
                        raise _failure("模型响应不是 SSE 流")
                    emit = _token_stream(context.run_id)
                    round_index = len([message for message in body["messages"] if message["role"] == "assistant"]) + 1

                    async def delta(text):
                        if not context.is_running():
                            raise asyncio.CancelledError()
                        if emit is not None:
                            await emit(context.node_id, context.node_execution_id, context.attempt, round_index, text)

                    try:
                        payload = await _read_chat_sse(chunks, delta)
                    except (ValueError, TypeError, RecursionError):
                        raise _failure("模型 SSE 响应无效或中途结束") from None
                    return httpx.Response(200, json=payload)
                payload = bytearray()
                async for chunk in chunks:
                    payload.extend(chunk)
                return httpx.Response(200, content=bytes(payload))
    except httpx.TimeoutException:
        if perf_counter() >= context.deadline:
            raise _AttemptDeadlineExpired() from None
        raise _failure("模型 HTTP 阶段超时", retryable=not stream) from None
    except httpx.InvalidURL:
        raise _failure("模型 HTTP 地址无效") from None
    except httpx.HTTPError:
        raise _failure("模型 HTTP 传输失败", retryable=not stream) from None


async def _bounded_chunks(response, deadline):
    total = 0
    async for chunk in response.aiter_bytes():
        if perf_counter() >= deadline:
            raise _AttemptDeadlineExpired()
        total += len(chunk)
        if total > _MAX_RESPONSE_BYTES:
            raise _failure("模型响应超过字节上限")
        yield chunk


async def call_model(info: Info, node_id: str) -> Info:
    context = _ATTEMPT.get()
    if (context is None or (context.declaration_id or context.node_id) != node_id
            or context.task is not asyncio.current_task()):
        raise _safe_error(UnsupportedFeatureError, "内置 Node.process 必须由 Graph 的当前尝试调用")
    config = context.config
    url = config.get("_model_url")
    if url is None:  # A custom process can delegate to Node.process.
        url = validate_model_config(
            config, output_schema=context.output_schema,
            api_key=context.api_key, require_secret=True,
            hub_contract=context.hub_contract,
        )
    provider = config.get("provider") or "deepseek"
    response_format, instruction = (None, None) if context.hub_contract is not None else (
        config.get("_structured_output") or _structured_format(context.output_schema, provider)
    )
    system = "\n\n".join(filter(None, (config.get("role"), config.get("prompt"), instruction)))
    messages: list[dict[str, Any]] = []
    if system:
        messages.append({"role": "system", "content": system})
    user = info.data if isinstance(info.data, str) else json.dumps(
        plain_data(info), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    messages.append({"role": "user", "content": user})
    budget = int(config["max_output_tokens"])
    stream = _token_stream(context.run_id) is not None
    rounds = 0
    while True:
        rounds += 1
        if rounds > _MAX_TOOL_ROUNDS:
            raise _LimitReached("max_tool_rounds", _MAX_TOOL_ROUNDS, rounds - 1)
        if perf_counter() >= context.deadline:
            raise _AttemptDeadlineExpired()
        body = {
            "model": config["model"], "messages": messages,
            "temperature": config["temperature"],
            "max_tokens": budget,
            "stream": stream,
        }
        if provider == "deepseek":
            body["thinking"] = {"type": "disabled"}
        if response_format is not None:
            body["response_format"] = response_format
        if stream:
            body["stream_options"] = {"include_usage": True}
        if context.tool_specs:
            body["tools"] = context.tool_specs
        def mark_request_started():
            _event(context, "ModelRequestStarted", {
                "requested_model": config["model"], "thinking": "disabled" if provider == "deepseek" else None,
                "stream": stream, "max_output_tokens": budget, "round": rounds,
            })

        await context.consume_model_request(mark_request_started)
        response = await _post(context, url, body)
        if not context.is_running():
            raise asyncio.CancelledError()
        if response.status_code != 200:
            retryable = (
                response.status_code in _RETRYABLE_HTTP_STATUS
                or response.status_code >= 500
            )
            raise _failure(
                f"模型 API 返回 HTTP {response.status_code}", retryable=retryable
            ) from None
        try:
            payload = response.json()
        except ValueError:
            raise _failure("模型响应不是合法 JSON") from None
        parsed = _parse_payload(payload, budget, rounds)
        completion = (parsed["usage"] or {}).get("completion_tokens")
        if completion is not None:
            budget -= completion
        _event(context, "ModelRequestFinished", {
            "requested_model": config["model"],
            "reported_model": parsed["reported_model"],
            "finish_reason": parsed["finish_reason"],
            "usage": parsed["usage"],
            "round": rounds,
        })
        calls = parsed["calls"]
        if not calls:
            if context.hub_contract is not None:
                return Info(context.hub_contract.parse(parsed["content"]))
            if response_format is None:
                return Info(parsed["content"])
            try:
                return Info(load_object(parsed["content"]))
            except (ValueError, TypeError, RecursionError):
                raise _failure("模型输出不是有效的 JSON 对象") from None
        if context.tool_runner is None:
            raise _safe_error(UnsupportedFeatureError, "该节点不具备内部工具执行入口")
        if completion is None:
            raise _failure("模型请求续轮但未报告用量，无法核算输出预算")
        if budget <= 0:
            raise _failure("本次尝试的输出预算已耗尽，拒绝执行无法续轮的工具调用")
        _event(context, "ModelToolRound", {
            "round": rounds, "tool_count": len(calls),
        })
        messages.append({
            "role": "assistant",
            "content": parsed["content"],
            "tool_calls": calls,
        })
        results = await context.tool_runner(calls)
        for call, tool_content in zip(calls, results):
            messages.append({
                "role": "tool", "tool_call_id": call["id"], "content": tool_content,
            })

