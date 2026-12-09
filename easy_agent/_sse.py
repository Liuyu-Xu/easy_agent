"""Incremental decoding of Chat Completions server-sent events."""

import re

from ._json import load_object


_LINE_BREAK = re.compile(rb"\r\n|\n|\r")


async def _data_frames(chunks):
    pending = b""
    lines = []
    first = True
    async for chunk in chunks:
        pending += chunk
        # Keep a trailing CR so CRLF split across chunks is one delimiter.
        hold = pending.endswith(b"\r")
        parts = _LINE_BREAK.split(pending[:-1] if hold else pending)
        pending = parts.pop() + (b"\r" if hold else b"")
        for line in parts:
            if first:
                line = line.removeprefix(b"\xef\xbb\xbf")
                first = False
            if line.startswith(b"data:"):
                lines.append(line[5:].removeprefix(b" "))
            elif not line and lines:
                yield b"\n".join(lines).decode("utf-8")
                lines.clear()
    tail = pending.removesuffix(b"\r")
    if first:
        tail = tail.removeprefix(b"\xef\xbb\xbf")
    if tail.startswith(b"data:"):
        lines.append(tail[5:].removeprefix(b" "))
    elif tail:
        return
    # Some compatible servers end immediately after the sentinel. An
    # unfinished JSON event at EOF cannot complete the stream.
    if lines and b"\n".join(lines).strip() == b"[DONE]":
        yield "[DONE]"


def _merge_tools(tools, updates):
    if not isinstance(updates, list):
        raise ValueError()
    seen = set()
    for update in updates:
        if not isinstance(update, dict):
            raise ValueError()
        index = update.get("index")
        if type(index) is not int or index < 0 or index in seen:
            raise ValueError()
        seen.add(index)
        call = tools.setdefault(index, {"id": [], "function": {"name": [], "arguments": []}})
        call_type = update.get("type")
        if call_type is not None and call_type != "function":
            raise ValueError()
        call_id = update.get("id")
        if call_id is not None:
            if not isinstance(call_id, str):
                raise ValueError()
            call["id"].append(call_id)
        function = update.get("function")
        if function is None:
            continue
        if not isinstance(function, dict):
            raise ValueError()
        for key in ("name", "arguments"):
            fragment = function.get(key)
            if fragment is not None:
                if not isinstance(fragment, str):
                    raise ValueError()
                call["function"][key].append(fragment)


async def _read_chat_sse(chunks, on_delta):
    texts, tools = [], {}
    model = usage = finish = None
    done = False
    async for data in _data_frames(chunks):
        if data.strip() == "[DONE]":
            done = True
            break
        payload = load_object(data)
        model = payload.get("model") or model
        reported_usage = payload.get("usage")
        usage = reported_usage or usage
        choices = payload.get("choices")
        if not isinstance(choices, list) or len(choices) > 1:
            raise ValueError()
        if not choices:
            continue
        choice = choices[0]
        if not isinstance(choice, dict) or choice.get("index", 0) != 0:
            raise ValueError()
        delta = choice.get("delta")
        if not isinstance(delta, dict) or delta.get("refusal") or delta.get("function_call"):
            raise ValueError()
        reason = choice.get("finish_reason")
        if finish is not None:
            if (not isinstance(reported_usage, dict) or any(value is not None for value in delta.values())
                    or reason not in (None, finish)):
                raise ValueError()
            continue
        text = delta.get("content")
        if text is not None and not isinstance(text, str):
            raise ValueError()
        if text:
            text.encode("utf-8")
            texts.append(text)
            await on_delta(text)
        if delta.get("tool_calls") is not None:
            _merge_tools(tools, delta["tool_calls"])
        finish = reason
    order = sorted(tools)
    if not done or not finish or order != list(range(len(order))):
        raise ValueError()
    calls = [{"id": "".join(tools[index]["id"]), "type": "function",
              "function": {key: "".join(parts) for key, parts in tools[index]["function"].items()}}
             for index in order]
    return {"choices": [{"finish_reason": finish, "message": {"content": "".join(texts), "tool_calls": calls}}],
            "model": model, "usage": usage}
