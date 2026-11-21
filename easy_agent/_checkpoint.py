"""Encoding for full and incremental checkpoint history records."""

from __future__ import annotations

from functools import lru_cache
import json

from .errors import ConfigurationError, ResultError, _safe_error


def _dump(value, *, sort_keys=False):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False, sort_keys=sort_keys)


@lru_cache(maxsize=1)
def _msgpack():
    try:
        import ormsgpack
    except ImportError:
        raise _safe_error(ConfigurationError, "MessagePack 运行存储需要安装 easy-agent[fast]") from None
    return ormsgpack


def _unpack(value):
    return _msgpack().unpackb(value) if isinstance(value, bytes) else json.loads(value)


def _splice(old, new):
    """Use slice edits for queues growing or shrinking at either end."""
    if not isinstance(old, list) or not isinstance(new, list) or not old or not new:
        return None
    a, b = len(old), len(new)
    if a < b:
        if old == new[:a]:
            return a, a, new[a:]
        if old == new[-a:]:
            return 0, 0, new[:-a]
    if a > b:
        if new == old[:b]:
            return b, a, []
        if new == old[-b:]:
            return 0, a - b, []
    return None


def _delta(base_id, base, image):
    fields, splices = {}, {}
    for key, value in image.items():
        previous = base.get(key)
        if value == previous and key in base:
            continue
        patch = _splice(previous, value)
        if patch is None:
            fields[key] = value
        else:
            splices[key] = patch
    return _dump({
        "format": 2, "base": base_id, "fields": fields, "splices": splices,
        "drop": [key for key in base if key not in image],
    })


def _expand(frame, base):
    if base is None or base.get("format") != 1:
        raise _safe_error(ResultError, "增量检查点缺少完整基准点")
    state = {**base, **frame["fields"]}
    for key in frame["drop"]:
        del state[key]
    for key, (start, stop, values) in frame["splices"].items():
        previous = state[key]
        state[key] = previous[:start] + values + previous[stop:]
    return state
