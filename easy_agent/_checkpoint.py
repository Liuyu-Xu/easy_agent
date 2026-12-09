"""Encoding for full and incremental checkpoint history records."""

from __future__ import annotations

from functools import lru_cache
import json
import zlib

from .errors import ConfigurationError, ResultError, _safe_error


_MAX_DELTA_CHAIN = 31
# A work item has 75 bytes of field names alone. Both codecs add at
# least one marker and one value byte per field, plus a map delimiter.
_WORK_ITEM_SIZE_FLOOR = 92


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
    if isinstance(value, bytes):
        prefix = value[:2]
        if prefix == b"\xc1M":
            return _msgpack().unpackb(zlib.decompress(value[2:]))
        if prefix == b"\xc1J":
            return json.loads(zlib.decompress(value[2:]))
        return _msgpack().unpackb(value)
    return json.loads(value)


def _compress_snapshot(payload, threshold, byte_size=None):
    if threshold is None:
        return payload
    packed = isinstance(payload, bytes)
    if len(payload) < threshold and (packed or len(payload) * 4 < threshold or payload.isascii()):
        return payload
    if byte_size is not None and byte_size < threshold:
        return payload
    data = payload if packed else payload.encode("utf-8")
    if len(data) < threshold:
        return payload
    compressed = (b"\xc1M" if packed else b"\xc1J") + zlib.compress(data, level=1)
    return compressed if len(compressed) * 100 <= len(data) * 85 else payload


def _read_snapshot(payload):
    try:
        image = _unpack(payload)
    except (ValueError, TypeError, zlib.error):
        raise _safe_error(ResultError, "无法解码运行检查点") from None
    if not isinstance(image, dict) or type(image.get("format")) is not int or image["format"] not in (1, 2):
        raise _safe_error(ResultError, "运行检查点格式不兼容")
    return image


def _snapshot_size_floor(image):
    queued_bytes = len(image["ready"]) * _WORK_ITEM_SIZE_FLOOR
    joined_bytes = sum(
        2 + len(source) + (len(ref) if ref is not None else 0)
        for _, bucket in image["join_buffers"] for source, ref in bucket.items()
    )
    return queued_bytes + joined_bytes


def _splice(old, new):
    """Use slice edits for queues that grow, shrink, or slide forward."""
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
    start = max(1, a - b)
    while start < a:
        try:
            start = old.index(new[0], start)
        except ValueError:
            break
        overlap = a - start
        if old[start:] == new[:overlap]:
            return 0, start, [], new[overlap:]
        start += 1
    return None


def _join_delta(previous, current):
    if not previous or len(previous) != len(current):
        return None
    changes = []
    for index, ((old_key, old), (new_key, new)) in enumerate(zip(previous, current)):
        if old_key != new_key:
            return None
        update = {key: value for key, value in new.items() if key not in old or old[key] != value}
        remove = [key for key in old if key not in new]
        if update or remove:
            changes.append((index, remove, update))
    return changes


def _delta(base_id, base, image):
    fields, splices = {}, {}
    joins = None
    for key, value in image.items():
        previous = base.get(key)
        if value == previous and key in base:
            continue
        if key == "join_buffers":
            joins = _join_delta(previous, value)
            if joins is not None:
                continue
        patch = _splice(previous, value)
        if patch is None:
            fields[key] = value
        else:
            splices[key] = patch
    frame = {
        "format": 2, "base": base_id, "fields": fields, "splices": splices,
        "drop": [key for key in base if key not in image],
    }
    if joins:
        frame["joins"] = joins
    return frame


def _expand(frame, base):
    if base is None or base.get("format") != 1:
        raise _safe_error(ResultError, "增量检查点缺少完整基准点")
    state = {**base, **frame["fields"]}
    for key in frame["drop"]:
        del state[key]
    for key, (start, stop, values, *tail) in frame["splices"].items():
        previous = state[key]
        state[key] = previous[:start] + values + previous[stop:]
        if tail:
            state[key].extend(tail[0])
    if "joins" in frame:
        buffers = list(state["join_buffers"])
        for index, remove, update in frame["joins"]:
            key, previous = buffers[index]
            bucket = previous.copy()
            for source in remove:
                del bucket[source]
            bucket.update(update)
            buffers[index] = [key, bucket]
        state["join_buffers"] = buffers
    return state
