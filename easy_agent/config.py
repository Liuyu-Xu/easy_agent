"""Explicit .env loading and per-run configuration snapshots."""

from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
from io import StringIO
import math
import os
from pathlib import Path
from typing import Any, Mapping, TYPE_CHECKING
import warnings

from dotenv.parser import parse_stream

from .errors import _safe_error, ConfigurationError, UnsupportedFeatureError

if TYPE_CHECKING:
    from .node import Node


_UNSET = object()


def _normalize_name_set(name: str, value: Any) -> frozenset[str]:
    if value is None:
        return frozenset()
    if not isinstance(value, (set, frozenset)):
        raise TypeError(f"{name} 必须是 set、frozenset 或 None")
    if any(not isinstance(item, str) for item in value):
        raise TypeError(f"{name} 的元素必须是字符串")
    if any(not item or any(char.isspace() for char in item) for item in value):
        raise ValueError(f"{name} 的名称必须非空且不包含空白")
    return frozenset(value)


def _validate_int(name: str, value: Any, *, minimum: int = 1,
                  error_type: type[Exception] | None = None) -> None:
    invalid_type = not isinstance(value, int) or isinstance(value, bool)
    if invalid_type or value < minimum:
        message = f"{name} 必须为{'正' if minimum == 1 else '非负'}整数"
        if error_type is ConfigurationError:
            raise _safe_error(ConfigurationError, message)
        raise (error_type or (TypeError if invalid_type else ValueError))(message)


def _validate_config_value(name: str, value: Any) -> None:
    """Validate declarations independently of a model provider."""
    if value is None:
        return
    if name in {"max_output_tokens", "input_token_budget", "max_parallelism", "max_attempts"}:
        _validate_int(name, value)
        if name == "input_token_budget":
            raise _safe_error(UnsupportedFeatureError, "input_token_budget 尚无输入计量规则，只接受 None")
    elif name in {"timeout", "temperature"}:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f"{name} 必须是数值或 None")
        try:
            finite = math.isfinite(value)
        except OverflowError:
            finite = False
        if not finite or (name == "timeout" and value <= 0):
            raise ValueError(f"{name} 必须是{'正的' if name == 'timeout' else ''}有限数值")
    elif name in {"model", "provider", "base_url", "api_key_env", "prompt", "role"}:
        if not isinstance(value, str):
            raise TypeError(f"{name} 必须是字符串或 None")


def _resolve_attempts(max_attempts: Any, retry: Any, *, default: int | None) -> int | None:
    if max_attempts is not _UNSET and retry is not _UNSET:
        raise ValueError("max_attempts 与 retry 不能同时提供")
    if retry is not _UNSET:
        if retry is None and default is None:
            return None
        _validate_int("retry", retry, minimum=0)
        warnings.warn("retry 已弃用；请改用表示总机会数的 max_attempts",
                      DeprecationWarning, stacklevel=3)
        return retry + 1
    value = default if max_attempts is _UNSET else max_attempts
    if value is not None or default is not None:
        _validate_int("max_attempts", value)
    return value


DEFAULT_ENV_KEYS = {
    "provider": "EASY_AGENT_PROVIDER",
    "model": "EASY_AGENT_MODEL",
    "base_url": "EASY_AGENT_BASE_URL",
    "api_key": "EASY_AGENT_API_KEY",
}

_ACCOUNT_DEFAULTS = {
    "provider": None,
    "model": "deepseek-v4-flash",
    "base_url": "https://api.deepseek.com",
}
_ACCOUNT_FIELDS = frozenset((*_ACCOUNT_DEFAULTS, "api_key_env"))

LLM_ENV_KEYS = {
    "provider": "EASY_AGENT_PROVIDER",
    "model": "LLM_MODEL_ID",
    "base_url": "LLM_BASE_URL",
    "api_key": "LLM_API_KEY",
}


def select_env_keys(
    env_file_values: Mapping[str, str], *, include_environment: bool = True,
) -> Mapping[str, str]:
    """Select one account vocabulary without combining account settings."""
    def present(keys: Mapping[str, str]) -> bool:
        return any(
            (include_environment and keys[name] in os.environ)
            or keys[name] in env_file_values
            for name in ("model", "base_url", "api_key")
        )

    standard, compatible = present(DEFAULT_ENV_KEYS), present(LLM_ENV_KEYS)
    if standard and compatible:
        raise _safe_error(ConfigurationError, "EASY_AGENT_* 与 LLM_* 账户配置不能同时出现")
    return LLM_ENV_KEYS if compatible else DEFAULT_ENV_KEYS


def normalize_env_file(path: str | os.PathLike[str] | None) -> Path | None:
    if path is None:
        return None
    try:
        resolved = Path(path).resolve()
        exists = resolved.is_file()
    except (OSError, UnicodeError):
        raise _safe_error(ConfigurationError, "无法解析 env_file 路径") from None
    if not exists:
        raise _safe_error(ConfigurationError, f"指定的 env_file 不存在：{resolved}")
    return resolved


def read_selected_env(path: Path | None, keys: set[str]) -> dict[str, str]:
    if path is None:
        return {}
    try:
        if not path.is_file():
            raise _safe_error(ConfigurationError, f"指定的 env_file 不存在：{path}")
        content = path.read_text(encoding="utf-8")
        bindings = tuple(parse_stream(StringIO(content)))
        invalid_lines = [
            binding.original.line for binding in bindings if binding.error
        ]
        if invalid_lines:
            rendered = ", ".join(str(line) for line in invalid_lines)
            raise _safe_error(ConfigurationError,
                f"env_file 包含非法语法：{path}，行号：{rendered}"
            )

        seen: dict[str, int] = {}
        duplicates: list[tuple[str, int, int]] = []
        for binding in bindings:
            if binding.key is None:
                continue
            if binding.key in seen:
                duplicates.append(
                    (binding.key, seen[binding.key], binding.original.line)
                )
            else:
                seen[binding.key] = binding.original.line
        if duplicates:
            rendered = ", ".join(
                f"{key}（第 {first}/{again} 行）"
                for key, first, again in duplicates
            )
            raise _safe_error(ConfigurationError,
                f"env_file 包含重复键：{path}：{rendered}"
            )

    except (OSError, UnicodeError):
        raise _safe_error(ConfigurationError, f"无法读取 env_file：{path}") from None
    return {binding.key: binding.value for binding in bindings
            if binding.key in keys and binding.value is not None}


@dataclass(frozen=True)
class ConfigSnapshot:
    public_values: Mapping[str, str | int | float | None]
    secret_values: Mapping[str, str] = field(repr=False)
    secret_sources: Mapping[str, str]
    max_steps: int
    max_concurrency: int
    max_model_requests: int | None = None
    max_tool_calls: int | None = None

    def log_view(self) -> dict[str, object]:
        return {
            "public_values": dict(self.public_values),
            "secret_references": {
                name: {"source": source, "resolved": name in self.secret_values}
                for name, source in self.secret_sources.items()
            },
            "max_steps": self.max_steps,
            "max_concurrency": self.max_concurrency,
            "max_model_requests": self.max_model_requests,
            "max_tool_calls": self.max_tool_calls,
        }


def resolve_key(
    key: str,
    *,
    explicit: str | None,
    env_file_values: Mapping[str, str],
) -> tuple[str | None, str]:
    if explicit is not None:
        return explicit, "graph"
    if key in os.environ:
        return os.environ[key], "os.environ"
    if key in env_file_values:
        return env_file_values[key], "env_file"
    return None, "missing"


def _uses_graph_account(defaults: Mapping[str, Any], env_file: Path | None, explicit_key: bool) -> bool:
    return env_file is not None or explicit_key or any(defaults[key] is not None for key in _ACCOUNT_DEFAULTS)


def _valid_api_key(value: str | None) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip() and "\r" not in value and "\n" not in value


class _ConfigResolver:
    """One compilation's file cache and isolated node account snapshots."""

    def __init__(self, defaults: Mapping[str, Any], env_file: Path | None,
                 explicit_key: bool, keys: frozenset[str], *, file_cache=None,
                 namespace: str = "", scoped_defaults: frozenset[str] | None = None) -> None:
        self.defaults = defaults
        self.env_file = env_file
        self.explicit_key = explicit_key
        self.keys = keys
        self.namespace = namespace
        self.scoped_defaults = scoped_defaults
        self.file_cache = file_cache
        self.files = {}
        self.legacy = None
        self.public_values = {}
        self.secret_values = {}
        self.secret_sources = {}

    def _read(self, path: Path | None) -> dict[str, str]:
        if path not in self.files:
            if path is None or self.file_cache is None:
                self.files[path] = read_selected_env(path, self.keys)
            else:
                key = path, self._file_stamp(path), self.keys
                cached = self.file_cache.get(key)
                if cached is None:
                    for previous in tuple(self.file_cache):
                        if previous[0] == path and previous[1] != key[1]:
                            del self.file_cache[previous]
                    cached = read_selected_env(path, self.keys)
                    if key[1] == self._file_stamp(path):
                        if len(self.file_cache) >= 16:
                            self.file_cache.pop(next(iter(self.file_cache)))
                        self.file_cache[key] = cached
                self.files[path] = cached
        return self.files[path]

    @staticmethod
    def _file_stamp(path):
        try:
            stat = path.stat()
        except OSError:
            return None
        return stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns

    @staticmethod
    def account_stamp(keys, paths):
        # Only a digest of environment values belongs in the plan cache key.
        environment = tuple((key, os.environ.get(key)) for key in sorted(keys))
        digest = sha256(repr(environment).encode("utf-8", "surrogatepass")).digest()
        return digest, tuple((path, _ConfigResolver._file_stamp(path)) for path in paths)

    def _legacy_account(self):
        if self.legacy is None:
            values = self._read(self.env_file)
            selected = select_env_keys(values, include_environment=self.scoped_defaults is None)
            account = {}
            prefix = f"graphs.{self.namespace}." if self.namespace else "graph."
            for key, fallback in _ACCOUNT_DEFAULTS.items():
                if self.scoped_defaults is None:
                    value, source = resolve_key(selected[key], explicit=self.defaults[key], env_file_values=values)
                elif key not in self.scoped_defaults and selected[key] in values:
                    value, source = values[selected[key]], "env_file"
                else:
                    value = self.defaults[key]
                    source = "graph" if value is not None else "missing"
                if self.scoped_defaults is None and value is None and fallback is not None:
                    value, source = fallback, 'library_default'
                account[key] = value
                self.public_values[f'{prefix}{key}'] = value
                self.public_values[f'{prefix}{key}_source'] = source
            reference = self.defaults['api_key_env'] if self.explicit_key else selected['api_key']
            self.legacy = account, values, reference
        return self.legacy

    def resolve(self, node: Node, *, resolve_account: bool, legacy: bool = False,
                node_name: str | None = None, node_id: str | None = None) -> dict[str, Any]:
        scoped = resolve_account and node.env_file is not None
        reference = node.api_key_env
        secret = secret_id = None
        if not resolve_account:
            account = _ACCOUNT_DEFAULTS if legacy else {}
            sources = dict.fromkeys(account, "library_default")
        elif scoped:
            values = self._read(node.env_file)
            selected = select_env_keys(values, include_environment=False)
            account = {key: values.get(selected[key]) for key in _ACCOUNT_DEFAULTS}
            sources = {key: 'env_file' if selected[key] in values else 'missing' for key in account}
            reference = reference or selected['api_key']
            secret = values.get(reference)
            secret_source = 'env_file' if reference in values else 'missing'
            secret_id = f'{node_id or node.id}:{reference}'
        else:
            account, values, default_reference = self._legacy_account()
            sources = dict.fromkeys(account, 'graph')
            reference = reference or default_reference
            if reference:
                if self.scoped_defaults is None:
                    secret, secret_source = resolve_key(reference, explicit=None, env_file_values=values)
                else:
                    secret, secret_source = values.get(reference), 'env_file' if reference in values else 'missing'
                secret_id = f'{self.namespace}:{reference}' if self.namespace else reference
        effective = {}
        prefix = f'nodes.{node_name if node_name is not None else node.name}.'
        for key, default in account.items():
            local = getattr(node, key)
            effective[key] = local if local is not None else default
            self.public_values[prefix + key] = effective[key]
            self.public_values[f'{prefix}{key}_source'] = 'node' if local is not None else sources[key]
        if resolve_account and (scoped or self.scoped_defaults is not None):
            if any(not isinstance(effective[key], str) or not effective[key].strip()
                   for key in ('model', 'base_url')) or not _valid_api_key(secret):
                kind = "节点" if scoped else "子图"
                raise _safe_error(ConfigurationError, f'{kind} env_file 账户必须提供 model、base_url 和所选密钥')
        if scoped:
            self.public_values[prefix + 'env_file'] = str(node.env_file)
        for key in ('temperature', 'max_output_tokens', 'input_token_budget', 'timeout', 'max_attempts'):
            local = getattr(node, key)
            effective[key] = local if local is not None else self.defaults[key]
            if resolve_account or legacy or key in {"timeout", "max_attempts"}:
                self.public_values[prefix + key] = effective[key]
        if secret_id:
            self.secret_sources[secret_id] = secret_source
        if secret is not None:
            self.secret_values[secret_id] = secret
        effective.update(api_key_env=reference, _secret_id=secret_id,
                         prompt=node.prompt, role=node.role)
        if resolve_account:
            try:
                for key, value in effective.items():
                    _validate_config_value(key, value)
            except (TypeError, ValueError):
                raise _safe_error(ConfigurationError, f"节点配置 {key} 的类型或数值无效") from None
        return effective
