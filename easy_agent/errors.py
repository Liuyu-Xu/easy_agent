"""Framework exceptions. Runtime failures carry a run id when one exists."""

from __future__ import annotations


class EasyAgentError(Exception):
    def __init__(self, message: str, *, run_id: str | None = None) -> None:
        super().__init__(message)
        self.run_id = run_id

    def __str__(self) -> str:
        message = super().__str__()
        return message if self.run_id is None else f"{message} [run_id={self.run_id}]"


class GraphValidationError(EasyAgentError):
    pass


class OwnershipError(GraphValidationError):
    pass


class InfoError(EasyAgentError):
    pass


class RoutingError(EasyAgentError):
    pass


class ResultError(EasyAgentError):
    pass


class NodeExecutionError(EasyAgentError):
    pass


class NodeTimeoutError(NodeExecutionError):
    """A node attempt exceeded its configured deadline."""


class _AttemptDeadlineExpired(Exception):
    """Internal signal for a deadline reached by the framework clock."""


class ExecutionLimitError(EasyAgentError):
    pass


class _LimitReached(ExecutionLimitError):
    """Internal limit signal with safe diagnostic fields for the coordinator."""

    def __init__(self, name: str, limit: int, used: int) -> None:
        super().__init__(f"运行超过 {name}={limit}")
        self.name = name
        self.limit = limit
        self.used = used


class ConfigurationError(EasyAgentError):
    pass


class PermissionDeniedError(EasyAgentError):
    pass


class LoggingError(EasyAgentError):
    pass


class UnsupportedFeatureError(EasyAgentError):
    pass


_ERROR_TYPES = (
    EasyAgentError, GraphValidationError, OwnershipError, InfoError, RoutingError,
    ResultError, NodeExecutionError, NodeTimeoutError, ExecutionLimitError,
    ConfigurationError, PermissionDeniedError, LoggingError, UnsupportedFeatureError,
)
_FRAMEWORK_ORIGIN = object()


def _safe_error(
    error_type: type[EasyAgentError], message: str, *,
    run_id: str | None = None, cause: Exception | None = None,
) -> EasyAgentError:
    """Create or normalize an error without formatting untrusted exceptions.

    Only exact framework classes with an unchanged internal message are trusted.
    Callers raise the returned exception ``from None`` at external boundaries.
    This is a text boundary, not isolation from code executing in this process.
    """
    retryable = False
    kind = type(cause)
    if any(kind is exact for exact in _ERROR_TYPES):
        error_type = kind
        state = cause.__dict__
        original = state.get('_framework_message')
        if (state.get('_framework_origin') is _FRAMEWORK_ORIGIN
                and type(original) is str and len(cause.args) == 1
                and type(cause.args[0]) is str and cause.args[0] == original):
            message = original
            retryable = state.get('_easy_agent_retryable') is True
    error = error_type(message, run_id=run_id)
    error._framework_origin = _FRAMEWORK_ORIGIN
    error._framework_message = message
    error._easy_agent_retryable = retryable
    return error
