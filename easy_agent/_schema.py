"""Schema checks and conversion to immutable node outputs."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .errors import InfoError, _safe_error
from .info import Info, plain_data


_BUILTIN_SCHEMAS = frozenset({None, dict, list, str, int, float, bool})


class _SchemaMixin:
    def _formalize_output(
        self,
        *,
        input_info: Info[Any],
        returned: Info[Any],
        normalized_info: Info[Any],
        run_id: str,
        node_id: str,
        node_execution_id: str,
    ) -> Info[Any]:
        if returned is input_info and (normalized_info is returned or normalized_info.content_hash == returned.content_hash):
            return input_info
        return Info._runtime_info(
            normalized_info,
            schema_id=returned.schema_id,
            schema_version=returned.schema_version,
            labels=returned.labels,
            parent_ids=(input_info.id,),
            origin_kind="node_output",
            run_id=run_id,
            producer_node_id=node_id,
            producer_execution_id=node_execution_id,
        )

    def _validate_schema(
        self,
        info: Info[Any],
        schema: type | None,
        direction: str,
        run_id: str,
    ) -> Info[Any]:
        if schema is None:
            return info
        data = info.data
        model_validate = getattr(schema, "model_validate", None)
        model_json_schema = getattr(schema, "model_json_schema", None)
        if callable(model_validate) and callable(model_json_schema):
            try:
                model = model_validate(plain_data(info), strict=True)
                normalized = model.model_dump(mode="json")
                # Reuse Info's own JSON and finite-number constraints; do not
                # run user validators a second time during submission.
                return Info(normalized)
            except Exception:
                raise _safe_error(InfoError,
                    f"{direction}数据不符合 Pydantic 模型 {schema.__name__}",
                    run_id=run_id,
                ) from None
        if schema is dict:
            valid = isinstance(data, Mapping)
        elif schema is list:
            valid = isinstance(data, tuple)
        elif schema is float:
            valid = type(data) in {int, float}
        elif schema in {str, int, bool}:
            valid = type(data) is schema
        else:
            valid = isinstance(data, schema)
        if not valid:
            raise _safe_error(InfoError,
                f"{direction}数据不符合 {schema.__name__}，实际为 {type(data).__name__}",
                run_id=run_id,
            )
        return info

    async def _check_schema(self, state, info, schema, direction, execution_id, attempt, deadline):
        args = info, schema, direction, state.run_id
        if schema not in _BUILTIN_SCHEMAS:
            return await self._call_blocking(state, execution_id, attempt, deadline, self._validate_schema, *args)
        return self._validate_schema(*args)
