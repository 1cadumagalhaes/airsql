"""Stable CLI exit codes, the CLI error hierarchy and offline runtime facts.

This module keeps the offline CLI free of eager optional imports: it depends
only on :func:`airsql.planner.capabilities.redact_secrets`, which is pure
standard library plus :mod:`airsql.modes`. ``sqlglot``, ``pydantic``,
``yaml`` and the planner modules that need them are never imported here.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import IntEnum
from typing import Any, cast

from airsql.planner.capabilities import redact_secrets

__all__ = [
    'CLIError',
    'CLIMissingExtraError',
    'CLIPlanDeniedError',
    'CLIUsageError',
    'CLIValidationError',
    'ExitCode',
    'offline_runtime_facts',
]

_UNKNOWN = 'unknown'

#: Canonical offline runtime fact names and their "not observable offline" value.
_OFFLINE_FACT_KEYS = (
    'table_existence',
    'remote_row_counts',
    'remote_table_bytes',
    'permissions',
    'connection_credentials',
    'live_schema_drift',
    'remote_compilation',
)


class ExitCode(IntEnum):
    """Process exit codes exposed by the AirSQL CLI."""

    OK = 0
    INTERNAL_ERROR = 1
    USAGE_ERROR = 2
    VALIDATION_ERROR = 3
    PLAN_DENIED = 4
    MISSING_EXTRA = 5


def _redact_value(value: object) -> object:
    """Recursively redact strings and mapping keys inside ``value``."""
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, Mapping):
        return {
            redact_secrets(str(key)): _redact_value(item) for key, item in value.items()
        }
    if isinstance(value, list | tuple):
        return [_redact_value(item) for item in value]
    if value is None or isinstance(value, bool | int | float):
        return value
    return redact_secrets(str(value))


class CLIError(Exception):
    """Base CLI failure carrying a stable exit code and a redacted payload."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: ExitCode = ExitCode.INTERNAL_ERROR,
        code: str = 'cli_error',
        hint: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(redact_secrets(message))
        self.exit_code: ExitCode = exit_code
        self.code: str = redact_secrets(code)
        self.hint: str | None = redact_secrets(hint) if hint is not None else None
        self.details: dict[str, Any] | None = (
            cast('dict[str, Any]', _redact_value(details))
            if details is not None
            else None
        )

    def to_dict(self) -> dict[str, Any]:
        """Return the fully redacted JSON payload for this error."""
        return {
            'code': self.code,
            'message': str(self),
            'hint': self.hint,
            'details': self.details,
        }


class CLIUsageError(CLIError):
    """Invalid command-line usage."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: ExitCode = ExitCode.USAGE_ERROR,
        code: str = 'usage_error',
        hint: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            exit_code=exit_code,
            code=code,
            hint=hint,
            details=details,
        )


class CLIValidationError(CLIError):
    """SQL or request validation failed."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: ExitCode = ExitCode.VALIDATION_ERROR,
        code: str = 'validation_error',
        hint: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            exit_code=exit_code,
            code=code,
            hint=hint,
            details=details,
        )


class CLIPlanDeniedError(CLIError):
    """The plan was rejected by capability or dialect policy."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: ExitCode = ExitCode.PLAN_DENIED,
        code: str = 'plan_denied',
        hint: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            exit_code=exit_code,
            code=code,
            hint=hint,
            details=details,
        )


class CLIMissingExtraError(CLIError):
    """A required optional extra is not installed."""

    def __init__(
        self,
        message: str,
        *,
        exit_code: ExitCode = ExitCode.MISSING_EXTRA,
        code: str = 'missing_extra',
        hint: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            message,
            exit_code=exit_code,
            code=code,
            hint=hint,
            details=details,
        )


def offline_runtime_facts(
    *,
    has_templates: bool | None = None,
    remote_cost_estimated: bool = False,
) -> dict[str, str]:
    """Return the canonical runtime facts an offline CLI run can assert.

    Everything an offline run cannot observe is reported as ``unknown`` so the
    absence of a fact is never mistaken for a verified negative.
    """
    facts = dict.fromkeys(_OFFLINE_FACT_KEYS, _UNKNOWN)
    facts['remote_cost'] = 'estimated' if remote_cost_estimated else _UNKNOWN
    facts['sql_template_values'] = (
        'not_applicable' if has_templates is False else _UNKNOWN
    )
    return facts
