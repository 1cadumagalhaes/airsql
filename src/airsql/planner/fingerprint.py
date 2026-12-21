"""Versioned execution plan fingerprinting and approval primitives.

This module provides deterministic, domain-separated SHA-256 fingerprints for
AirSQL execution plans alongside clear separation between:

- :class:`DefinitionIdentity` — static transformation definition identity
- :class:`ExecutionPlanFingerprint` — concrete compiled execution plan identity
- :class:`RunFreshnessIdentity` — DAG run, task, map index, and freshness identity

All runtime imports remain strictly within the Python standard library and
``airsql.planner.*`` so importing ``airsql.planner`` never loads provider SDKs.
"""

from __future__ import annotations

import dataclasses
import hashlib
import hmac
import json
import math
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum, StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, TypeGuard

from airsql.planner.capabilities import (
    EngineKind,
    WriteModeKind,
    redact_secrets,
    write_mode_kind,
)

if TYPE_CHECKING:
    from airsql._recovery import TaskExecutionIdentity
    from airsql.definition import SQLTransformationDefinition

PLAN_FINGERPRINT_VERSION: Final[int] = 1
PLAN_FINGERPRINT_SCHEMA: Final[str] = 'airsql.execution_plan_fingerprint.v1'
PLAN_FINGERPRINT_ALGORITHM: Final[str] = 'sha256'

_DOMAIN_COMPONENT: Final[str] = 'airsql:plan_component:v1'
_DOMAIN_PLAN: Final[str] = 'airsql:execution_plan:v1'
_DOMAIN_DEFINITION: Final[str] = 'airsql:definition_identity:v1'
_DOMAIN_RUN: Final[str] = 'airsql:run_identity:v1'
_DOMAIN_APPROVAL: Final[str] = 'airsql:approval_token:v1'
_DOMAIN_SECRET_PARAM: Final[str] = 'airsql:secret_param:v1'  # noqa: S105
_DOMAIN_SECRET_SQL: Final[str] = 'airsql:secret_sql:v1'  # noqa: S105

_SQL_WHITESPACE: Final[frozenset[str]] = frozenset(' \t\r\n\f\v')
_DOLLAR_TAG_RE: Final[re.Pattern[str]] = re.compile(r'\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$')
_VERSIONED_DIGEST_RE: Final[re.Pattern[str]] = re.compile(
    r'^v(?P<version>\d+):(?P<digest>[0-9a-fA-F]+)$'
)
_NON_ALNUM_RE: Final[re.Pattern[str]] = re.compile(r'[^a-z0-9]')
_MEMORY_ADDR_RE: Final[re.Pattern[str]] = re.compile(r'\s+at\s+0x[0-9a-fA-F]+')
_HEX_CHARS: Final[frozenset[str]] = frozenset('0123456789abcdef')
_SHA256_HEX_LEN: Final[int] = 64
_ALLOWED_COMPONENT_DIGEST_LENS: Final[frozenset[int]] = frozenset({16, 32, 64})
_ALLOWED_PLAN_DIGEST_LENS: Final[frozenset[int]] = frozenset({32, 64})

_SENSITIVE_KEY_SUBSTRINGS: Final[tuple[str, ...]] = (
    'password',
    'passwd',
    'pwd',
    'passphrase',
    'secret',
    'token',
    'privatekey',
    'keyfile',
    'credential',
    'authorization',
    'apikey',
    'accesskey',
    'authheader',
    'cookie',
    'dsn',
    'connuri',
    'serviceaccount',
)

_SQL_MAPPING_KEYS: Final[frozenset[str]] = frozenset({
    'sql',
    'where',
    'delete_where',
    'update_where',
    'source_table_check_sql',
    'check_sql',
})
_WRITE_MODE_SQL_KEYS: Final[frozenset[str]] = frozenset({
    'where',
    'delete_where',
    'update_where',
})
_ENGINE_MAPPING_KEYS: Final[frozenset[str]] = frozenset({
    'engine',
    'dialect',
    'source_engine',
    'destination_engine',
})
_RUNTIME_EXCLUDED_KEYS: Final[frozenset[str]] = frozenset({
    'dag_id',
    'run_id',
    'task_id',
    'map_index',
    'try_number',
    'logical_date',
    'data_interval_start',
    'data_interval_end',
    'source_freshness',
    'parameters',
    'runtime_parameters',
})
_ENGINE_ALIASES: Final[dict[str, EngineKind]] = {
    'postgres': EngineKind.POSTGRES,
    'postgresql': EngineKind.POSTGRES,
    'pg': EngineKind.POSTGRES,
    'alloydb': EngineKind.ALLOYDB,
    'bigquery': EngineKind.BIGQUERY,
    'bq': EngineKind.BIGQUERY,
    'gcpbigquery': EngineKind.BIGQUERY,
    'google_cloud_platform': EngineKind.BIGQUERY,
}
_BQ_STRING_PREFIXES_2: Final[frozenset[str]] = frozenset({'rb', 'br'})
_BQ_STRING_PREFIXES_1: Final[frozenset[str]] = frozenset({'r', 'b'})


class PlanComponent(StrEnum):
    """Named components included in an execution plan fingerprint."""

    SQL = 'sql'
    BINDINGS = 'bindings'
    SCHEMA = 'schema'
    POLICY = 'policy'
    ENGINE = 'engine'
    WRITE_MODE = 'write_mode'
    ARTIFACTS = 'artifacts'


class SensitiveParameterPolicy(StrEnum):
    """Policy controlling how sensitive parameter values affect fingerprints."""

    HASH = 'hash'
    EXCLUDE = 'exclude'
    REDACT = 'redact'


class ApprovalStatus(StrEnum):
    """Outcome codes returned when verifying an execution approval token."""

    VALID = 'valid'
    STALE_PLAN = 'stale_plan'
    VERSION_MISMATCH = 'version_mismatch'
    EXPIRED = 'expired'
    RUN_MISMATCH = 'run_mismatch'
    MAP_INDEX_MISMATCH = 'map_index_mismatch'
    FRESHNESS_MISMATCH = 'freshness_mismatch'
    INVALID_TOKEN = 'invalid_token'  # noqa: S105


_ALL_PLAN_COMPONENTS: Final[tuple[PlanComponent, ...]] = tuple(
    sorted(PlanComponent, key=lambda item: item.value)
)


# ---------------------------------------------------------------------------
# Internal hashing & string helpers
# ---------------------------------------------------------------------------


def _sha256_hex(payload: str) -> str:
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def _secret_digest(key: str, raw_value: Any) -> str:  # noqa: ANN401
    canonical = canonical_json(_canonicalize_raw_for_hash(raw_value))
    return _sha256_hex(f'{_DOMAIN_SECRET_PARAM}\x00{key.lower()}\x00{canonical}')


def _sql_secret_digest(normalized_sql: str) -> str:
    return _sha256_hex(f'{_DOMAIN_SECRET_SQL}\x00{normalized_sql}')


def _redact_optional(value: str | None) -> str | None:
    if value is None:
        return None
    return redact_secrets(value)


def _is_non_empty_str(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value)


def _is_strict_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_hex_string(value: str) -> bool:
    return bool(value) and all(ch in _HEX_CHARS for ch in value)


def _is_sha256_hex(value: object) -> TypeGuard[str]:
    return (
        isinstance(value, str)
        and len(value) == _SHA256_HEX_LEN
        and _is_hex_string(value)
    )


def _is_valid_plan_digest(value: str) -> bool:
    normalized = value.strip().lower()
    return len(normalized) in _ALLOWED_PLAN_DIGEST_LENS and _is_hex_string(normalized)


def _exact_digest_match(expected: str | None, actual: str | None) -> bool:
    if expected is None or actual is None:
        return False
    if not (_is_valid_plan_digest(expected) and _is_valid_plan_digest(actual)):
        return False
    return expected.strip().lower() == actual.strip().lower()


def _component_digests_match(expected: str | None, actual: str | None) -> bool:
    if expected is None or actual is None:
        return False
    left = expected.strip().lower()
    right = actual.strip().lower()
    if (
        len(left) not in _ALLOWED_COMPONENT_DIGEST_LENS
        or len(right) not in _ALLOWED_COMPONENT_DIGEST_LENS
    ):
        return False
    if not (_is_hex_string(left) and _is_hex_string(right)):
        return False
    return left.startswith(right) or right.startswith(left)


def _is_sensitive_key(
    key: str | None,
    sensitive_keys: frozenset[str] = frozenset(),
) -> bool:
    if not key:
        return False
    lowered = key.lower()
    if key in sensitive_keys or lowered in sensitive_keys:
        return True
    normalized = _NON_ALNUM_RE.sub('', lowered)
    return any(marker in normalized for marker in _SENSITIVE_KEY_SUBSTRINGS)


def _normalize_sensitive_keys(keys: frozenset[str]) -> frozenset[str]:
    if not keys:
        return frozenset()
    return frozenset(k.lower() for k in keys)


def _to_utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _parse_iso_utc(value: str) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return _to_utc_datetime(parsed)


def _format_optional_datetime(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return _to_utc_datetime(value).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        return redact_secrets(value)
    return redact_secrets(str(value))


# ---------------------------------------------------------------------------
# Engine resolution & safe semantic SQL lexer
# ---------------------------------------------------------------------------


def _resolve_engine_from_mapping(mapping: Mapping[Any, Any]) -> EngineKind:
    for key in ('engine', 'dialect', 'destination_engine', 'source_engine'):
        if key in mapping:
            resolved = _resolve_engine_kind(mapping[key])
            if resolved is not EngineKind.UNKNOWN:
                return resolved
    return EngineKind.UNKNOWN


def _resolve_engine_from_attrs(obj: object) -> EngineKind:
    for attr in ('engine_kind', 'engine', 'dialect'):
        value = getattr(obj, attr, None)
        if value is not None:
            resolved = _resolve_engine_kind(value)
            if resolved is not EngineKind.UNKNOWN:
                return resolved
    return EngineKind.UNKNOWN


def _resolve_engine_kind(engine: object) -> EngineKind:
    if engine is None:
        return EngineKind.UNKNOWN
    if isinstance(engine, EngineKind):
        return engine
    if isinstance(engine, str):
        return _ENGINE_ALIASES.get(engine.strip().lower(), EngineKind.UNKNOWN)
    if isinstance(engine, Mapping):
        return _resolve_engine_from_mapping(engine)
    return _resolve_engine_from_attrs(engine)


def _is_prefix_boundary(sql: str, index: int) -> bool:
    if index == 0:
        return True
    prev = sql[index - 1]
    return not (prev.isalnum() or prev in {'_', '$'})


def _consume_line_comment(sql: str, start: int) -> int:
    newline = sql.find('\n', start)
    return len(sql) if newline == -1 else newline


def _consume_block_comment(sql: str, start: int, *, nested: bool) -> int:
    length = len(sql)
    pos = start + 2
    depth = 1
    while pos < length and depth > 0:
        if nested and sql.startswith('/*', pos):
            depth += 1
            pos += 2
        elif sql.startswith('*/', pos):
            depth -= 1
            pos += 2
        else:
            pos += 1
    return pos


def _consume_quoted(
    sql: str,
    start: int,
    quote: str,
    *,
    backslash_escapes: bool,
) -> int:
    length = len(sql)
    quote_len = len(quote)
    pos = start + quote_len
    while pos < length:
        if backslash_escapes and sql[pos] == '\\' and pos + 1 < length:
            pos += 2
            continue
        if sql.startswith(quote, pos):
            if quote_len == 1 and pos + 1 < length and sql[pos + 1] == quote:
                pos += 2
                continue
            return pos + quote_len
        pos += 1
    return length


def _consume_dollar_quote(sql: str, start: int) -> int | None:
    match = _DOLLAR_TAG_RE.match(sql, start)
    if match is None:
        return None
    tag = match.group(0)
    end = sql.find(tag, match.end())
    return len(sql) if end == -1 else end + len(tag)


def _match_string_prefix(sql: str, index: int, engine: EngineKind) -> int:
    """Return prefix length for prefixed string literals, or 0 if none."""
    if not _is_prefix_boundary(sql, index):
        return 0
    two = sql[index : index + 2].lower()
    if (
        engine in {EngineKind.BIGQUERY, EngineKind.UNKNOWN}
        and two in _BQ_STRING_PREFIXES_2
        and index + 2 < len(sql)
        and sql[index + 2] in {"'", '"'}
    ):
        return 2
    one = sql[index].lower()
    if index + 1 >= len(sql):
        return 0
    nxt = sql[index + 1]
    if one == 'e' and engine is not EngineKind.BIGQUERY and nxt == "'":
        return 1
    if (
        engine in {EngineKind.BIGQUERY, EngineKind.UNKNOWN}
        and one in _BQ_STRING_PREFIXES_1
        and nxt in {"'", '"'}
    ):
        return 1
    return 0


def _pick_quote_delimiter(sql: str, quote_pos: int, engine: EngineKind) -> str:
    if engine in {EngineKind.BIGQUERY, EngineKind.UNKNOWN}:
        if sql.startswith("'''", quote_pos):
            return "'''"
        if sql.startswith('"""', quote_pos):
            return '"""'
    return sql[quote_pos]


def _try_consume_comment(sql: str, index: int, engine: EngineKind) -> int | None:
    if sql.startswith('--', index):
        return _consume_line_comment(sql, index + 2)
    if engine is EngineKind.BIGQUERY and sql[index] == '#':
        return _consume_line_comment(sql, index + 1)
    if sql.startswith('/*', index):
        return _consume_block_comment(
            sql,
            index,
            nested=(engine is not EngineKind.BIGQUERY),
        )
    return None


def _try_consume_string_literal(
    sql: str,
    index: int,
    engine: EngineKind,
) -> int | None:
    prefix_len = _match_string_prefix(sql, index, engine)
    if prefix_len > 0:
        quote_pos = index + prefix_len
        quote = _pick_quote_delimiter(sql, quote_pos, engine)
        return _consume_quoted(sql, quote_pos, quote, backslash_escapes=True)
    ch = sql[index]
    if ch == "'":
        quote = _pick_quote_delimiter(sql, index, engine)
        return _consume_quoted(
            sql,
            index,
            quote,
            backslash_escapes=(engine is EngineKind.BIGQUERY),
        )
    if ch == '"' and engine in {EngineKind.BIGQUERY, EngineKind.UNKNOWN}:
        if sql.startswith('"""', index):
            return _consume_quoted(sql, index, '"""', backslash_escapes=True)
        return None
    if (
        ch == '$'
        and engine is not EngineKind.BIGQUERY
        and _is_prefix_boundary(sql, index)
    ):
        return _consume_dollar_quote(sql, index)
    return None


def _try_consume_quoted_identifier(
    sql: str,
    index: int,
    engine: EngineKind,
) -> int | None:
    ch = sql[index]
    if ch == '"':
        return _consume_quoted(
            sql,
            index,
            '"',
            backslash_escapes=(engine is EngineKind.BIGQUERY),
        )
    if ch == '`' and engine in {EngineKind.BIGQUERY, EngineKind.UNKNOWN}:
        return _consume_quoted(
            sql,
            index,
            '`',
            backslash_escapes=(engine is EngineKind.BIGQUERY),
        )
    return None


def _try_consume_special_token(
    sql: str,
    index: int,
    engine: EngineKind,
) -> tuple[int, bool] | None:
    comment_end = _try_consume_comment(sql, index, engine)
    if comment_end is not None:
        return (comment_end, True)
    literal_end = _try_consume_string_literal(sql, index, engine)
    if literal_end is not None:
        return (literal_end, False)
    ident_end = _try_consume_quoted_identifier(sql, index, engine)
    if ident_end is not None:
        return (ident_end, False)
    return None


def _strip_trailing_semicolons_and_space(sql: str) -> str:
    trimmed = sql.strip()
    while trimmed.endswith(';'):
        trimmed = trimmed[:-1].rstrip()
    return trimmed


def _advance_unknown_quoted(
    sql: str,
    pos: int,
    quote: str,
) -> tuple[int, str | None] | None:
    """Advance inside a quoted segment under UNKNOWN, or None if ambiguous."""
    length = len(sql)
    ch = sql[pos]
    if ch == '\\' and pos + 1 < length and sql[pos + 1] in {"'", '"', '`'}:
        return None
    if ch == quote:
        if pos + 1 < length and sql[pos + 1] == quote:
            return (pos + 2, quote)
        return (pos + 1, None)
    return (pos + 1, quote)


def _advance_unknown_block_comment(sql: str, start: int) -> int | None:
    """Return index after a non-nested block comment, or None if nested."""
    end = sql.find('*/', start + 2)
    limit = len(sql) if end == -1 else end
    if sql.find('/*', start + 2, limit) != -1:
        return None
    return limit if end == -1 else end + 2


def _has_ambiguous_unknown_sql(sql: str) -> bool:
    """Return True if SQL uses syntax whose semantics vary under UNKNOWN."""
    length = len(sql)
    pos = 0
    in_quote: str | None = None
    while pos < length:
        if in_quote is not None:
            step = _advance_unknown_quoted(sql, pos, in_quote)
            if step is None:
                return True
            pos, in_quote = step
            continue
        ch = sql[pos]
        if sql.startswith('--', pos):
            pos = _consume_line_comment(sql, pos + 2)
        elif sql.startswith('/*', pos):
            next_pos = _advance_unknown_block_comment(sql, pos)
            if next_pos is None:
                return True
            pos = next_pos
        elif ch == '#':
            return True
        else:
            if ch in {"'", '"', '`'}:
                in_quote = ch
            pos += 1
    return False


def normalize_semantic_sql(
    sql: str | None,
    *,
    engine: EngineKind | str | None = None,
) -> str | None:
    """Normalize SQL formatting and comments while preserving literals verbatim.

    Returns ``None`` for ``None`` input and ``''`` when input contains only
    whitespace, comments, or trailing semicolons. When ``engine`` resolves to
    :attr:`EngineKind.UNKNOWN` and the SQL contains dialect-ambiguous syntax
    (backslash-escaped quotes inside strings or ``#`` outside quotes), falls
    back conservatively without stripping comments or collapsing newlines.
    """
    if sql is None:
        return None
    engine_kind = _resolve_engine_kind(engine)
    if engine_kind is EngineKind.UNKNOWN and _has_ambiguous_unknown_sql(sql):
        return _strip_trailing_semicolons_and_space(sql)
    length = len(sql)
    pos = 0
    out: list[str] = []
    pending_space = False

    while pos < length:
        ch = sql[pos]
        if ch in _SQL_WHITESPACE:
            pending_space = True
            pos += 1
            continue
        special = _try_consume_special_token(sql, pos, engine_kind)
        if special is not None:
            end_pos, is_separator = special
            if is_separator:
                pending_space = True
            else:
                if pending_space and out:
                    out.append(' ')
                out.append(sql[pos:end_pos])
                pending_space = False
            pos = end_pos
            continue
        if pending_space and out:
            out.append(' ')
        out.append(ch)
        pending_space = False
        pos += 1

    while out and out[-1] in {';', ' '}:
        out.pop()
    return ''.join(out)


# ---------------------------------------------------------------------------
# Canonical serialization & secret protection
# ---------------------------------------------------------------------------


def canonical_json(value: Any) -> str:  # noqa: ANN401
    """Serialize a canonicalized value into deterministic ASCII JSON."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=True,
        allow_nan=False,
    )


def _canonicalize_float(value: float) -> float | dict[str, str]:
    if math.isnan(value):
        return {'$float': 'nan'}
    if math.isinf(value):
        return {'$float': 'inf' if value > 0 else '-inf'}
    return 0.0 if value == 0.0 else value


def _canonicalize_decimal(value: Decimal) -> dict[str, str]:
    if value.is_nan():
        return {'$decimal': 'nan'}
    if value.is_infinite():
        return {'$decimal': '-inf' if value.is_signed() else 'inf'}
    normalized = value.normalize()
    if normalized == 0:
        return {'$decimal': '0'}
    return {'$decimal': format(normalized, 'f')}


def _canonicalize_number(value: int | float | Decimal) -> Any:  # noqa: ANN401
    if isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return _canonicalize_float(value)
    return _canonicalize_decimal(value)


def _canonicalize_temporal(value: date | time | timedelta) -> Any:  # noqa: ANN401
    if isinstance(value, datetime):
        return _to_utc_datetime(value).isoformat()
    if isinstance(value, timedelta):
        total_us = (value.days * 86_400 + value.seconds) * 1_000_000 + (
            value.microseconds
        )
        return {'$timedelta_us': total_us}
    return value.isoformat()


def _canonicalize_bytes(value: bytes | bytearray | memoryview) -> dict[str, str]:
    return {'$bytes_sha256': hashlib.sha256(bytes(value)).hexdigest()}


def _canonicalize_raw_scalar(
    value: Any,  # noqa: ANN401
    *,
    seen: frozenset[int],
) -> tuple[bool, Any]:
    matched = True
    result: Any = None
    if value is None or isinstance(value, (bool, int, str)):
        result = value
    elif isinstance(value, (float, Decimal)):
        result = _canonicalize_number(value)
    elif isinstance(value, (date, time, timedelta)):
        result = _canonicalize_temporal(value)
    elif isinstance(value, (bytes, bytearray, memoryview)):
        result = _canonicalize_bytes(value)
    elif isinstance(value, Enum):
        result = _canonicalize_raw_for_hash(value.value, seen=seen)
    elif isinstance(value, os.PathLike):
        raw_path = os.fspath(value)
        result = (
            _canonicalize_bytes(raw_path) if isinstance(raw_path, bytes) else raw_path
        )
    else:
        matched = False
    return (matched, result)


def _canonicalize_raw_for_hash(
    value: Any,  # noqa: ANN401
    *,
    seen: frozenset[int] = frozenset(),
) -> Any:  # noqa: ANN401
    """Canonicalize raw values solely for computing opaque secret digests."""
    matched, result = _canonicalize_raw_scalar(value, seen=seen)
    if matched:
        return result
    return _canonicalize_raw_container(value, seen=seen)


def _safe_object_fallback(value: object, *, redact: bool) -> dict[str, str]:
    qual = f'{type(value).__module__}.{type(value).__qualname__}'
    if type(value).__repr__ is object.__repr__:
        return {'__type__': qual}
    text = _MEMORY_ADDR_RE.sub('', repr(value))
    if redact:
        text = redact_secrets(text)
    return {'__type__': qual, 'repr': text}


def _canonicalize_raw_container(
    value: Any,  # noqa: ANN401
    *,
    seen: frozenset[int],
) -> Any:  # noqa: ANN401
    obj_id = id(value)
    if obj_id in seen:
        return {'__type__': type(value).__qualname__, '$cycle': True}
    next_seen = seen | {obj_id}
    if isinstance(value, Mapping):
        items = sorted(
            ((str(k), v) for k, v in value.items()), key=lambda pair: pair[0]
        )
        return {k: _canonicalize_raw_for_hash(v, seen=next_seen) for k, v in items}
    if isinstance(value, (set, frozenset)):
        converted = [_canonicalize_raw_for_hash(item, seen=next_seen) for item in value]
        return sorted(converted, key=canonical_json)
    if isinstance(value, (list, tuple)):
        return [_canonicalize_raw_for_hash(item, seen=next_seen) for item in value]
    dumped = _extract_object_mapping(value)
    if dumped is not None:
        return _canonicalize_raw_for_hash(dumped, seen=next_seen)
    return _safe_object_fallback(value, redact=False)


def _extract_object_mapping(value: object) -> dict[str, Any] | None:
    if isinstance(value, type):
        return None
    type_name = type(value).__qualname__
    to_dict = getattr(value, 'to_dict', None)
    if callable(to_dict):
        result = to_dict()
        if isinstance(result, Mapping):
            payload = dict(result)
            payload.setdefault('__type__', type_name)
            return payload
    model_dump = getattr(value, 'model_dump', None)
    if callable(model_dump):
        result = model_dump(mode='json')
        if isinstance(result, Mapping):
            payload = dict(result)
            payload.setdefault('__type__', type_name)
            return payload
    if dataclasses.is_dataclass(value):
        payload = {'__type__': type_name}
        for dc_field in dataclasses.fields(value):
            payload[dc_field.name] = getattr(value, dc_field.name)
        return payload
    return None


def _apply_sensitive_policy(
    key: str,
    value: Any,  # noqa: ANN401
    policy: SensitiveParameterPolicy,
) -> Any:  # noqa: ANN401
    if policy is SensitiveParameterPolicy.EXCLUDE:
        return '[REDACTED_EXCLUDED]'
    if policy is SensitiveParameterPolicy.REDACT:
        return '[REDACTED]'
    return {'$sensitive_sha256': _secret_digest(key, value)}


def _canonicalize_string(
    value: str,
    *,
    key_hint: str | None,
    sensitive_policy: SensitiveParameterPolicy,
) -> Any:  # noqa: ANN401
    redacted = redact_secrets(value)
    if redacted != value and sensitive_policy is SensitiveParameterPolicy.HASH:
        return {
            '$redacted': redacted,
            '$sensitive_sha256': _secret_digest(key_hint or '', value),
        }
    return redacted


def _canonicalize_container(
    value: Any,  # noqa: ANN401
    *,
    sensitive_keys: frozenset[str],
    sensitive_policy: SensitiveParameterPolicy,
    seen: frozenset[int],
) -> Any:  # noqa: ANN401
    obj_id = id(value)
    if obj_id in seen:
        return {'__type__': type(value).__qualname__, '$cycle': True}
    next_seen = seen | {obj_id}
    if isinstance(value, Mapping):
        items = sorted(
            ((str(k), v) for k, v in value.items()), key=lambda pair: pair[0]
        )
        result: dict[str, Any] = {}
        for k, v in items:
            if (
                sensitive_policy is SensitiveParameterPolicy.EXCLUDE
                and _is_sensitive_key(k, sensitive_keys)
            ):
                continue
            result[k] = _canonicalize_value(
                v,
                key_hint=k,
                sensitive_keys=sensitive_keys,
                sensitive_policy=sensitive_policy,
                seen=next_seen,
            )
        return result
    if isinstance(value, (set, frozenset)):
        converted = [
            _canonicalize_value(
                item,
                key_hint=None,
                sensitive_keys=sensitive_keys,
                sensitive_policy=sensitive_policy,
                seen=next_seen,
            )
            for item in value
        ]
        return sorted(converted, key=canonical_json)
    if isinstance(value, (list, tuple)):
        return [
            _canonicalize_value(
                item,
                key_hint=None,
                sensitive_keys=sensitive_keys,
                sensitive_policy=sensitive_policy,
                seen=next_seen,
            )
            for item in value
        ]
    dumped = _extract_object_mapping(value)
    if dumped is not None:
        return _canonicalize_value(
            dumped,
            key_hint=None,
            sensitive_keys=sensitive_keys,
            sensitive_policy=sensitive_policy,
            seen=next_seen,
        )
    return _safe_object_fallback(value, redact=True)


def _canonicalize_scalar_value(
    value: Any,  # noqa: ANN401
    *,
    key_hint: str | None,
    sensitive_keys: frozenset[str],
    sensitive_policy: SensitiveParameterPolicy,
    seen: frozenset[int],
) -> tuple[bool, Any]:
    matched = True
    result: Any = None
    if value is None or isinstance(value, (bool, int)):
        result = value
    elif isinstance(value, (float, Decimal)):
        result = _canonicalize_number(value)
    elif isinstance(value, str):
        result = _canonicalize_string(
            value, key_hint=key_hint, sensitive_policy=sensitive_policy
        )
    elif isinstance(value, (bytes, bytearray, memoryview)):
        result = _canonicalize_bytes(value)
    elif isinstance(value, (date, time, timedelta)):
        result = _canonicalize_temporal(value)
    elif isinstance(value, Enum):
        result = _canonicalize_value(
            value.value,
            key_hint=key_hint,
            sensitive_keys=sensitive_keys,
            sensitive_policy=sensitive_policy,
            seen=seen,
        )
    elif isinstance(value, os.PathLike):
        raw_path = os.fspath(value)
        result = (
            _canonicalize_bytes(raw_path)
            if isinstance(raw_path, bytes)
            else _canonicalize_string(
                raw_path, key_hint=key_hint, sensitive_policy=sensitive_policy
            )
        )
    else:
        matched = False
    return (matched, result)


def _canonicalize_value(
    value: Any,  # noqa: ANN401
    *,
    key_hint: str | None,
    sensitive_keys: frozenset[str],
    sensitive_policy: SensitiveParameterPolicy,
    seen: frozenset[int],
) -> Any:  # noqa: ANN401
    if _is_sensitive_key(key_hint, sensitive_keys):
        return _apply_sensitive_policy(key_hint or '', value, sensitive_policy)
    matched, result = _canonicalize_scalar_value(
        value,
        key_hint=key_hint,
        sensitive_keys=sensitive_keys,
        sensitive_policy=sensitive_policy,
        seen=seen,
    )
    if matched:
        return result
    return _canonicalize_container(
        value,
        sensitive_keys=sensitive_keys,
        sensitive_policy=sensitive_policy,
        seen=seen,
    )


def canonicalize_plan_value(
    value: Any,  # noqa: ANN401
    *,
    key_hint: str | None = None,
    sensitive_keys: frozenset[str] = frozenset(),
    sensitive_policy: SensitiveParameterPolicy = SensitiveParameterPolicy.REDACT,
) -> Any:  # noqa: ANN401
    """Convert arbitrary values into deterministic, secret-safe JSON structures."""
    return _canonicalize_value(
        value,
        key_hint=key_hint,
        sensitive_keys=_normalize_sensitive_keys(sensitive_keys),
        sensitive_policy=SensitiveParameterPolicy(sensitive_policy),
        seen=frozenset(),
    )


# ---------------------------------------------------------------------------
# Component canonicalizers
# ---------------------------------------------------------------------------


def _protect_sql_string(
    normalized_sql: str,
    sensitive_policy: SensitiveParameterPolicy,
) -> Any:  # noqa: ANN401
    redacted = redact_secrets(normalized_sql)
    if redacted != normalized_sql and sensitive_policy is SensitiveParameterPolicy.HASH:
        return {
            'sql': redacted,
            'secret_digest': _sql_secret_digest(normalized_sql),
        }
    return redacted


def _canonicalize_sql_value(
    value: Any,  # noqa: ANN401
    *,
    engine: EngineKind,
    sensitive_keys: frozenset[str],
    sensitive_policy: SensitiveParameterPolicy,
) -> Any:  # noqa: ANN401
    if value is None:
        return None
    if isinstance(value, str):
        normalized = normalize_semantic_sql(value, engine=engine)
        return _protect_sql_string(normalized or '', sensitive_policy)
    if isinstance(value, Sequence) and not isinstance(
        value, (bytes, bytearray, memoryview)
    ):
        return [
            _canonicalize_sql_value(
                item,
                engine=engine,
                sensitive_keys=sensitive_keys,
                sensitive_policy=sensitive_policy,
            )
            for item in value
        ]
    if isinstance(value, Mapping):
        return _canonicalize_sql_mapping(
            value,
            engine=engine,
            sensitive_keys=sensitive_keys,
            sensitive_policy=sensitive_policy,
        )
    return canonicalize_plan_value(
        value,
        sensitive_keys=sensitive_keys,
        sensitive_policy=sensitive_policy,
    )


def _canonicalize_sql_mapping(
    mapping: Mapping[Any, Any],
    *,
    engine: EngineKind,
    sensitive_keys: frozenset[str],
    sensitive_policy: SensitiveParameterPolicy,
) -> dict[str, Any]:
    norm_keys = _normalize_sensitive_keys(sensitive_keys)
    result: dict[str, Any] = {}
    for key, item in sorted(
        ((str(k), v) for k, v in mapping.items()),
        key=lambda pair: pair[0],
    ):
        if _is_sensitive_key(key, norm_keys):
            if sensitive_policy is SensitiveParameterPolicy.EXCLUDE:
                continue
            result[key] = _apply_sensitive_policy(key, item, sensitive_policy)
        elif key in _SQL_MAPPING_KEYS and isinstance(item, str):
            normalized = normalize_semantic_sql(item, engine=engine)
            result[key] = _protect_sql_string(normalized or '', sensitive_policy)
        else:
            result[key] = _canonicalize_value(
                item,
                key_hint=key,
                sensitive_keys=norm_keys,
                sensitive_policy=sensitive_policy,
                seen=frozenset(),
            )
    return result


def _normalize_engine_entry(
    value: Any,  # noqa: ANN401
    *,
    sensitive_keys: frozenset[str] = frozenset(),
    sensitive_policy: SensitiveParameterPolicy = SensitiveParameterPolicy.REDACT,
) -> Any:  # noqa: ANN401
    if value is None:
        return None
    if isinstance(value, EngineKind):
        return value.value
    if isinstance(value, str):
        resolved = _resolve_engine_kind(value)
        if resolved is not EngineKind.UNKNOWN:
            return resolved.value
        return redact_secrets(value.strip().lower())
    return canonicalize_plan_value(
        value,
        sensitive_keys=sensitive_keys,
        sensitive_policy=sensitive_policy,
    )


def _canonicalize_engine_component(
    engine: Any,  # noqa: ANN401
    *,
    sensitive_keys: frozenset[str] = frozenset(),
    sensitive_policy: SensitiveParameterPolicy = SensitiveParameterPolicy.REDACT,
) -> Any:  # noqa: ANN401
    if engine is None or isinstance(engine, (EngineKind, str)):
        return _normalize_engine_entry(
            engine,
            sensitive_keys=sensitive_keys,
            sensitive_policy=sensitive_policy,
        )
    norm_keys = _normalize_sensitive_keys(sensitive_keys)
    if isinstance(engine, Mapping):
        result: dict[str, Any] = {}
        for key, item in sorted(
            ((str(k), v) for k, v in engine.items()),
            key=lambda pair: pair[0],
        ):
            if _is_sensitive_key(key, norm_keys):
                if sensitive_policy is SensitiveParameterPolicy.EXCLUDE:
                    continue
                result[key] = _apply_sensitive_policy(key, item, sensitive_policy)
            elif key in _ENGINE_MAPPING_KEYS:
                result[key] = _normalize_engine_entry(
                    item,
                    sensitive_keys=norm_keys,
                    sensitive_policy=sensitive_policy,
                )
            else:
                result[key] = canonicalize_plan_value(
                    item,
                    key_hint=key,
                    sensitive_keys=norm_keys,
                    sensitive_policy=sensitive_policy,
                )
        return result
    return canonicalize_plan_value(
        engine,
        sensitive_keys=norm_keys,
        sensitive_policy=sensitive_policy,
    )


def _try_write_mode_kind(write_mode: Any) -> WriteModeKind | None:  # noqa: ANN401
    if isinstance(write_mode, WriteModeKind):
        return write_mode
    try:
        return write_mode_kind(write_mode)
    except ValueError:
        return None


def _resolve_write_mode_kind_name(write_mode: Any) -> str | None:  # noqa: ANN401
    kind = _try_write_mode_kind(write_mode)
    if kind is not None:
        return kind.value
    if isinstance(write_mode, str) and write_mode.strip().lower() == 'scd2':
        return 'scd2'
    if (
        dataclasses.is_dataclass(write_mode)
        and not isinstance(write_mode, type)
        and type(write_mode).__module__ == 'airsql.modes'
        and type(write_mode).__qualname__ == 'SCD2'
    ):
        return 'scd2'
    if isinstance(write_mode, Mapping):
        for key in ('kind', 'type', '__type__'):
            raw_kind = write_mode.get(key)
            if isinstance(raw_kind, str) and raw_kind.strip().lower() == 'scd2':
                return 'scd2'
    return None


def _canonicalize_write_mode_mapping(
    mapping: Mapping[Any, Any],
    *,
    kind_name: str | None,
    engine: EngineKind,
    sensitive_policy: SensitiveParameterPolicy,
    sensitive_keys: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    norm_keys = _normalize_sensitive_keys(sensitive_keys)
    result: dict[str, Any] = {}
    for key, item in sorted(
        ((str(k), v) for k, v in mapping.items()),
        key=lambda pair: pair[0],
    ):
        if _is_sensitive_key(key, norm_keys):
            if sensitive_policy is SensitiveParameterPolicy.EXCLUDE:
                continue
            result[key] = _apply_sensitive_policy(key, item, sensitive_policy)
        elif key in _WRITE_MODE_SQL_KEYS and isinstance(item, str):
            normalized = normalize_semantic_sql(item, engine=engine)
            result[key] = _protect_sql_string(normalized or '', sensitive_policy)
        else:
            result[key] = canonicalize_plan_value(
                item,
                key_hint=key,
                sensitive_keys=norm_keys,
                sensitive_policy=sensitive_policy,
            )
    if kind_name is not None:
        result.setdefault('kind', kind_name)
    return result


def _canonicalize_write_mode_component(
    write_mode: Any,  # noqa: ANN401
    *,
    engine: EngineKind,
    sensitive_policy: SensitiveParameterPolicy,
    sensitive_keys: frozenset[str] = frozenset(),
) -> Any:  # noqa: ANN401
    if write_mode is None:
        return None
    kind_name = _resolve_write_mode_kind_name(write_mode)
    if isinstance(write_mode, (WriteModeKind, str)):
        if kind_name is not None:
            return {'kind': kind_name}
        return {'kind': redact_secrets(write_mode.strip().lower())}
    if dataclasses.is_dataclass(write_mode) and not isinstance(write_mode, type):
        raw_fields = {
            '__type__': type(write_mode).__qualname__,
            **{
                dc_field.name: getattr(write_mode, dc_field.name)
                for dc_field in dataclasses.fields(write_mode)
            },
        }
        return _canonicalize_write_mode_mapping(
            raw_fields,
            kind_name=kind_name,
            engine=engine,
            sensitive_policy=sensitive_policy,
            sensitive_keys=sensitive_keys,
        )
    if isinstance(write_mode, Mapping):
        return _canonicalize_write_mode_mapping(
            write_mode,
            kind_name=kind_name,
            engine=engine,
            sensitive_policy=sensitive_policy,
            sensitive_keys=sensitive_keys,
        )
    return canonicalize_plan_value(
        write_mode,
        sensitive_keys=sensitive_keys,
        sensitive_policy=sensitive_policy,
    )


def _component_digest(component: PlanComponent, payload: Any) -> str:  # noqa: ANN401
    return _sha256_hex(
        f'{_DOMAIN_COMPONENT}\x00{component.value}\x00{canonical_json(payload)}'
    )


def _compute_plan_digest(component_digests: Mapping[PlanComponent, str]) -> str:
    payload = {
        'schema': PLAN_FINGERPRINT_SCHEMA,
        'fingerprint_version': PLAN_FINGERPRINT_VERSION,
        'algorithm': PLAN_FINGERPRINT_ALGORITHM,
        'component_digests': {
            comp.value: component_digests[comp] for comp in _ALL_PLAN_COMPONENTS
        },
    }
    return _sha256_hex(f'{_DOMAIN_PLAN}\x00{canonical_json(payload)}')


def _coerce_component_digests(
    raw: Mapping[PlanComponent, str] | Mapping[str, str],
) -> MappingProxyType[PlanComponent, str]:
    normalized: dict[PlanComponent, str] = {}
    for key, value in raw.items():
        comp = key if isinstance(key, PlanComponent) else PlanComponent(key)
        if not _is_sha256_hex(value):
            raise ValueError(
                f'Component digest for {comp.value!r} must be a '
                '64-character lowercase hex string'
            )
        normalized[comp] = value
    missing = [comp.value for comp in _ALL_PLAN_COMPONENTS if comp not in normalized]
    if missing:
        raise ValueError(f'Missing plan component digest(s): {", ".join(missing)}')
    return MappingProxyType({comp: normalized[comp] for comp in _ALL_PLAN_COMPONENTS})


# ---------------------------------------------------------------------------
# 3-Way Identity Types
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class DefinitionIdentity:
    """Stable identity of a static SQL transformation definition."""

    digest: str
    fingerprint_version: int = PLAN_FINGERPRINT_VERSION
    operation: str | None = None
    provider_kind: str | None = None
    source_ref: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'digest', redact_secrets(self.digest))
        object.__setattr__(self, 'operation', _redact_optional(self.operation))
        object.__setattr__(self, 'provider_kind', _redact_optional(self.provider_kind))
        object.__setattr__(self, 'source_ref', _redact_optional(self.source_ref))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'digest': self.digest,
            'fingerprint_version': self.fingerprint_version,
            'operation': self.operation,
            'provider_kind': self.provider_kind,
            'source_ref': self.source_ref,
        }

    @classmethod
    def from_dict(cls, raw: object) -> DefinitionIdentity | None:
        """Deserialize a :class:`DefinitionIdentity` or return ``None``."""
        if not isinstance(raw, Mapping):
            return None
        digest = raw.get('digest')
        version = raw.get('fingerprint_version', PLAN_FINGERPRINT_VERSION)
        if not _is_non_empty_str(digest) or not _is_strict_int(version):
            return None
        if version != PLAN_FINGERPRINT_VERSION:
            return None
        operation = raw.get('operation')
        provider_kind = raw.get('provider_kind')
        source_ref = raw.get('source_ref')
        if not all(
            item is None or isinstance(item, str)
            for item in (operation, provider_kind, source_ref)
        ):
            return None
        return cls(
            digest=digest,
            fingerprint_version=version,
            operation=operation,
            provider_kind=provider_kind,
            source_ref=source_ref,
        )


def _extract_provider_info(
    provider: object,
    *,
    dialect: EngineKind,
) -> tuple[Any, str | None, str | None]:
    if provider is None:
        return (None, None, None)
    if isinstance(provider, Mapping):
        kind = provider.get('kind')
        file_path = provider.get('file_path')
        callable_name = provider.get('callable_name') or provider.get('qualname')
        source_ref = file_path or callable_name
        payload = _canonicalize_sql_mapping(
            provider,
            engine=dialect,
            sensitive_keys=frozenset(),
            sensitive_policy=SensitiveParameterPolicy.HASH,
        )
        return (
            payload,
            kind if isinstance(kind, str) else None,
            source_ref if isinstance(source_ref, str) else None,
        )
    sql_attr = getattr(provider, 'sql', None)
    if isinstance(sql_attr, str):
        normalized = normalize_semantic_sql(sql_attr, engine=dialect)
        return (
            {
                'kind': 'static',
                'sql': _protect_sql_string(
                    normalized or '', SensitiveParameterPolicy.HASH
                ),
            },
            'static',
            None,
        )
    file_path = getattr(provider, 'file_path', None)
    if isinstance(file_path, str):
        return (
            {
                'kind': 'file',
                'file_path': redact_secrets(file_path),
                'base_path': _redact_optional(getattr(provider, 'base_path', None)),
            },
            'file',
            file_path,
        )
    callable_name = getattr(provider, 'qualname', None) or getattr(
        provider, 'callable_name', None
    )
    if isinstance(callable_name, str):
        return (
            {
                'kind': 'callable',
                'callable_name': redact_secrets(callable_name),
                'module': _redact_optional(getattr(provider, 'module', None)),
            },
            'callable',
            callable_name,
        )
    return (
        canonicalize_plan_value(
            provider, sensitive_policy=SensitiveParameterPolicy.HASH
        ),
        type(provider).__name__.lower(),
        None,
    )


def _definition_dict_from_object(target: object) -> dict[str, Any]:
    to_dict = getattr(target, 'to_dict', None)
    if callable(to_dict):
        result = to_dict()
        if isinstance(result, Mapping):
            return dict(result)
    keys = (
        'operation',
        'provider',
        'source_conn',
        'inputs',
        'output',
        'write_mode',
        'policy',
        'timestamp_column',
        'as_dict',
        'parameter_names',
    )
    return {key: getattr(target, key, None) for key in keys}


def _strip_runtime_keys(mapping: Mapping[Any, Any]) -> dict[str, Any]:
    return {
        str(key): value
        for key, value in mapping.items()
        if str(key) not in _RUNTIME_EXCLUDED_KEYS
    }


def compute_definition_identity(
    target: SQLTransformationDefinition | str | Mapping[str, Any] | object,
    *,
    operation: str | None = None,
    provider_kind: str | None = None,
    source_ref: str | None = None,
    dialect: EngineKind | str | None = None,
) -> DefinitionIdentity:
    """Compute a static :class:`DefinitionIdentity` excluding runtime context."""
    engine = _resolve_engine_kind(dialect)
    resolved_op = operation
    resolved_provider_kind = provider_kind
    resolved_source_ref = source_ref

    if isinstance(target, str):
        normalized = normalize_semantic_sql(target, engine=engine)
        payload: dict[str, Any] = {
            'operation': resolved_op,
            'provider_kind': resolved_provider_kind or 'static',
            'sql': _protect_sql_string(normalized or '', SensitiveParameterPolicy.HASH),
        }
        resolved_provider_kind = resolved_provider_kind or 'static'
    else:
        raw_map = (
            _strip_runtime_keys(target)
            if isinstance(target, Mapping)
            else _strip_runtime_keys(_definition_dict_from_object(target))
        )
        raw_op = raw_map.get('operation')
        if resolved_op is None and isinstance(raw_op, str):
            resolved_op = raw_op
        provider_payload, inf_kind, inf_ref = _extract_provider_info(
            raw_map.get('provider'),
            dialect=engine,
        )
        if resolved_provider_kind is None:
            resolved_provider_kind = inf_kind
        if resolved_source_ref is None:
            resolved_source_ref = inf_ref
        payload = _canonicalize_sql_mapping(
            raw_map,
            engine=engine,
            sensitive_keys=frozenset(),
            sensitive_policy=SensitiveParameterPolicy.HASH,
        )
        if 'provider' in raw_map:
            payload['provider'] = provider_payload
        if 'write_mode' in raw_map:
            payload['write_mode'] = _canonicalize_write_mode_component(
                raw_map.get('write_mode'),
                engine=engine,
                sensitive_policy=SensitiveParameterPolicy.HASH,
            )

    digest = _sha256_hex(f'{_DOMAIN_DEFINITION}\x00{canonical_json(payload)}')
    return DefinitionIdentity(
        digest=digest,
        fingerprint_version=PLAN_FINGERPRINT_VERSION,
        operation=resolved_op,
        provider_kind=resolved_provider_kind,
        source_ref=resolved_source_ref,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionPlanSpec:
    """Inputs defining a concrete execution plan for fingerprinting."""

    sql: Any = None
    bindings: Any = None
    schema: Any = None
    schema_contract: Any = None
    policy: Any = None
    engine: Any = None
    write_mode: Any = None
    artifacts: Any = None
    parameters: Mapping[str, Any] | None = None
    sensitive_parameter_keys: frozenset[str] = frozenset()
    sensitive_parameter_policy: SensitiveParameterPolicy = SensitiveParameterPolicy.HASH
    definition_digest: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'sensitive_parameter_policy',
            SensitiveParameterPolicy(self.sensitive_parameter_policy),
        )
        object.__setattr__(
            self,
            'sensitive_parameter_keys',
            frozenset(self.sensitive_parameter_keys),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionPlanFingerprint:
    """Versioned, component-addressed SHA-256 fingerprint of an execution plan."""

    digest: str
    fingerprint_version: int = PLAN_FINGERPRINT_VERSION
    schema: str = PLAN_FINGERPRINT_SCHEMA
    algorithm: str = PLAN_FINGERPRINT_ALGORITHM
    component_digests: Mapping[PlanComponent, str] = field(
        default_factory=lambda: MappingProxyType({})
    )
    definition_digest: str | None = None

    def __post_init__(self) -> None:
        if not _is_sha256_hex(self.digest):
            raise ValueError('digest must be a 64-character lowercase hex string')
        object.__setattr__(
            self,
            'component_digests',
            _coerce_component_digests(self.component_digests),
        )
        if self.fingerprint_version == PLAN_FINGERPRINT_VERSION:
            expected_digest = _compute_plan_digest(self.component_digests)
            if self.digest != expected_digest:
                raise ValueError(
                    'digest does not match canonical digest of component_digests'
                )
        object.__setattr__(
            self, 'definition_digest', _redact_optional(self.definition_digest)
        )

    @property
    def short_digest(self) -> str:
        """Return the first 32 hex characters of the plan digest."""
        return self.digest[:32]

    @property
    def versioned_digest(self) -> str:
        """Return the version-prefixed digest string."""
        return f'v{self.fingerprint_version}:{self.digest}'

    @property
    def short_component_digests(self) -> dict[str, str]:
        """Return 16-character prefixes for every component digest."""
        return {
            comp.value: self.component_digests[comp][:16]
            for comp in _ALL_PLAN_COMPONENTS
        }

    def component_digest(self, component: PlanComponent | str) -> str:
        """Return the digest for a single :class:`PlanComponent`."""
        comp = (
            component
            if isinstance(component, PlanComponent)
            else PlanComponent(component)
        )
        return self.component_digests[comp]

    def matches(
        self, other: ExecutionPlanFingerprint | Mapping[str, Any] | str
    ) -> bool:
        """Return ``True`` when ``other`` matches this plan fingerprint."""
        return self.compare(other).matched

    def compare(
        self, other: ExecutionPlanFingerprint | Mapping[str, Any] | str
    ) -> PlanComparison:
        """Compare this fingerprint against ``other`` with component diffs."""
        return compare_plan_fingerprints(self, other)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'schema': self.schema,
            'fingerprint_version': self.fingerprint_version,
            'algorithm': self.algorithm,
            'digest': self.digest,
            'component_digests': {
                comp.value: self.component_digests[comp]
                for comp in _ALL_PLAN_COMPONENTS
            },
            'definition_digest': self.definition_digest,
        }

    @classmethod
    def from_dict(cls, raw: object) -> ExecutionPlanFingerprint | None:
        """Deserialize an :class:`ExecutionPlanFingerprint` or return ``None``."""
        if not isinstance(raw, Mapping):
            return None
        schema = raw.get('schema')
        version = raw.get('fingerprint_version')
        algorithm = raw.get('algorithm')
        digest = raw.get('digest')
        raw_components = raw.get('component_digests')
        definition_digest = raw.get('definition_digest')
        if (
            schema != PLAN_FINGERPRINT_SCHEMA
            or not _is_strict_int(version)
            or version != PLAN_FINGERPRINT_VERSION
            or algorithm != PLAN_FINGERPRINT_ALGORITHM
            or not _is_non_empty_str(digest)
            or not isinstance(raw_components, Mapping)
            or not (definition_digest is None or _is_non_empty_str(definition_digest))
        ):
            return None
        try:
            components = _coerce_component_digests(raw_components)
            return cls(
                digest=digest,
                fingerprint_version=version,
                schema=schema,
                algorithm=algorithm,
                component_digests=components,
                definition_digest=definition_digest,
            )
        except ValueError:
            return None


def fingerprint_execution_plan(spec: ExecutionPlanSpec) -> ExecutionPlanFingerprint:
    """Compute a deterministic :class:`ExecutionPlanFingerprint` from ``spec``."""
    resolved_engine = _resolve_engine_kind(spec.engine)
    sql_payload = {
        'statement': _canonicalize_sql_value(
            spec.sql,
            engine=resolved_engine,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
        'parameters': canonicalize_plan_value(
            {} if spec.parameters is None else spec.parameters,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
    }
    component_payloads: dict[PlanComponent, Any] = {
        PlanComponent.SQL: sql_payload,
        PlanComponent.BINDINGS: canonicalize_plan_value(
            spec.bindings,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
        PlanComponent.SCHEMA: {
            'schema': canonicalize_plan_value(
                spec.schema,
                sensitive_keys=spec.sensitive_parameter_keys,
                sensitive_policy=spec.sensitive_parameter_policy,
            ),
            'schema_contract': canonicalize_plan_value(
                spec.schema_contract,
                sensitive_keys=spec.sensitive_parameter_keys,
                sensitive_policy=spec.sensitive_parameter_policy,
            ),
        },
        PlanComponent.POLICY: canonicalize_plan_value(
            spec.policy,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
        PlanComponent.ENGINE: _canonicalize_engine_component(
            spec.engine,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
        PlanComponent.WRITE_MODE: _canonicalize_write_mode_component(
            spec.write_mode,
            engine=resolved_engine,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
        PlanComponent.ARTIFACTS: canonicalize_plan_value(
            spec.artifacts,
            sensitive_keys=spec.sensitive_parameter_keys,
            sensitive_policy=spec.sensitive_parameter_policy,
        ),
    }
    component_digests = {
        comp: _component_digest(comp, component_payloads[comp])
        for comp in _ALL_PLAN_COMPONENTS
    }
    return ExecutionPlanFingerprint(
        digest=_compute_plan_digest(component_digests),
        fingerprint_version=PLAN_FINGERPRINT_VERSION,
        schema=PLAN_FINGERPRINT_SCHEMA,
        algorithm=PLAN_FINGERPRINT_ALGORITHM,
        component_digests=component_digests,
        definition_digest=spec.definition_digest,
    )


def _extract_definition_sql(
    raw_map: Mapping[str, Any],
    rendered_sql: str | None,
) -> Any:  # noqa: ANN401
    if rendered_sql is not None:
        return rendered_sql
    provider = raw_map.get('provider')
    if provider is not None:
        sql_attr = getattr(provider, 'sql', None)
        if isinstance(sql_attr, str):
            return sql_attr
        if isinstance(provider, Mapping) and 'sql' in provider:
            return provider['sql']
        return provider
    return raw_map.get('sql')


def _infer_engine_from_definition(raw_map: Mapping[str, Any]) -> EngineKind:
    output = raw_map.get('output')
    output_db_type = _get_attr_or_key(output, 'db_type')
    resolved = _resolve_engine_kind(output_db_type)
    if resolved is not EngineKind.UNKNOWN:
        return resolved
    inputs = raw_map.get('inputs')
    if (
        isinstance(inputs, Sequence)
        and not isinstance(inputs, (str, bytes, bytearray, memoryview))
        and inputs
    ):
        first_input = inputs[0]
        table = _get_attr_or_key(first_input, 'table')
        input_db_type = _get_attr_or_key(table, 'db_type')
        if input_db_type is None:
            input_db_type = _get_attr_or_key(first_input, 'db_type')
        resolved = _resolve_engine_kind(input_db_type)
        if resolved is not EngineKind.UNKNOWN:
            return resolved
    return EngineKind.UNKNOWN


def _extract_definition_engine(
    raw_map: Mapping[str, Any],
    routing_decision: Any,  # noqa: ANN401
) -> Any:  # noqa: ANN401
    if routing_decision is None:
        inferred = _infer_engine_from_definition(raw_map)
        result: dict[str, Any] = {'operation': raw_map.get('operation')}
        if inferred is not EngineKind.UNKNOWN:
            result['engine'] = inferred
        return result
    if isinstance(routing_decision, Mapping):
        engine_info = dict(routing_decision)
    else:
        to_dict = getattr(routing_decision, 'to_dict', None)
        engine_info = (
            dict(to_dict())
            if callable(to_dict)
            else {
                'source_engine': getattr(routing_decision, 'source_engine', None),
                'destination_engine': getattr(
                    routing_decision, 'destination_engine', None
                ),
                'direction': getattr(routing_decision, 'direction', None),
                'backend': getattr(routing_decision, 'backend', None),
                'selected_strategy': getattr(
                    routing_decision, 'selected_strategy', None
                ),
                'selected_route': getattr(routing_decision, 'selected_route', None),
            }
        )
    if _resolve_engine_from_mapping(engine_info) is EngineKind.UNKNOWN:
        inferred = _infer_engine_from_definition(raw_map)
        if inferred is not EngineKind.UNKNOWN:
            engine_info['engine'] = inferred
    engine_info.setdefault('operation', raw_map.get('operation'))
    return engine_info


def fingerprint_from_definition(
    definition: SQLTransformationDefinition | Mapping[str, Any] | object,
    *,
    rendered_sql: str | None = None,
    bindings: Any = None,  # noqa: ANN401
    schema: Any = None,  # noqa: ANN401
    routing_decision: Any = None,  # noqa: ANN401
    artifacts: Any = None,  # noqa: ANN401
    parameters: Mapping[str, Any] | None = None,
) -> ExecutionPlanFingerprint:
    """Build an :class:`ExecutionPlanFingerprint` from a transformation definition."""
    raw_map = (
        dict(definition)
        if isinstance(definition, Mapping)
        else _definition_dict_from_object(definition)
    )
    def_identity = compute_definition_identity(definition)
    effective_bindings = (
        bindings
        if bindings is not None
        else {
            'source_conn': raw_map.get('source_conn'),
            'inputs': raw_map.get('inputs'),
            'output': raw_map.get('output'),
        }
    )
    policy_payload: Any = raw_map.get('policy')
    if routing_decision is not None:
        policy_payload = {
            'definition_policy': raw_map.get('policy'),
            'routing_decision': routing_decision,
        }
    spec = ExecutionPlanSpec(
        sql=_extract_definition_sql(raw_map, rendered_sql),
        bindings=effective_bindings,
        schema=schema,
        policy=policy_payload,
        engine=_extract_definition_engine(raw_map, routing_decision),
        write_mode=raw_map.get('write_mode'),
        artifacts=artifacts,
        parameters=parameters,
        definition_digest=def_identity.digest,
    )
    return fingerprint_execution_plan(spec)


# ---------------------------------------------------------------------------
# Run freshness & reuse identity
# ---------------------------------------------------------------------------


def _get_attr_or_key(obj: object, name: str) -> object:
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(name)
    return getattr(obj, name, None)


def _first_non_empty_str(*values: object) -> str | None:
    for value in values:
        if isinstance(value, str) and value:
            return value
    return None


def _sanitize_freshness(
    source_freshness: Mapping[str, Any] | None,
) -> MappingProxyType[str, str]:
    if not source_freshness:
        return MappingProxyType({})
    cleaned = {
        redact_secrets(str(k)): redact_secrets(str(v))
        for k, v in sorted(source_freshness.items(), key=lambda pair: str(pair[0]))
    }
    return MappingProxyType(cleaned)


@dataclass(frozen=True, slots=True, kw_only=True)
class RunFreshnessIdentity:
    """DAG run, task, map index, and dataset freshness identity.

    ``try_number`` is intentionally excluded so retries of the same execution
    instance remain comparable.
    """

    dag_id: str
    run_id: str
    task_id: str
    map_index: int = -1
    logical_date: str | None = None
    data_interval_start: str | None = None
    data_interval_end: str | None = None
    source_freshness: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({})
    )

    def __post_init__(self) -> None:
        if not _is_non_empty_str(self.dag_id):
            raise ValueError('dag_id must be a non-empty string')
        if not _is_non_empty_str(self.run_id):
            raise ValueError('run_id must be a non-empty string')
        if not _is_non_empty_str(self.task_id):
            raise ValueError('task_id must be a non-empty string')
        if not _is_strict_int(self.map_index):
            raise ValueError('map_index must be an integer')
        object.__setattr__(self, 'dag_id', redact_secrets(self.dag_id))
        object.__setattr__(self, 'run_id', redact_secrets(self.run_id))
        object.__setattr__(self, 'task_id', redact_secrets(self.task_id))
        object.__setattr__(self, 'logical_date', _redact_optional(self.logical_date))
        object.__setattr__(
            self, 'data_interval_start', _redact_optional(self.data_interval_start)
        )
        object.__setattr__(
            self, 'data_interval_end', _redact_optional(self.data_interval_end)
        )
        object.__setattr__(
            self, 'source_freshness', _sanitize_freshness(self.source_freshness)
        )

    @property
    def digest(self) -> str:
        """Return the domain-separated SHA-256 digest of this run identity."""
        return _sha256_hex(f'{_DOMAIN_RUN}\x00{canonical_json(self.to_dict())}')

    @property
    def short_digest(self) -> str:
        """Return the first 32 hex characters of the run digest."""
        return self.digest[:32]

    def same_run_instance(self, other: RunFreshnessIdentity) -> bool:
        """Return ``True`` when both identities refer to the same task instance."""
        return (
            self.dag_id == other.dag_id
            and self.run_id == other.run_id
            and self.task_id == other.task_id
            and self.map_index == other.map_index
        )

    def _freshness_tuple(
        self,
    ) -> tuple[tuple[tuple[str, str], ...], str | None, str | None, str | None]:
        return (
            tuple(sorted(self.source_freshness.items())),
            self.logical_date,
            self.data_interval_start,
            self.data_interval_end,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'dag_id': self.dag_id,
            'run_id': self.run_id,
            'task_id': self.task_id,
            'map_index': self.map_index,
            'logical_date': self.logical_date,
            'data_interval_start': self.data_interval_start,
            'data_interval_end': self.data_interval_end,
            'source_freshness': dict(self.source_freshness),
        }

    @classmethod
    def from_dict(cls, raw: object) -> RunFreshnessIdentity | None:
        """Deserialize a :class:`RunFreshnessIdentity` or return ``None``."""
        if not isinstance(raw, Mapping):
            return None
        dag_id = raw.get('dag_id')
        run_id = raw.get('run_id')
        task_id = raw.get('task_id')
        map_index = raw.get('map_index', -1)
        freshness = raw.get('source_freshness', {})
        if (
            not _is_non_empty_str(dag_id)
            or not _is_non_empty_str(run_id)
            or not _is_non_empty_str(task_id)
            or not _is_strict_int(map_index)
            or not isinstance(freshness, Mapping)
        ):
            return None
        dates = (
            raw.get('logical_date'),
            raw.get('data_interval_start'),
            raw.get('data_interval_end'),
        )
        if not all(item is None or isinstance(item, str) for item in dates):
            return None
        return cls(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
            logical_date=dates[0],
            data_interval_start=dates[1],
            data_interval_end=dates[2],
            source_freshness=freshness,
        )

    @classmethod
    def from_task_identity(
        cls,
        identity: TaskExecutionIdentity | Mapping[str, Any] | object,
        *,
        logical_date: datetime | date | str | None = None,
        data_interval_start: datetime | date | str | None = None,
        data_interval_end: datetime | date | str | None = None,
        source_freshness: Mapping[str, Any] | None = None,
    ) -> RunFreshnessIdentity:
        """Construct from a duck-typed ``TaskExecutionIdentity``."""
        dag_id = _get_attr_or_key(identity, 'dag_id')
        run_id = _get_attr_or_key(identity, 'run_id')
        task_id = _get_attr_or_key(identity, 'task_id')
        raw_map_index = _get_attr_or_key(identity, 'map_index')
        map_index = raw_map_index if _is_strict_int(raw_map_index) else -1
        if (
            not _is_non_empty_str(dag_id)
            or not _is_non_empty_str(run_id)
            or not _is_non_empty_str(task_id)
        ):
            raise ValueError('identity must provide non-empty dag_id, run_id, task_id')
        return cls(
            dag_id=str(dag_id),
            run_id=str(run_id),
            task_id=str(task_id),
            map_index=int(map_index) if _is_strict_int(map_index) else -1,
            logical_date=_format_optional_datetime(logical_date),
            data_interval_start=_format_optional_datetime(data_interval_start),
            data_interval_end=_format_optional_datetime(data_interval_end),
            source_freshness=source_freshness or {},
        )

    @classmethod
    def from_airflow_context(
        cls,
        context: Mapping[str, Any] | None,
        *,
        fallback_task_id: str = 'airsql',
        source_freshness: Mapping[str, Any] | None = None,
    ) -> RunFreshnessIdentity | None:
        """Extract a :class:`RunFreshnessIdentity` from an Airflow context mapping."""
        if context is None:
            return None
        ti = context.get('ti') or context.get('task_instance')
        dag = context.get('dag')
        dag_run = context.get('dag_run')
        dag_id = _first_non_empty_str(
            _get_attr_or_key(ti, 'dag_id'),
            _get_attr_or_key(dag, 'dag_id'),
            _get_attr_or_key(dag_run, 'dag_id'),
            context.get('dag_id'),
        )
        run_id = _first_non_empty_str(
            _get_attr_or_key(ti, 'run_id'),
            context.get('run_id'),
            _get_attr_or_key(dag_run, 'run_id'),
        )
        task_obj = _get_attr_or_key(ti, 'task')
        task_id = _first_non_empty_str(
            _get_attr_or_key(ti, 'task_id'),
            _get_attr_or_key(task_obj, 'task_id'),
            fallback_task_id,
        )
        if dag_id is None or run_id is None or task_id is None:
            return None
        raw_map_index = _get_attr_or_key(ti, 'map_index')
        map_index = int(raw_map_index) if _is_strict_int(raw_map_index) else -1
        logical_date = context.get('logical_date') or _get_attr_or_key(
            dag_run, 'logical_date'
        )
        interval_start = context.get('data_interval_start') or _get_attr_or_key(
            dag_run, 'data_interval_start'
        )
        interval_end = context.get('data_interval_end') or _get_attr_or_key(
            dag_run, 'data_interval_end'
        )
        return cls(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
            logical_date=_format_optional_datetime(logical_date),
            data_interval_start=_format_optional_datetime(interval_start),
            data_interval_end=_format_optional_datetime(interval_end),
            source_freshness=source_freshness or {},
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionReuseDecision:
    """Decision explaining whether a prior execution may be reused."""

    can_reuse: bool
    reason: str
    plan_comparison: PlanComparison | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'can_reuse': self.can_reuse,
            'reason': redact_secrets(self.reason),
            'plan_comparison': (
                None if self.plan_comparison is None else self.plan_comparison.to_dict()
            ),
        }


def _run_reuse_mismatch_reason(
    current: RunFreshnessIdentity | None,
    prior: RunFreshnessIdentity | None,
) -> str | None:
    if current is None or prior is None:
        return 'missing_run_identity'
    if current.dag_id != prior.dag_id or current.task_id != prior.task_id:
        return 'different_task_identity'
    if current.run_id != prior.run_id:
        return 'new_dag_run'
    if current.map_index != prior.map_index:
        return 'different_map_index'
    if current._freshness_tuple() != prior._freshness_tuple():
        return 'dataset_freshness_changed'
    return None


@dataclass(frozen=True, slots=True, kw_only=True)
class ExecutionIdentityEnvelope:
    """Combined 3-way identity separating definition, plan, and run freshness."""

    plan: ExecutionPlanFingerprint
    definition: DefinitionIdentity | None = None
    run: RunFreshnessIdentity | None = None

    def can_reuse_prior_execution(
        self,
        prior: ExecutionIdentityEnvelope,
    ) -> ExecutionReuseDecision:
        """Determine whether ``prior`` can be safely reused for this execution."""
        mismatch = _run_reuse_mismatch_reason(self.run, prior.run)
        if mismatch is not None:
            return ExecutionReuseDecision(can_reuse=False, reason=mismatch)
        comparison = compare_plan_fingerprints(prior.plan, self.plan)
        if not comparison.matched:
            return ExecutionReuseDecision(
                can_reuse=False,
                reason='plan_fingerprint_mismatch',
                plan_comparison=comparison,
            )
        return ExecutionReuseDecision(
            can_reuse=True,
            reason='matching_run_and_plan',
            plan_comparison=comparison,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'plan': self.plan.to_dict(),
            'definition': (
                None if self.definition is None else self.definition.to_dict()
            ),
            'run': None if self.run is None else self.run.to_dict(),
        }


# ---------------------------------------------------------------------------
# Structured mismatch diagnostics
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class ComponentDiff:
    """Digest mismatch detail for a single execution plan component."""

    component: PlanComponent
    expected_digest: str | None
    actual_digest: str | None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'component', PlanComponent(self.component))
        object.__setattr__(
            self, 'expected_digest', _redact_optional(self.expected_digest)
        )
        object.__setattr__(self, 'actual_digest', _redact_optional(self.actual_digest))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'component': self.component.value,
            'expected_digest': self.expected_digest,
            'actual_digest': self.actual_digest,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class PlanComparison:
    """Structured result of comparing two execution plan fingerprints."""

    matched: bool
    expected_digest: str
    actual_digest: str
    expected_version: int | None
    actual_version: int | None
    version_mismatch: bool
    changed_components: tuple[PlanComponent, ...]
    component_diffs: tuple[ComponentDiff, ...]
    reason: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, 'expected_digest', redact_secrets(self.expected_digest)
        )
        object.__setattr__(self, 'actual_digest', redact_secrets(self.actual_digest))
        object.__setattr__(self, 'reason', redact_secrets(self.reason))

    def explain(self) -> str:
        """Return a concise, secret-safe human-readable comparison summary."""
        if self.matched:
            return f'Plan fingerprints match ({self.actual_digest[:16]}).'
        if self.version_mismatch:
            return (
                'Plan fingerprint version mismatch: '
                f'expected v{self.expected_version}, got v{self.actual_version}.'
            )
        if self.changed_components:
            names = ', '.join(comp.value for comp in self.changed_components)
            return f'Plan fingerprint mismatch; changed components: {names}.'
        return (
            f'Plan fingerprint mismatch ({self.reason}): '
            f'expected {self.expected_digest[:16]}, got {self.actual_digest[:16]}.'
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'matched': self.matched,
            'expected_digest': self.expected_digest,
            'actual_digest': self.actual_digest,
            'expected_version': self.expected_version,
            'actual_version': self.actual_version,
            'version_mismatch': self.version_mismatch,
            'changed_components': [comp.value for comp in self.changed_components],
            'component_diffs': [diff.to_dict() for diff in self.component_diffs],
            'reason': self.reason,
        }


def _coerce_component_map(raw: object) -> dict[PlanComponent, str]:
    if not isinstance(raw, Mapping):
        return {}
    result: dict[PlanComponent, str] = {}
    for key, value in raw.items():
        if not isinstance(value, str):
            continue
        try:
            comp = key if isinstance(key, PlanComponent) else PlanComponent(key)
        except ValueError:
            continue
        result[comp] = redact_secrets(value)
    return result


def _coerce_comparable(
    value: ExecutionPlanFingerprint | Mapping[str, Any] | str,
) -> tuple[str, int | None, dict[PlanComponent, str]]:
    if isinstance(value, ExecutionPlanFingerprint):
        return (value.digest, value.fingerprint_version, dict(value.component_digests))
    if isinstance(value, Mapping):
        raw_digest = value.get('digest')
        digest = redact_secrets(raw_digest) if isinstance(raw_digest, str) else ''
        raw_version = value.get('fingerprint_version')
        version = int(raw_version) if _is_strict_int(raw_version) else None
        components = _coerce_component_map(value.get('component_digests'))
        return (digest, version, components)
    match = _VERSIONED_DIGEST_RE.match(value.strip())
    if match is not None:
        return (
            redact_secrets(match.group('digest')),
            int(match.group('version')),
            {},
        )
    return (redact_secrets(value.strip()), None, {})


def _diff_components(
    expected: Mapping[PlanComponent, str],
    actual: Mapping[PlanComponent, str],
    *,
    partial_expected: bool,
) -> tuple[ComponentDiff, ...]:
    if not expected:
        return ()
    keys = (
        sorted(expected, key=lambda comp: comp.value)
        if partial_expected
        else sorted(set(expected) | set(actual), key=lambda comp: comp.value)
    )
    diffs: list[ComponentDiff] = []
    for comp in keys:
        exp_dig = expected.get(comp)
        act_dig = actual.get(comp)
        if not _component_digests_match(exp_dig, act_dig):
            diffs.append(
                ComponentDiff(
                    component=comp,
                    expected_digest=exp_dig,
                    actual_digest=act_dig,
                )
            )
    return tuple(diffs)


def compare_plan_fingerprints(
    expected: ExecutionPlanFingerprint | Mapping[str, Any] | str,
    actual: ExecutionPlanFingerprint | Mapping[str, Any] | str,
    *,
    expected_version: int | None = None,
    expected_component_digests: Mapping[PlanComponent | str, str] | None = None,
) -> PlanComparison:
    """Compare two execution plan fingerprints and report changed components."""
    exp_digest, exp_ver, exp_components = _coerce_comparable(expected)
    act_digest, act_ver, act_components = _coerce_comparable(actual)
    if expected_version is not None:
        exp_ver = expected_version
    partial_expected = expected_component_digests is not None
    if expected_component_digests is not None:
        exp_components = _coerce_component_map(expected_component_digests)

    version_mismatch = (
        exp_ver is not None and act_ver is not None and exp_ver != act_ver
    )
    diffs = _diff_components(
        exp_components,
        act_components,
        partial_expected=partial_expected,
    )
    changed = tuple(diff.component for diff in diffs)
    if version_mismatch:
        return PlanComparison(
            matched=False,
            expected_digest=exp_digest,
            actual_digest=act_digest,
            expected_version=exp_ver,
            actual_version=act_ver,
            version_mismatch=True,
            changed_components=changed,
            component_diffs=diffs,
            reason=f'fingerprint_version_mismatch: expected v{exp_ver}, got v{act_ver}',
        )
    if not (_is_valid_plan_digest(exp_digest) and _is_valid_plan_digest(act_digest)):
        return PlanComparison(
            matched=False,
            expected_digest=exp_digest,
            actual_digest=act_digest,
            expected_version=exp_ver,
            actual_version=act_ver,
            version_mismatch=False,
            changed_components=changed,
            component_diffs=diffs,
            reason='empty_or_invalid_digest',
        )
    if diffs:
        names = ', '.join(comp.value for comp in changed)
        return PlanComparison(
            matched=False,
            expected_digest=exp_digest,
            actual_digest=act_digest,
            expected_version=exp_ver,
            actual_version=act_ver,
            version_mismatch=False,
            changed_components=changed,
            component_diffs=diffs,
            reason=f'plan_components_changed: {names}',
        )
    if not _exact_digest_match(exp_digest, act_digest):
        return PlanComparison(
            matched=False,
            expected_digest=exp_digest,
            actual_digest=act_digest,
            expected_version=exp_ver,
            actual_version=act_ver,
            version_mismatch=False,
            changed_components=changed,
            component_diffs=diffs,
            reason='plan_digest_mismatch',
        )
    return PlanComparison(
        matched=True,
        expected_digest=exp_digest,
        actual_digest=act_digest,
        expected_version=exp_ver,
        actual_version=act_ver,
        version_mismatch=False,
        changed_components=(),
        component_diffs=(),
        reason='plan_fingerprints_match',
    )


# ---------------------------------------------------------------------------
# Approval token primitives (#73 ready)
# ---------------------------------------------------------------------------


def _sanitize_approval_metadata(
    metadata: Mapping[str, Any] | None,
    *,
    sensitive_policy: SensitiveParameterPolicy = SensitiveParameterPolicy.REDACT,
) -> MappingProxyType[str, str | int | float | bool | None]:
    if not metadata:
        return MappingProxyType({})
    cleaned: dict[str, str | int | float | bool | None] = {}
    for raw_key, value in sorted(metadata.items(), key=lambda pair: str(pair[0])):
        key = redact_secrets(str(raw_key))
        if _is_sensitive_key(key):
            if sensitive_policy is SensitiveParameterPolicy.EXCLUDE:
                continue
            cleaned[key] = '[REDACTED]'
        elif value is None or isinstance(value, (bool, int)):
            cleaned[key] = value
        elif isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError(f'Approval metadata {key!r} must be finite')
            cleaned[key] = 0.0 if value == 0.0 else value
        elif isinstance(value, str):
            cleaned[key] = redact_secrets(value)
        else:
            raise ValueError(
                f'Approval metadata {key!r} must be a JSON primitive, '
                f'got {type(value).__name__}'
            )
    return MappingProxyType(cleaned)


def _approval_payload_without_id(token: ApprovalToken) -> dict[str, Any]:
    return {
        'plan_digest': token.plan_digest,
        'fingerprint_version': token.fingerprint_version,
        'component_digests': {
            comp.value: token.component_digests[comp] for comp in _ALL_PLAN_COMPONENTS
        },
        'definition_digest': token.definition_digest,
        'run_identity': (
            None if token.run_identity is None else token.run_identity.to_dict()
        ),
        'issued_at_iso': token.issued_at_iso,
        'expires_at_iso': token.expires_at_iso,
        'approved_by': token.approved_by,
        'reason': token.reason,
        'metadata': dict(token.metadata),
    }


def _compute_approval_token_id(
    payload: Mapping[str, Any],
    *,
    secret_key: bytes | None = None,
) -> str:
    if secret_key is not None and len(secret_key) == 0:
        raise ValueError('secret_key must be non-empty bytes')
    message = f'{_DOMAIN_APPROVAL}\x00{canonical_json(payload)}'.encode()
    if secret_key is not None:
        return hmac.new(secret_key, message, hashlib.sha256).hexdigest()
    return hashlib.sha256(message).hexdigest()


@dataclass(frozen=True, slots=True, kw_only=True)
class ApprovalToken:
    """Immutable approval token bound to a specific execution plan fingerprint.

    When created and verified without ``secret_key``, ``token_id`` is an
    unkeyed integrity checksum only and does not cryptographically authenticate
    the approver. Pass ``secret_key`` (for example, in ``#73`` HITL approval
    flows) to enforce HMAC-SHA256 authenticity.
    """

    token_id: str
    plan_digest: str
    fingerprint_version: int
    component_digests: Mapping[PlanComponent, str]
    definition_digest: str | None = None
    run_identity: RunFreshnessIdentity | None = None
    issued_at_iso: str
    expires_at_iso: str | None = None
    approved_by: str | None = None
    reason: str | None = None
    metadata: Mapping[str, str | int | float | bool | None] = field(
        default_factory=lambda: MappingProxyType({})
    )

    def __post_init__(self) -> None:
        if not _is_sha256_hex(self.plan_digest):
            raise ValueError('plan_digest must be a 64-character lowercase hex string')
        object.__setattr__(
            self,
            'component_digests',
            _coerce_component_digests(self.component_digests),
        )
        if self.fingerprint_version == PLAN_FINGERPRINT_VERSION:
            expected_plan_digest = _compute_plan_digest(self.component_digests)
            if self.plan_digest != expected_plan_digest:
                raise ValueError(
                    'plan_digest does not match canonical digest of component_digests'
                )
        object.__setattr__(self, 'approved_by', _redact_optional(self.approved_by))
        object.__setattr__(self, 'reason', _redact_optional(self.reason))
        object.__setattr__(
            self, 'definition_digest', _redact_optional(self.definition_digest)
        )
        object.__setattr__(self, 'metadata', _sanitize_approval_metadata(self.metadata))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, deterministic dictionary representation."""
        return {
            'token_id': self.token_id,
            **_approval_payload_without_id(self),
        }

    @classmethod
    def from_dict(cls, raw: object) -> ApprovalToken | None:
        """Deserialize an :class:`ApprovalToken` or return ``None`` if invalid."""
        if not isinstance(raw, Mapping):
            return None
        token_id = raw.get('token_id')
        plan_digest = raw.get('plan_digest')
        version = raw.get('fingerprint_version')
        raw_components = raw.get('component_digests')
        issued_at_iso = raw.get('issued_at_iso')
        expires_at_iso = raw.get('expires_at_iso')
        approved_by = raw.get('approved_by')
        reason = raw.get('reason')
        definition_digest = raw.get('definition_digest')
        raw_metadata = raw.get('metadata', {})
        raw_run = raw.get('run_identity')
        if (
            not _is_non_empty_str(token_id)
            or not _is_non_empty_str(plan_digest)
            or not _is_strict_int(version)
            or not isinstance(raw_components, Mapping)
            or not _is_non_empty_str(issued_at_iso)
            or not isinstance(raw_metadata, Mapping)
            or not all(
                item is None or isinstance(item, str)
                for item in (expires_at_iso, approved_by, reason, definition_digest)
            )
        ):
            return None
        run_identity: RunFreshnessIdentity | None = None
        if raw_run is not None:
            run_identity = RunFreshnessIdentity.from_dict(raw_run)
            if run_identity is None:
                return None
        try:
            components = _coerce_component_digests(raw_components)
            metadata = _sanitize_approval_metadata(raw_metadata)
            return cls(
                token_id=token_id,
                plan_digest=plan_digest,
                fingerprint_version=version,
                component_digests=components,
                definition_digest=definition_digest,
                run_identity=run_identity,
                issued_at_iso=issued_at_iso,
                expires_at_iso=expires_at_iso,
                approved_by=approved_by,
                reason=reason,
                metadata=metadata,
            )
        except ValueError:
            return None


@dataclass(frozen=True, slots=True, kw_only=True)
class ApprovalVerification:
    """Result of validating an :class:`ApprovalToken` against a live plan."""

    status: ApprovalStatus
    valid: bool
    token_id: str
    comparison: PlanComparison | None = None
    reason: str

    def __post_init__(self) -> None:
        object.__setattr__(self, 'status', ApprovalStatus(self.status))
        object.__setattr__(self, 'reason', redact_secrets(self.reason))

    @property
    def changed_components(self) -> tuple[PlanComponent, ...]:
        """Return changed components when a plan comparison is attached."""
        if self.comparison is None:
            return ()
        return self.comparison.changed_components

    def require_valid(self) -> ApprovalVerification:
        """Return ``self`` when valid or raise :class:`StaleApprovalError`."""
        if not self.valid:
            raise StaleApprovalError(self)
        return self

    def explain(self) -> str:
        """Return a concise, secret-safe explanation of the verification result."""
        if self.valid:
            return f'Approval token {self.token_id[:16]} is valid.'
        base = f'Approval invalid ({self.status.value}): {self.reason}'
        if self.comparison is not None:
            return f'{base} {self.comparison.explain()}'
        return base

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'status': self.status.value,
            'valid': self.valid,
            'token_id': self.token_id,
            'changed_components': [comp.value for comp in self.changed_components],
            'comparison': (
                None if self.comparison is None else self.comparison.to_dict()
            ),
            'reason': self.reason,
        }


class StaleApprovalError(ValueError):
    """Raised when an approval token does not authorize the current plan."""

    def __init__(self, verification: ApprovalVerification) -> None:
        self.verification = verification
        self.status = verification.status
        self.comparison = verification.comparison
        self.changed_components = verification.changed_components
        super().__init__(redact_secrets(verification.explain()))


def create_approval_token(
    plan: ExecutionPlanFingerprint,
    *,
    approved_by: str | None = None,
    reason: str | None = None,
    run_identity: RunFreshnessIdentity | None = None,
    issued_at: datetime | None = None,
    expires_at: datetime | None = None,
    metadata: Mapping[str, Any] | None = None,
    secret_key: bytes | None = None,
) -> ApprovalToken:
    """Create a secret-safe :class:`ApprovalToken` for ``plan``.

    Output is deterministic for a given ``issued_at`` (defaults to
    ``datetime.now(UTC)`` when omitted). ``definition_digest`` is derived from
    ``plan.definition_digest``. Without ``secret_key``, ``token_id`` is an
    unkeyed integrity checksum only and does not cryptographically authenticate
    the approver; pass ``secret_key`` (for example, in ``#73`` HITL flows) to
    authenticate the token with HMAC-SHA256.
    """
    if secret_key is not None and len(secret_key) == 0:
        raise ValueError('secret_key must be non-empty bytes')
    issued_dt = (
        _to_utc_datetime(issued_at) if issued_at is not None else datetime.now(UTC)
    )
    expires_iso: str | None = None
    if expires_at is not None:
        expires_dt = _to_utc_datetime(expires_at)
        if expires_dt < issued_dt:
            raise ValueError('expires_at must not be earlier than issued_at')
        expires_iso = expires_dt.isoformat()
    safe_metadata = _sanitize_approval_metadata(metadata)
    derived_definition_digest = _redact_optional(plan.definition_digest)
    payload: dict[str, Any] = {
        'plan_digest': plan.digest,
        'fingerprint_version': plan.fingerprint_version,
        'component_digests': {
            comp.value: plan.component_digests[comp] for comp in _ALL_PLAN_COMPONENTS
        },
        'definition_digest': derived_definition_digest,
        'run_identity': None if run_identity is None else run_identity.to_dict(),
        'issued_at_iso': issued_dt.isoformat(),
        'expires_at_iso': expires_iso,
        'approved_by': _redact_optional(approved_by),
        'reason': _redact_optional(reason),
        'metadata': dict(safe_metadata),
    }
    token_id = _compute_approval_token_id(payload, secret_key=secret_key)
    return ApprovalToken(
        token_id=token_id,
        plan_digest=plan.digest,
        fingerprint_version=plan.fingerprint_version,
        component_digests=plan.component_digests,
        definition_digest=derived_definition_digest,
        run_identity=run_identity,
        issued_at_iso=payload['issued_at_iso'],
        expires_at_iso=expires_iso,
        approved_by=payload['approved_by'],
        reason=payload['reason'],
        metadata=safe_metadata,
    )


def _check_run_binding(
    token: ApprovalToken,
    current_run: RunFreshnessIdentity | None,
    *,
    require_run_binding: bool = False,
) -> ApprovalVerification | None:
    if token.run_identity is None:
        if require_run_binding:
            return ApprovalVerification(
                status=ApprovalStatus.RUN_MISMATCH,
                valid=False,
                token_id=token.token_id,
                reason='missing_token_run_identity',
            )
        return None
    if current_run is None:
        return ApprovalVerification(
            status=ApprovalStatus.RUN_MISMATCH,
            valid=False,
            token_id=token.token_id,
            reason='missing_current_run_identity',
        )
    bound = token.run_identity
    if (bound.dag_id, bound.run_id, bound.task_id) != (
        current_run.dag_id,
        current_run.run_id,
        current_run.task_id,
    ):
        status, reason = ApprovalStatus.RUN_MISMATCH, 'run_identity_mismatch'
    elif bound.map_index != current_run.map_index:
        status, reason = ApprovalStatus.MAP_INDEX_MISMATCH, 'map_index_mismatch'
    elif bound._freshness_tuple() != current_run._freshness_tuple():
        status, reason = ApprovalStatus.FRESHNESS_MISMATCH, 'freshness_mismatch'
    else:
        return None
    return ApprovalVerification(
        status=status,
        valid=False,
        token_id=token.token_id,
        reason=reason,
    )


def _parse_and_check_token(
    token: ApprovalToken | Mapping[str, Any],
    *,
    secret_key: bytes | None = None,
) -> ApprovalToken | ApprovalVerification:
    if isinstance(token, ApprovalToken):
        parsed: ApprovalToken | None = token
    elif isinstance(token, Mapping):
        parsed = ApprovalToken.from_dict(token)
    else:
        parsed = None
    if parsed is None:
        return ApprovalVerification(
            status=ApprovalStatus.INVALID_TOKEN,
            valid=False,
            token_id='',
            reason='invalid_approval_token_shape',
        )
    expected_id = _compute_approval_token_id(
        _approval_payload_without_id(parsed),
        secret_key=secret_key,
    )
    if not hmac.compare_digest(parsed.token_id, expected_id):
        return ApprovalVerification(
            status=ApprovalStatus.INVALID_TOKEN,
            valid=False,
            token_id=redact_secrets(parsed.token_id),
            reason='approval_token_integrity_mismatch',
        )
    return parsed


def _check_token_expiry(
    token_id: str,
    expires_at_iso: str,
    issued_dt: datetime,
    now_dt: datetime,
) -> ApprovalVerification | None:
    expires_dt = _parse_iso_utc(expires_at_iso)
    if expires_dt is None:
        return ApprovalVerification(
            status=ApprovalStatus.INVALID_TOKEN,
            valid=False,
            token_id=token_id,
            reason='invalid_expires_at_timestamp',
        )
    if expires_dt < issued_dt:
        return ApprovalVerification(
            status=ApprovalStatus.INVALID_TOKEN,
            valid=False,
            token_id=token_id,
            reason='expires_before_issued_at',
        )
    if now_dt >= expires_dt:
        return ApprovalVerification(
            status=ApprovalStatus.EXPIRED,
            valid=False,
            token_id=token_id,
            reason='approval_token_expired',
        )
    return None


def _check_token_timestamps(
    token: ApprovalToken,
    now: datetime | None,
    *,
    require_expiry: bool = False,
) -> ApprovalVerification | None:
    issued_dt = _parse_iso_utc(token.issued_at_iso)
    if issued_dt is None:
        return ApprovalVerification(
            status=ApprovalStatus.INVALID_TOKEN,
            valid=False,
            token_id=token.token_id,
            reason='invalid_issued_at_timestamp',
        )
    now_dt = _to_utc_datetime(now) if now is not None else datetime.now(UTC)
    if issued_dt > now_dt:
        return ApprovalVerification(
            status=ApprovalStatus.INVALID_TOKEN,
            valid=False,
            token_id=token.token_id,
            reason='approval_token_issued_in_future',
        )
    if token.expires_at_iso is None:
        if require_expiry:
            return ApprovalVerification(
                status=ApprovalStatus.INVALID_TOKEN,
                valid=False,
                token_id=token.token_id,
                reason='missing_approval_expiry',
            )
        return None
    return _check_token_expiry(token.token_id, token.expires_at_iso, issued_dt, now_dt)


def verify_approval_token(
    token: ApprovalToken | Mapping[str, Any],
    current_plan: ExecutionPlanFingerprint,
    *,
    current_run: RunFreshnessIdentity | None = None,
    now: datetime | None = None,
    secret_key: bytes | None = None,
    require_run_binding: bool = False,
    require_expiry: bool = False,
) -> ApprovalVerification:
    """Verify integrity, expiry, run binding, version, and plan match.

    Without ``secret_key``, ``token_id`` is verified as an unkeyed integrity
    checksum only and does not cryptographically authenticate the approver.
    Pass ``secret_key`` (for example, in ``#73`` HITL flows) to enforce
    HMAC-SHA256 authenticity.
    """
    if secret_key is not None and len(secret_key) == 0:
        raise ValueError('secret_key must be non-empty bytes')
    parsed = _parse_and_check_token(token, secret_key=secret_key)
    if isinstance(parsed, ApprovalVerification):
        return parsed
    failure = _check_token_timestamps(
        parsed, now, require_expiry=require_expiry
    ) or _check_run_binding(
        parsed, current_run, require_run_binding=require_run_binding
    )
    if failure is not None:
        return failure
    comparison = compare_plan_fingerprints(
        {
            'digest': parsed.plan_digest,
            'fingerprint_version': parsed.fingerprint_version,
            'component_digests': {
                comp.value: parsed.component_digests[comp]
                for comp in _ALL_PLAN_COMPONENTS
            },
        },
        current_plan,
    )
    if comparison.version_mismatch:
        return ApprovalVerification(
            status=ApprovalStatus.VERSION_MISMATCH,
            valid=False,
            token_id=parsed.token_id,
            comparison=comparison,
            reason=comparison.reason,
        )
    if not comparison.matched:
        return ApprovalVerification(
            status=ApprovalStatus.STALE_PLAN,
            valid=False,
            token_id=parsed.token_id,
            comparison=comparison,
            reason=comparison.reason,
        )
    return ApprovalVerification(
        status=ApprovalStatus.VALID,
        valid=True,
        token_id=parsed.token_id,
        comparison=comparison,
        reason='approval_valid',
    )


__all__ = [
    'PLAN_FINGERPRINT_ALGORITHM',
    'PLAN_FINGERPRINT_SCHEMA',
    'PLAN_FINGERPRINT_VERSION',
    'ApprovalStatus',
    'ApprovalToken',
    'ApprovalVerification',
    'ComponentDiff',
    'DefinitionIdentity',
    'ExecutionIdentityEnvelope',
    'ExecutionPlanFingerprint',
    'ExecutionPlanSpec',
    'ExecutionReuseDecision',
    'PlanComparison',
    'PlanComponent',
    'RunFreshnessIdentity',
    'SensitiveParameterPolicy',
    'StaleApprovalError',
    'canonical_json',
    'canonicalize_plan_value',
    'compare_plan_fingerprints',
    'compute_definition_identity',
    'create_approval_token',
    'fingerprint_execution_plan',
    'fingerprint_from_definition',
    'normalize_semantic_sql',
    'verify_approval_token',
]
