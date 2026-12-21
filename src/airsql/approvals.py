"""Optional Airflow 3 HITL approvals for AirSQL staged materializations.

All provider SDKs and ``airflow.providers.standard.operators.hitl`` are imported
lazily so importing ``airsql.approvals`` stays lightweight and never pulls
optional dependencies into core paths.
"""

from __future__ import annotations

import inspect
import logging
import math
import os
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from airflow.sdk import BaseOperator, TriggerRule

from airsql import modes
from airsql._assets import (
    init_auto_outlets,
    publish_write_metrics,
    redact_secret_text,
    suppress_auto_outlets,
)
from airsql._extras import MissingExtraError
from airsql._lineage import build_openlineage_facets
from airsql.planner.capabilities import redact_secrets
from airsql.planner.fingerprint import (
    ApprovalStatus,
    ApprovalToken,
    ApprovalVerification,
    ExecutionPlanFingerprint,
    ExecutionPlanSpec,
    RunFreshnessIdentity,
    SensitiveParameterPolicy,
    StaleApprovalError,
    canonicalize_plan_value,
    compare_plan_fingerprints,
    create_approval_token,
    fingerprint_execution_plan,
)
from airsql.schema import (
    CanonicalType,
    ChangeKind,
    ColumnSpec,
    SchemaContract,
    SchemaDiff,
    SchemaSpec,
    evaluate_schema_contract,
    parse_bigquery_type,
    parse_postgres_type,
)
from airsql.staging import (
    ApprovalTokenInput,
    AttemptStagingIdentity,
    StagedCheck,
    StagedDialect,
    StagedPublishResult,
    StagedStrategy,
    StagedValidationConfig,
    StagedValidationError,
    _CheckRunContext,
    _finalize_post_publish,
    _invoke_approval_token_callable,
    _materialize_candidate,
    _promote_candidate,
    _resolve_default_project,
    _resolve_dialect,
    _resolve_strategy,
    _run_check_phase,
    _validate_strategy_for_mode,
    build_candidate_table,
    is_staging_candidate_table,
    verify_staged_approval,
)
from airsql.table import Table

if TYPE_CHECKING:
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.definitions.taskgroup import TaskGroup

_logger = logging.getLogger(__name__)

_BYTES_PER_TB: Final[int] = 1024**4
_DEFAULT_COST_PER_TB_USD: Final[float] = 6.25
_DEFAULT_TTL_SECONDS: Final[int] = 3600
_DEFAULT_SQL_PREVIEW_CHARS: Final[int] = 1500
_DEFAULT_SUBJECT: Final[str] = 'Approve high-risk AirSQL materialization'
_MIN_HITL_AIRFLOW_VERSION: Final[str] = '3.1'
_MIN_HITL_AIRSQL_VERSION: Final[str] = '3.3.1'
_MAX_SUBJECT_CHARS: Final[int] = 200
_APPROVE_OPTION: Final[str] = 'Approve'
_REJECT_OPTION: Final[str] = 'Reject'

_SENSITIVE_KEY_MARKERS: Final[tuple[str, ...]] = (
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

DESTRUCTIVE_SCHEMA_CHANGE_KINDS: Final[frozenset[ChangeKind]] = frozenset({
    ChangeKind.MISSING_REQUIRED_COLUMN,
    ChangeKind.MISSING_NULLABLE_COLUMN,
    ChangeKind.TYPE_INCOMPATIBLE,
    ChangeKind.NULLABILITY_NARROWED,
    ChangeKind.PRECISION_NARROWED,
})

_POLICY_ALLOWED_KEYS: Final[frozenset[str]] = frozenset({
    'require_on_destructive_schema',
    'max_row_drop_ratio',
    'max_row_drop_count',
    'min_candidate_rows',
    'require_on_empty_candidate',
    'max_bytes_billed',
    'max_estimated_cost_usd',
    'cost_per_tb_usd',
    'always_require',
    'approval_ttl_seconds',
    'response_timeout_seconds',
    'fail_on_reject',
    'timeout_action',
    'require_hmac',
    'require_run_binding',
    'require_expiry',
})

type ExtraEvaluator = Callable[
    ['MaterializationRiskSignals'],
    'ApprovalTrigger | Sequence[ApprovalTrigger] | None',
]

_HITL_SUBCLASS_CACHE: dict[type[Any], type[Any]] = {}


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class HITLUnavailableError(MissingExtraError):
    """Raised when Airflow HITL operators from the standard provider are missing."""

    def __init__(self, *, detail: str | None = None) -> None:
        super().__init__(
            package='apache-airflow-providers-standard',
            extra='standard',
            feature='Airflow HITL approvals',
        )
        msg = (
            'Airflow HITL approvals require apache-airflow-providers-standard '
            f'(install with `apache-airflow[standard]>={_MIN_HITL_AIRSQL_VERSION}` '
            f'on Apache Airflow >= {_MIN_HITL_AIRFLOW_VERSION} / '
            f'AirSQL >= {_MIN_HITL_AIRSQL_VERSION}).'
        )
        if detail:
            msg = f'{msg} Detail: {redact_secret_text(redact_secrets(detail))}'
        self.args = (msg,)


class ApprovalError(StagedValidationError):
    """Base error for HITL approval policy and workflow failures."""


class ApprovalRequiredError(ApprovalError):
    """Raised when promotion requires an approval token that is missing."""


class ApprovalRejectedError(ApprovalError):
    """Raised when a human approver rejected the staged materialization."""


class ApprovalTimeoutError(ApprovalError, TimeoutError):
    """Raised when an approval request timed out before a human responded."""


class ApprovalConfigurationError(ValueError):
    """Raised when approval policy, operator, or secret config is invalid."""


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class ApprovalTriggerKind(StrEnum):
    """Categories of risk rules that require human approval."""

    DESTRUCTIVE_SCHEMA = 'destructive_schema'
    ROW_COUNT_DROP = 'row_count_drop'
    EMPTY_CANDIDATE = 'empty_candidate'
    COST_THRESHOLD = 'cost_threshold'
    ALWAYS_REQUIRE = 'always_require'
    CUSTOM_RULE = 'custom_rule'


class ApprovalDecision(StrEnum):
    """Human approval outcome recorded for a staged materialization."""

    NOT_REQUIRED = 'not_required'
    APPROVED = 'approved'
    REJECTED = 'rejected'
    TIMED_OUT = 'timed_out'


# ---------------------------------------------------------------------------
# Redaction & validation helpers
# ---------------------------------------------------------------------------


def _normalize_key_marker(key: str) -> str:
    return ''.join(ch for ch in key.lower() if ch.isalnum())


def _is_sensitive_key(key: str | None) -> bool:
    if not key:
        return False
    norm = _normalize_key_marker(key)
    return any(marker in norm for marker in _SENSITIVE_KEY_MARKERS)


def _scrub_text(value: str) -> str:
    return redact_secret_text(redact_secrets(value))


def _sanitize_container(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, Mapping):
        return {
            _scrub_text(str(k)): _sanitize_value(v, key_hint=str(k))
            for k, v in sorted(value.items(), key=lambda pair: str(pair[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, (set, frozenset)):
        items = [_sanitize_value(item) for item in value]
        return sorted(items, key=str)
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    return _scrub_text(str(value))


def _sanitize_value(
    value: Any,  # noqa: ANN401
    *,
    key_hint: str | None = None,
) -> Any:  # noqa: ANN401
    if _is_sensitive_key(key_hint):
        return '[REDACTED]'
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, str):
        return _scrub_text(value)
    return _sanitize_container(value)


def _require_bool(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise ApprovalConfigurationError(f'{name} must be a bool, got {value!r}')
    return value


def _require_strict_int(
    value: object,
    name: str,
    *,
    allow_none: bool = False,
    positive: bool = False,
    min_value: int | None = 0,
) -> int | None:
    if value is None and allow_none:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApprovalConfigurationError(f'{name} must be an int, got {value!r}')
    if positive and value <= 0:
        raise ApprovalConfigurationError(
            f'{name} must be a positive integer, got {value!r}'
        )
    if not positive and min_value is not None and value < min_value:
        raise ApprovalConfigurationError(
            f'{name} must be >= {min_value}, got {value!r}'
        )
    return value


def _require_finite_float(
    value: object,
    name: str,
    *,
    allow_none: bool = False,
    positive: bool = False,
    min_value: float | None = 0.0,
    max_value: float | None = None,
) -> float | None:
    if value is None and allow_none:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ApprovalConfigurationError(f'{name} must be a number, got {value!r}')
    num = float(value)
    if not math.isfinite(num):
        raise ApprovalConfigurationError(
            f'{name} must be a finite number, got {value!r}'
        )
    if positive and num <= 0.0:
        raise ApprovalConfigurationError(
            f'{name} must be a positive number, got {value!r}'
        )
    if not positive and min_value is not None and num < min_value:
        raise ApprovalConfigurationError(
            f'{name} must be >= {min_value}, got {value!r}'
        )
    if max_value is not None and num > max_value:
        raise ApprovalConfigurationError(
            f'{name} must be <= {max_value}, got {value!r}'
        )
    return num


def _to_utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _format_utc_iso(value: datetime | None = None) -> str:
    dt = _to_utc_datetime(value) if value is not None else datetime.now(UTC)
    return dt.isoformat()


def _truncate_sql(sql: str, *, max_chars: int = _DEFAULT_SQL_PREVIEW_CHARS) -> str:
    scrubbed = _scrub_text(sql)
    if len(scrubbed) <= max_chars:
        return scrubbed
    suffix = '\n... [truncated]'
    keep = max(0, max_chars - len(suffix))
    return f'{scrubbed[:keep]}{suffix}'


# ---------------------------------------------------------------------------
# Policy, signals, triggers & risk assessment
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ApprovalPolicy:
    """Risk thresholds controlling when a staged materialization requires approval."""

    require_on_destructive_schema: bool = False
    max_row_drop_ratio: float | None = None
    max_row_drop_count: int | None = None
    min_candidate_rows: int | None = None
    require_on_empty_candidate: bool = False
    max_bytes_billed: int | None = None
    max_estimated_cost_usd: float | None = None
    cost_per_tb_usd: float = _DEFAULT_COST_PER_TB_USD
    always_require: bool = False
    approval_ttl_seconds: int = _DEFAULT_TTL_SECONDS
    response_timeout_seconds: int | None = _DEFAULT_TTL_SECONDS
    fail_on_reject: bool = False
    timeout_action: Literal['fail', 'reject'] = 'fail'
    require_hmac: bool = False
    require_run_binding: bool = True
    require_expiry: bool = True

    def __post_init__(self) -> None:
        _require_bool(
            self.require_on_destructive_schema, 'require_on_destructive_schema'
        )
        _require_bool(self.require_on_empty_candidate, 'require_on_empty_candidate')
        _require_bool(self.always_require, 'always_require')
        _require_bool(self.fail_on_reject, 'fail_on_reject')
        _require_bool(self.require_hmac, 'require_hmac')
        _require_bool(self.require_run_binding, 'require_run_binding')
        _require_bool(self.require_expiry, 'require_expiry')

        ratio = _require_finite_float(
            self.max_row_drop_ratio,
            'max_row_drop_ratio',
            allow_none=True,
            max_value=1.0,
        )
        object.__setattr__(self, 'max_row_drop_ratio', ratio)
        _require_strict_int(
            self.max_row_drop_count, 'max_row_drop_count', allow_none=True
        )
        _require_strict_int(
            self.min_candidate_rows, 'min_candidate_rows', allow_none=True
        )
        _require_strict_int(self.max_bytes_billed, 'max_bytes_billed', allow_none=True)
        cost = _require_finite_float(
            self.max_estimated_cost_usd,
            'max_estimated_cost_usd',
            allow_none=True,
        )
        object.__setattr__(self, 'max_estimated_cost_usd', cost)
        per_tb = _require_finite_float(
            self.cost_per_tb_usd, 'cost_per_tb_usd', positive=True
        )
        object.__setattr__(self, 'cost_per_tb_usd', per_tb)
        _require_strict_int(
            self.approval_ttl_seconds, 'approval_ttl_seconds', positive=True
        )
        _require_strict_int(
            self.response_timeout_seconds,
            'response_timeout_seconds',
            allow_none=True,
            positive=True,
        )
        if self.timeout_action not in {'fail', 'reject'}:
            raise ApprovalConfigurationError(
                f"timeout_action must be 'fail' or 'reject', got {self.timeout_action!r}"
            )

    @property
    def is_active(self) -> bool:
        """Return True when at least one approval trigger is enabled."""
        return any((
            self.always_require,
            self.require_on_destructive_schema,
            self.require_on_empty_candidate,
            self.max_row_drop_ratio is not None,
            self.max_row_drop_count is not None,
            self.min_candidate_rows is not None,
            self.max_bytes_billed is not None,
            self.max_estimated_cost_usd is not None,
        ))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'require_on_destructive_schema': self.require_on_destructive_schema,
            'max_row_drop_ratio': self.max_row_drop_ratio,
            'max_row_drop_count': self.max_row_drop_count,
            'min_candidate_rows': self.min_candidate_rows,
            'require_on_empty_candidate': self.require_on_empty_candidate,
            'max_bytes_billed': self.max_bytes_billed,
            'max_estimated_cost_usd': self.max_estimated_cost_usd,
            'cost_per_tb_usd': self.cost_per_tb_usd,
            'always_require': self.always_require,
            'approval_ttl_seconds': self.approval_ttl_seconds,
            'response_timeout_seconds': self.response_timeout_seconds,
            'fail_on_reject': self.fail_on_reject,
            'timeout_action': self.timeout_action,
            'require_hmac': self.require_hmac,
            'require_run_binding': self.require_run_binding,
            'require_expiry': self.require_expiry,
        }

    @classmethod
    def from_dict(cls, raw: object) -> ApprovalPolicy:
        """Deserialize and strictly validate an :class:`ApprovalPolicy`."""
        if not isinstance(raw, Mapping):
            raise ApprovalConfigurationError('ApprovalPolicy payload must be a mapping')
        unknown = sorted(set(str(k) for k in raw) - _POLICY_ALLOWED_KEYS)
        if unknown:
            raise ApprovalConfigurationError(
                f'Unknown ApprovalPolicy field(s): {", ".join(unknown)}'
            )
        kwargs: dict[str, Any] = {str(k): v for k, v in raw.items()}
        return cls(**kwargs)


@dataclass(frozen=True, slots=True)
class MaterializationRiskSignals:
    """Observed metrics and schema state used to evaluate an approval policy."""

    target_table: str | None = None
    candidate_table: str | None = None
    dialect: str | None = None
    target_rows: int | None = None
    candidate_rows: int | None = None
    bytes_billed: int | None = None
    estimated_cost_usd: float | None = None
    target_schema: SchemaSpec | Mapping[str, str] | None = None
    candidate_schema: SchemaSpec | Mapping[str, str] | None = None
    schema_diff: SchemaDiff | None = None
    destructive_changes: tuple[str, ...] = ()
    drops_target: bool = False
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'destructive_changes',
            tuple(_scrub_text(str(item)) for item in self.destructive_changes),
        )
        object.__setattr__(self, 'metadata', dict(self.metadata))


@dataclass(frozen=True, slots=True)
class ApprovalTrigger:
    """Single policy rule firing that requires human approval."""

    kind: ApprovalTriggerKind
    code: str
    message: str
    details: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'kind', ApprovalTriggerKind(self.kind))
        object.__setattr__(self, 'code', _scrub_text(self.code))
        object.__setattr__(self, 'message', _scrub_text(self.message))
        object.__setattr__(self, 'details', _sanitize_value(dict(self.details)))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'kind': self.kind.value,
            'code': _scrub_text(self.code),
            'message': _scrub_text(self.message),
            'details': _sanitize_value(self.details),
        }

    @classmethod
    def from_dict(cls, raw: object) -> ApprovalTrigger:
        """Deserialize an :class:`ApprovalTrigger` strictly."""
        if not isinstance(raw, Mapping):
            raise ApprovalConfigurationError(
                'ApprovalTrigger payload must be a mapping'
            )
        try:
            kind = ApprovalTriggerKind(str(raw['kind']))
            code = raw['code']
            message = raw['message']
            details = raw.get('details', {})
        except (KeyError, ValueError) as exc:
            raise ApprovalConfigurationError(f'Invalid ApprovalTrigger: {exc}') from exc
        if not isinstance(code, str) or not isinstance(message, str):
            raise ApprovalConfigurationError(
                'ApprovalTrigger code and message must be strings'
            )
        if not isinstance(details, Mapping):
            raise ApprovalConfigurationError(
                'ApprovalTrigger details must be a mapping'
            )
        return cls(kind=kind, code=code, message=message, details=dict(details))


@dataclass(frozen=True, slots=True)
class RiskAssessment:
    """Aggregated outcome of evaluating an :class:`ApprovalPolicy`."""

    requires_approval: bool
    triggers: tuple[ApprovalTrigger, ...] = ()
    row_drop_ratio: float | None = None
    row_drop_count: int | None = None
    estimated_cost_usd: float | None = None
    summary: str = ''

    def __post_init__(self) -> None:
        object.__setattr__(self, 'triggers', tuple(self.triggers))
        object.__setattr__(self, 'summary', _scrub_text(self.summary))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'requires_approval': self.requires_approval,
            'triggers': [trigger.to_dict() for trigger in self.triggers],
            'row_drop_ratio': self.row_drop_ratio,
            'row_drop_count': self.row_drop_count,
            'estimated_cost_usd': self.estimated_cost_usd,
            'summary': _scrub_text(self.summary),
        }

    @classmethod
    def from_dict(cls, raw: object) -> RiskAssessment:
        """Deserialize a :class:`RiskAssessment` strictly."""
        if not isinstance(raw, Mapping):
            raise ApprovalConfigurationError('RiskAssessment payload must be a mapping')
        requires = _require_bool(raw.get('requires_approval'), 'requires_approval')
        raw_triggers = raw.get('triggers', ())
        if not isinstance(raw_triggers, Sequence) or isinstance(
            raw_triggers, (str, bytes)
        ):
            raise ApprovalConfigurationError(
                'RiskAssessment triggers must be a sequence'
            )
        triggers = tuple(ApprovalTrigger.from_dict(item) for item in raw_triggers)
        summary = raw.get('summary', '')
        if not isinstance(summary, str):
            raise ApprovalConfigurationError('RiskAssessment summary must be a string')
        return cls(
            requires_approval=requires,
            triggers=triggers,
            row_drop_ratio=_require_finite_float(
                raw.get('row_drop_ratio'),
                'row_drop_ratio',
                allow_none=True,
                min_value=None,
            ),
            row_drop_count=_require_strict_int(
                raw.get('row_drop_count'),
                'row_drop_count',
                allow_none=True,
                min_value=None,
            ),
            estimated_cost_usd=_require_finite_float(
                raw.get('estimated_cost_usd'), 'estimated_cost_usd', allow_none=True
            ),
            summary=summary,
        )


# ---------------------------------------------------------------------------
# Schema & policy evaluation helpers
# ---------------------------------------------------------------------------


def _mapping_to_schema_spec(
    schema_map: Mapping[str, str],
    dialect: str | None,
) -> SchemaSpec:
    cols: list[ColumnSpec] = []
    eff_dialect: Literal['postgres', 'bigquery'] | None = (
        dialect if dialect in {'postgres', 'bigquery'} else None
    )
    for ordinal, (name, raw_type) in enumerate(schema_map.items()):
        raw_str = str(raw_type)
        if eff_dialect == 'postgres':
            canonical, prec, scale, max_len, elem = parse_postgres_type(raw_str)
        elif eff_dialect == 'bigquery':
            canonical, prec, scale, max_len, elem = parse_bigquery_type(raw_str)
        else:
            canonical, prec, scale, max_len, elem = (
                CanonicalType.UNKNOWN,
                None,
                None,
                None,
                None,
            )
        cols.append(
            ColumnSpec(
                name=str(name),
                raw_type=raw_str,
                canonical_type=canonical,
                precision=prec,
                scale=scale,
                max_length=max_len,
                element_type=elem,
                ordinal=ordinal,
            )
        )
    return SchemaSpec(columns=tuple(cols), dialect=eff_dialect)


def _diff_raw_schema_mappings(
    candidate: Mapping[str, str],
    target: Mapping[str, str],
) -> list[str]:
    changes: list[str] = []
    cand_norm = {str(k): str(v).strip().lower() for k, v in candidate.items()}
    tgt_norm = {str(k): str(v).strip().lower() for k, v in target.items()}
    for col, tgt_type in sorted(tgt_norm.items()):
        if col not in cand_norm:
            changes.append(f'dropped column {col}')
        elif cand_norm[col] != tgt_type:
            changes.append(f'changed column {col}: {tgt_type} -> {cand_norm[col]}')
    return changes


def _destructive_changes_from_diff(diff: SchemaDiff) -> list[str]:
    return [
        f'{change.kind.value}:{change.column or "*"}:{change.message}'
        for change in diff.changes
        if change.kind in DESTRUCTIVE_SCHEMA_CHANGE_KINDS
    ]


def _collect_destructive_schema_changes(
    signals: MaterializationRiskSignals,
) -> list[str]:
    findings: list[str] = []
    if signals.drops_target:
        findings.append('drops_target')
    findings.extend(signals.destructive_changes)
    if signals.schema_diff is not None:
        findings.extend(_destructive_changes_from_diff(signals.schema_diff))
        return findings
    cand = signals.candidate_schema
    tgt = signals.target_schema
    if cand is None or tgt is None:
        return findings
    if isinstance(cand, SchemaSpec) and isinstance(tgt, SchemaSpec):
        diff = evaluate_schema_contract(
            cand, tgt, SchemaContract.strict(), allow_target_ddl=False
        )
        findings.extend(_destructive_changes_from_diff(diff))
        return findings
    if signals.dialect in {'postgres', 'bigquery'}:
        cand_spec = (
            cand
            if isinstance(cand, SchemaSpec)
            else _mapping_to_schema_spec(cand, signals.dialect)
        )
        tgt_spec = (
            tgt
            if isinstance(tgt, SchemaSpec)
            else _mapping_to_schema_spec(tgt, signals.dialect)
        )
        diff = evaluate_schema_contract(
            cand_spec, tgt_spec, SchemaContract.strict(), allow_target_ddl=False
        )
        findings.extend(_destructive_changes_from_diff(diff))
        return findings
    if isinstance(cand, Mapping) and isinstance(tgt, Mapping):
        findings.extend(_diff_raw_schema_mappings(cand, tgt))
    return findings


def _compute_row_metrics(
    target_rows: int | None,
    candidate_rows: int | None,
) -> tuple[float | None, int | None]:
    if target_rows is None or candidate_rows is None:
        return None, None
    drop_count = target_rows - candidate_rows
    drop_ratio = (drop_count / target_rows) if target_rows > 0 else None
    return drop_ratio, drop_count


def _compute_effective_cost(
    policy: ApprovalPolicy | None,
    signals: MaterializationRiskSignals,
) -> float | None:
    if signals.estimated_cost_usd is not None:
        return signals.estimated_cost_usd
    if signals.bytes_billed is None:
        return None
    rate = policy.cost_per_tb_usd if policy is not None else _DEFAULT_COST_PER_TB_USD
    return (signals.bytes_billed / _BYTES_PER_TB) * rate


def _evaluate_row_triggers(
    policy: ApprovalPolicy,
    signals: MaterializationRiskSignals,
    *,
    drop_ratio: float | None,
    drop_count: int | None,
) -> list[ApprovalTrigger]:
    triggers: list[ApprovalTrigger] = []
    cand_rows = signals.candidate_rows
    if policy.require_on_empty_candidate and cand_rows == 0:
        triggers.append(
            ApprovalTrigger(
                kind=ApprovalTriggerKind.EMPTY_CANDIDATE,
                code='empty_candidate',
                message='Candidate materialization produced 0 rows.',
                details={'target_rows': signals.target_rows, 'candidate_rows': 0},
            )
        )
    if (
        policy.min_candidate_rows is not None
        and cand_rows is not None
        and cand_rows < policy.min_candidate_rows
    ):
        triggers.append(
            ApprovalTrigger(
                kind=ApprovalTriggerKind.ROW_COUNT_DROP,
                code='below_min_candidate_rows',
                message=(
                    f'Candidate row count {cand_rows} is below minimum '
                    f'{policy.min_candidate_rows}.'
                ),
                details={
                    'candidate_rows': cand_rows,
                    'min_candidate_rows': policy.min_candidate_rows,
                },
            )
        )
    if (
        policy.max_row_drop_ratio is not None
        and drop_ratio is not None
        and drop_ratio > policy.max_row_drop_ratio
    ):
        triggers.append(
            ApprovalTrigger(
                kind=ApprovalTriggerKind.ROW_COUNT_DROP,
                code='row_drop_ratio_exceeded',
                message=(
                    f'Row drop ratio {drop_ratio:.4f} exceeds maximum '
                    f'{policy.max_row_drop_ratio:.4f}.'
                ),
                details={
                    'target_rows': signals.target_rows,
                    'candidate_rows': cand_rows,
                    'row_drop_ratio': drop_ratio,
                    'max_row_drop_ratio': policy.max_row_drop_ratio,
                },
            )
        )
    if (
        policy.max_row_drop_count is not None
        and drop_count is not None
        and drop_count > policy.max_row_drop_count
    ):
        triggers.append(
            ApprovalTrigger(
                kind=ApprovalTriggerKind.ROW_COUNT_DROP,
                code='row_drop_count_exceeded',
                message=(
                    f'Row drop count {drop_count} exceeds maximum '
                    f'{policy.max_row_drop_count}.'
                ),
                details={
                    'target_rows': signals.target_rows,
                    'candidate_rows': cand_rows,
                    'row_drop_count': drop_count,
                    'max_row_drop_count': policy.max_row_drop_count,
                },
            )
        )
    return triggers


def _evaluate_cost_triggers(
    policy: ApprovalPolicy,
    signals: MaterializationRiskSignals,
    *,
    effective_cost_usd: float | None,
) -> list[ApprovalTrigger]:
    triggers: list[ApprovalTrigger] = []
    if (
        policy.max_bytes_billed is not None
        and signals.bytes_billed is not None
        and signals.bytes_billed > policy.max_bytes_billed
    ):
        triggers.append(
            ApprovalTrigger(
                kind=ApprovalTriggerKind.COST_THRESHOLD,
                code='bytes_billed_exceeded',
                message=(
                    f'Bytes billed {signals.bytes_billed} exceeds maximum '
                    f'{policy.max_bytes_billed}.'
                ),
                details={
                    'bytes_billed': signals.bytes_billed,
                    'max_bytes_billed': policy.max_bytes_billed,
                },
            )
        )
    if (
        policy.max_estimated_cost_usd is not None
        and effective_cost_usd is not None
        and effective_cost_usd > policy.max_estimated_cost_usd
    ):
        triggers.append(
            ApprovalTrigger(
                kind=ApprovalTriggerKind.COST_THRESHOLD,
                code='estimated_cost_exceeded',
                message=(
                    f'Estimated cost ${effective_cost_usd:.4f} exceeds maximum '
                    f'${policy.max_estimated_cost_usd:.4f}.'
                ),
                details={
                    'estimated_cost_usd': effective_cost_usd,
                    'max_estimated_cost_usd': policy.max_estimated_cost_usd,
                    'bytes_billed': signals.bytes_billed,
                },
            )
        )
    return triggers


def _run_extra_evaluators(
    signals: MaterializationRiskSignals,
    extra_evaluators: Sequence[ExtraEvaluator],
) -> list[ApprovalTrigger]:
    triggers: list[ApprovalTrigger] = []
    for evaluator in extra_evaluators:
        outcome = evaluator(signals)
        if outcome is None:
            continue
        if isinstance(outcome, ApprovalTrigger):
            triggers.append(outcome)
        else:
            triggers.extend(outcome)
    return triggers


def evaluate_approval_policy(
    policy: ApprovalPolicy | None,
    signals: MaterializationRiskSignals,
    *,
    extra_evaluators: Sequence[ExtraEvaluator] = (),
) -> RiskAssessment:
    """Evaluate policy thresholds and custom evaluators against observed signals."""
    drop_ratio, drop_count = _compute_row_metrics(
        signals.target_rows, signals.candidate_rows
    )
    eff_cost = _compute_effective_cost(policy, signals)
    triggers: list[ApprovalTrigger] = []
    if policy is not None and policy.is_active:
        if policy.always_require:
            triggers.append(
                ApprovalTrigger(
                    kind=ApprovalTriggerKind.ALWAYS_REQUIRE,
                    code='always_require',
                    message='Approval policy requires human review for every run.',
                )
            )
        if policy.require_on_destructive_schema:
            schema_findings = _collect_destructive_schema_changes(signals)
            if schema_findings:
                triggers.append(
                    ApprovalTrigger(
                        kind=ApprovalTriggerKind.DESTRUCTIVE_SCHEMA,
                        code='destructive_schema_change',
                        message=(
                            'Destructive schema change detected: '
                            + ', '.join(schema_findings[:5])
                        ),
                        details={'changes': schema_findings},
                    )
                )
        triggers.extend(
            _evaluate_row_triggers(
                policy, signals, drop_ratio=drop_ratio, drop_count=drop_count
            )
        )
        triggers.extend(
            _evaluate_cost_triggers(policy, signals, effective_cost_usd=eff_cost)
        )
    triggers.extend(_run_extra_evaluators(signals, extra_evaluators))
    requires = bool(triggers)
    if requires:
        codes = ', '.join(t.code for t in triggers)
        summary = f'Approval required ({len(triggers)} trigger(s)): {codes}'
    else:
        summary = 'No approval triggers fired.'
    return RiskAssessment(
        requires_approval=requires,
        triggers=tuple(triggers),
        row_drop_ratio=drop_ratio,
        row_drop_count=drop_count,
        estimated_cost_usd=eff_cost,
        summary=summary,
    )


# ---------------------------------------------------------------------------
# Redacted approval plan & markdown rendering
# ---------------------------------------------------------------------------


def _redact_parameters(params: Mapping[str, Any] | None) -> dict[str, Any]:
    if not params:
        return {}
    canonical = canonicalize_plan_value(
        dict(params),
        sensitive_policy=SensitiveParameterPolicy.REDACT,
    )
    return cast('dict[str, Any]', _sanitize_value(canonical))


@dataclass(frozen=True, slots=True)
class RedactedApprovalPlan:
    """Secret-redacted review payload presented to human approvers."""

    target_table: str
    candidate_table: str
    dialect: str
    strategy: str
    sql_preview: str
    parameters: Mapping[str, Any] = field(default_factory=dict)
    triggers: tuple[ApprovalTrigger, ...] = ()
    target_rows: int | None = None
    candidate_rows: int | None = None
    row_drop_ratio: float | None = None
    bytes_billed: int | None = None
    estimated_cost_usd: float | None = None
    schema_changes: tuple[str, ...] = ()
    plan_digest: str = ''
    fingerprint_version: int = 1
    run_identity: dict[str, Any] | None = None
    expires_at_iso: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'target_table', _scrub_text(self.target_table))
        object.__setattr__(self, 'candidate_table', _scrub_text(self.candidate_table))
        object.__setattr__(self, 'dialect', _scrub_text(self.dialect))
        object.__setattr__(self, 'strategy', _scrub_text(self.strategy))
        object.__setattr__(self, 'sql_preview', _scrub_text(self.sql_preview))
        object.__setattr__(self, 'parameters', _sanitize_value(dict(self.parameters)))
        object.__setattr__(self, 'triggers', tuple(self.triggers))
        object.__setattr__(
            self,
            'schema_changes',
            tuple(_scrub_text(str(item)) for item in self.schema_changes),
        )
        object.__setattr__(self, 'plan_digest', _scrub_text(self.plan_digest))
        if self.run_identity is not None:
            object.__setattr__(
                self, 'run_identity', _sanitize_value(dict(self.run_identity))
            )
        if self.expires_at_iso is not None:
            object.__setattr__(self, 'expires_at_iso', _scrub_text(self.expires_at_iso))
        object.__setattr__(self, 'metadata', _sanitize_value(dict(self.metadata)))

    def render_subject(self) -> str:
        """Return a concise, secret-redacted subject line for HITL prompts."""
        if self.triggers:
            kinds = ', '.join(sorted({t.kind.value for t in self.triggers}))
            text = f'Approve AirSQL replace on {self.target_table} ({kinds})'
        else:
            text = f'Approve AirSQL replace on {self.target_table}'
        return _scrub_text(text)[:_MAX_SUBJECT_CHARS]

    def render_markdown(self) -> str:
        """Render a human-readable, secret-redacted Markdown approval brief."""
        return render_approval_markdown(self)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, redacted dictionary representation."""
        return {
            'target_table': self.target_table,
            'candidate_table': self.candidate_table,
            'dialect': self.dialect,
            'strategy': self.strategy,
            'sql_preview': self.sql_preview,
            'parameters': _sanitize_value(self.parameters),
            'triggers': [t.to_dict() for t in self.triggers],
            'target_rows': self.target_rows,
            'candidate_rows': self.candidate_rows,
            'row_drop_ratio': self.row_drop_ratio,
            'bytes_billed': self.bytes_billed,
            'estimated_cost_usd': self.estimated_cost_usd,
            'schema_changes': list(self.schema_changes),
            'plan_digest': self.plan_digest,
            'fingerprint_version': self.fingerprint_version,
            'run_identity': (
                _sanitize_value(self.run_identity)
                if self.run_identity is not None
                else None
            ),
            'expires_at_iso': self.expires_at_iso,
            'metadata': _sanitize_value(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: object) -> RedactedApprovalPlan:
        """Deserialize a :class:`RedactedApprovalPlan` strictly."""
        if not isinstance(raw, Mapping):
            raise ApprovalConfigurationError(
                'RedactedApprovalPlan payload must be a mapping'
            )
        try:
            raw_triggers = raw.get('triggers', ())
            triggers = tuple(ApprovalTrigger.from_dict(t) for t in raw_triggers)
            raw_changes = raw.get('schema_changes', ())
            raw_params = raw.get('parameters', {})
            raw_meta = raw.get('metadata', {})
            raw_run = raw.get('run_identity')
            return cls(
                target_table=str(raw['target_table']),
                candidate_table=str(raw['candidate_table']),
                dialect=str(raw['dialect']),
                strategy=str(raw['strategy']),
                sql_preview=str(raw['sql_preview']),
                parameters=dict(raw_params) if isinstance(raw_params, Mapping) else {},
                triggers=triggers,
                target_rows=_require_strict_int(
                    raw.get('target_rows'), 'target_rows', allow_none=True
                ),
                candidate_rows=_require_strict_int(
                    raw.get('candidate_rows'), 'candidate_rows', allow_none=True
                ),
                row_drop_ratio=_require_finite_float(
                    raw.get('row_drop_ratio'),
                    'row_drop_ratio',
                    allow_none=True,
                    min_value=None,
                ),
                bytes_billed=_require_strict_int(
                    raw.get('bytes_billed'), 'bytes_billed', allow_none=True
                ),
                estimated_cost_usd=_require_finite_float(
                    raw.get('estimated_cost_usd'),
                    'estimated_cost_usd',
                    allow_none=True,
                ),
                schema_changes=tuple(str(c) for c in raw_changes),
                plan_digest=str(raw.get('plan_digest', '')),
                fingerprint_version=cast(
                    'int',
                    _require_strict_int(
                        raw.get('fingerprint_version', 1),
                        'fingerprint_version',
                        positive=True,
                    ),
                ),
                run_identity=dict(raw_run) if isinstance(raw_run, Mapping) else None,
                expires_at_iso=(
                    str(raw['expires_at_iso'])
                    if raw.get('expires_at_iso') is not None
                    else None
                ),
                metadata=dict(raw_meta) if isinstance(raw_meta, Mapping) else {},
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ApprovalConfigurationError(
                f'Invalid RedactedApprovalPlan: {exc}'
            ) from exc


def build_redacted_plan(  # noqa: PLR0913
    *,
    target_table: str,
    candidate_table: str,
    dialect: str,
    strategy: str,
    sql: str,
    parameters: Mapping[str, Any] | None = None,
    assessment: RiskAssessment | None = None,
    signals: MaterializationRiskSignals | None = None,
    plan_fingerprint: ExecutionPlanFingerprint | None = None,
    run_identity: RunFreshnessIdentity | None = None,
    expires_at_iso: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    max_sql_chars: int = _DEFAULT_SQL_PREVIEW_CHARS,
) -> RedactedApprovalPlan:
    """Construct a secret-redacted :class:`RedactedApprovalPlan`."""
    schema_changes = (
        tuple(_collect_destructive_schema_changes(signals))
        if signals is not None
        else ()
    )
    return RedactedApprovalPlan(
        target_table=target_table,
        candidate_table=candidate_table,
        dialect=dialect,
        strategy=strategy,
        sql_preview=_truncate_sql(sql, max_chars=max_sql_chars),
        parameters=_redact_parameters(parameters),
        triggers=assessment.triggers if assessment is not None else (),
        target_rows=signals.target_rows if signals is not None else None,
        candidate_rows=signals.candidate_rows if signals is not None else None,
        row_drop_ratio=assessment.row_drop_ratio if assessment is not None else None,
        bytes_billed=signals.bytes_billed if signals is not None else None,
        estimated_cost_usd=(
            assessment.estimated_cost_usd if assessment is not None else None
        ),
        schema_changes=schema_changes,
        plan_digest=plan_fingerprint.digest if plan_fingerprint is not None else '',
        fingerprint_version=(
            plan_fingerprint.fingerprint_version if plan_fingerprint is not None else 1
        ),
        run_identity=run_identity.to_dict() if run_identity is not None else None,
        expires_at_iso=expires_at_iso,
        metadata=dict(metadata or {}),
    )


def render_approval_markdown(plan: RedactedApprovalPlan) -> str:
    """Render a secret-redacted Markdown review body from ``plan``."""
    lines = [
        f'### AirSQL Approval Required: `{plan.target_table}`',
        '',
        f'- **Candidate:** `{plan.candidate_table}`',
        f'- **Dialect / Strategy:** `{plan.dialect}` / `{plan.strategy}`',
        f'- **Plan digest:** `v{plan.fingerprint_version}:{plan.plan_digest[:16]}`',
    ]
    if plan.target_rows is not None or plan.candidate_rows is not None:
        lines.append(
            f'- **Rows:** target={plan.target_rows}, candidate={plan.candidate_rows}'
        )
    if plan.row_drop_ratio is not None:
        lines.append(f'- **Row drop ratio:** {plan.row_drop_ratio:.2%}')
    if plan.bytes_billed is not None:
        lines.append(f'- **Bytes billed:** {plan.bytes_billed:,}')
    if plan.estimated_cost_usd is not None:
        lines.append(f'- **Estimated cost:** ${plan.estimated_cost_usd:.4f}')
    if plan.expires_at_iso is not None:
        lines.append(f'- **Expires at:** `{plan.expires_at_iso}`')
    if plan.triggers:
        lines.extend(['', '**Triggered Rules:**'])
        lines.extend(
            f'- `{trigger.kind.value}` ({trigger.code}): {trigger.message}'
            for trigger in plan.triggers
        )
    if plan.schema_changes:
        lines.extend(['', '**Schema Changes:**'])
        lines.extend(f'- `{change}`' for change in plan.schema_changes)
    lines.extend(['', '**SQL Preview (redacted):**', '```sql', plan.sql_preview, '```'])
    return '\n'.join(lines)


# ---------------------------------------------------------------------------
# XCom-safe envelope & approval outcome dataclasses
# ---------------------------------------------------------------------------


def _serialize_write_mode(mode: modes.Replace) -> dict[str, Any]:
    return {
        'truncate': mode.truncate,
        'reader_safe': mode.reader_safe,
        'writer_lock': mode.writer_lock,
        'allow_empty_snapshot': mode.allow_empty_snapshot,
    }


def _serialize_schema(
    schema: SchemaSpec | Mapping[str, str] | None,
) -> dict[str, Any] | None:
    if schema is None:
        return None
    if isinstance(schema, SchemaSpec):
        return cast('dict[str, Any]', _sanitize_value(schema.to_dict()))
    return {
        _scrub_text(str(k)): _scrub_text(str(v))
        for k, v in sorted(schema.items(), key=lambda pair: str(pair[0]))
    }


def _deserialize_attempt(raw: object) -> AttemptStagingIdentity:
    if not isinstance(raw, Mapping):
        raise ApprovalConfigurationError(
            'AttemptStagingIdentity payload must be a mapping'
        )
    try:
        return AttemptStagingIdentity(
            dag_id=str(raw['dag_id']),
            run_id=str(raw['run_id']),
            task_id=str(raw['task_id']),
            map_index=cast(
                'int',
                _require_strict_int(
                    raw.get('map_index', -1), 'map_index', min_value=-1
                ),
            ),
            try_number=cast(
                'int',
                _require_strict_int(
                    raw.get('try_number', 1), 'try_number', positive=True
                ),
            ),
            nonce=str(raw.get('nonce', '')),
            token=str(raw.get('token', '')),
        )
    except (KeyError, ValueError) as exc:
        raise ApprovalConfigurationError(
            f'Invalid AttemptStagingIdentity: {exc}'
        ) from exc


@dataclass(frozen=True, slots=True)
class StagedApprovalEnvelope:
    """JSON-safe, secret-free state passed between prepare, approve, promote, and cleanup."""

    target_table: str
    target_conn_id: str
    candidate_table: str
    candidate_conn_id: str
    candidate_schema: str | None
    candidate_project: str | None
    dialect: StagedDialect
    strategy: StagedStrategy
    target_snapshot_before: Mapping[str, Any]
    target_rows: int | None
    candidate_rows: int
    matched_cols: tuple[str, ...]
    bytes_processed: int | None
    source_freshness: Mapping[str, str]
    plan_fingerprint: ExecutionPlanFingerprint
    assessment: RiskAssessment
    redacted_plan: RedactedApprovalPlan
    policy: ApprovalPolicy
    attempt: AttemptStagingIdentity
    prepared_at_iso: str
    target_schema_dict: Mapping[str, Any] | None = None
    candidate_schema_dict: Mapping[str, Any] | None = None
    write_mode_dict: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'target_snapshot_before',
            _sanitize_value(dict(self.target_snapshot_before)),
        )
        object.__setattr__(self, 'matched_cols', tuple(self.matched_cols))
        object.__setattr__(
            self,
            'source_freshness',
            {
                _scrub_text(str(k)): _scrub_text(str(v))
                for k, v in sorted(
                    self.source_freshness.items(), key=lambda pair: str(pair[0])
                )
            },
        )
        if self.target_schema_dict is not None:
            object.__setattr__(
                self,
                'target_schema_dict',
                _sanitize_value(dict(self.target_schema_dict)),
            )
        if self.candidate_schema_dict is not None:
            object.__setattr__(
                self,
                'candidate_schema_dict',
                _sanitize_value(dict(self.candidate_schema_dict)),
            )
        object.__setattr__(
            self, 'write_mode_dict', _sanitize_value(dict(self.write_mode_dict))
        )

    @property
    def requires_approval(self) -> bool:
        """Return True when the risk assessment requires human approval."""
        return self.assessment.requires_approval

    def build_candidate_table(self) -> Table:
        """Reconstruct the persistent staging candidate ``Table`` from this envelope."""
        if self.dialect == 'bigquery':
            return Table(
                conn_id=self.candidate_conn_id,
                table_name=self.candidate_table,
                project=self.candidate_project,
                db_type='bigquery',
            )
        table_name = self.candidate_table
        if '.' not in table_name and self.candidate_schema:
            table_name = f'{self.candidate_schema}.{table_name}'
        return Table(
            conn_id=self.candidate_conn_id,
            table_name=table_name,
            temporary=False,
            db_type='postgres',
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-free dictionary representation for XCom."""
        return {
            'target_table': _scrub_text(self.target_table),
            'target_conn_id': _scrub_text(self.target_conn_id),
            'candidate_table': _scrub_text(self.candidate_table),
            'candidate_conn_id': _scrub_text(self.candidate_conn_id),
            'candidate_schema': self.candidate_schema,
            'candidate_project': self.candidate_project,
            'dialect': self.dialect,
            'strategy': self.strategy,
            'target_snapshot_before': _sanitize_value(self.target_snapshot_before),
            'target_rows': self.target_rows,
            'candidate_rows': self.candidate_rows,
            'matched_cols': list(self.matched_cols),
            'bytes_processed': self.bytes_processed,
            'source_freshness': dict(self.source_freshness),
            'plan_fingerprint': self.plan_fingerprint.to_dict(),
            'assessment': self.assessment.to_dict(),
            'redacted_plan': self.redacted_plan.to_dict(),
            'policy': self.policy.to_dict(),
            'attempt': self.attempt.to_dict(),
            'prepared_at_iso': self.prepared_at_iso,
            'target_schema_dict': (
                _sanitize_value(self.target_schema_dict)
                if self.target_schema_dict is not None
                else None
            ),
            'candidate_schema_dict': (
                _sanitize_value(self.candidate_schema_dict)
                if self.candidate_schema_dict is not None
                else None
            ),
            'write_mode_dict': _sanitize_value(self.write_mode_dict),
        }

    @classmethod
    def from_dict(cls, raw: object) -> StagedApprovalEnvelope:
        """Deserialize a :class:`StagedApprovalEnvelope` strictly (fail closed)."""
        if not isinstance(raw, Mapping):
            raise ApprovalConfigurationError(
                'StagedApprovalEnvelope payload must be a mapping'
            )
        plan = ExecutionPlanFingerprint.from_dict(raw.get('plan_fingerprint'))
        if plan is None:
            raise ApprovalConfigurationError(
                'StagedApprovalEnvelope contains an invalid plan_fingerprint'
            )
        dialect = raw.get('dialect')
        if dialect not in {'postgres', 'bigquery'}:
            raise ApprovalConfigurationError(
                f'StagedApprovalEnvelope has invalid dialect: {dialect!r}'
            )
        strategy = raw.get('strategy')
        if strategy not in {'in_place', 'swap', 'create', 'bigquery_atomic'}:
            raise ApprovalConfigurationError(
                f'StagedApprovalEnvelope has invalid strategy: {strategy!r}'
            )
        snapshot = raw.get('target_snapshot_before')
        if not isinstance(snapshot, Mapping):
            raise ApprovalConfigurationError(
                'StagedApprovalEnvelope target_snapshot_before must be a mapping'
            )
        freshness = raw.get('source_freshness', {})
        if not isinstance(freshness, Mapping):
            raise ApprovalConfigurationError(
                'StagedApprovalEnvelope source_freshness must be a mapping'
            )
        try:
            return cls(
                target_table=str(raw['target_table']),
                target_conn_id=str(raw['target_conn_id']),
                candidate_table=str(raw['candidate_table']),
                candidate_conn_id=str(raw['candidate_conn_id']),
                candidate_schema=(
                    str(raw['candidate_schema'])
                    if raw.get('candidate_schema') is not None
                    else None
                ),
                candidate_project=(
                    str(raw['candidate_project'])
                    if raw.get('candidate_project') is not None
                    else None
                ),
                dialect=cast('StagedDialect', dialect),
                strategy=cast('StagedStrategy', strategy),
                target_snapshot_before=dict(snapshot),
                target_rows=_require_strict_int(
                    raw.get('target_rows'), 'target_rows', allow_none=True
                ),
                candidate_rows=cast(
                    'int', _require_strict_int(raw['candidate_rows'], 'candidate_rows')
                ),
                matched_cols=tuple(str(c) for c in raw.get('matched_cols', ())),
                bytes_processed=_require_strict_int(
                    raw.get('bytes_processed'), 'bytes_processed', allow_none=True
                ),
                source_freshness={str(k): str(v) for k, v in freshness.items()},
                plan_fingerprint=plan,
                assessment=RiskAssessment.from_dict(raw['assessment']),
                redacted_plan=RedactedApprovalPlan.from_dict(raw['redacted_plan']),
                policy=ApprovalPolicy.from_dict(raw['policy']),
                attempt=_deserialize_attempt(raw['attempt']),
                prepared_at_iso=str(raw['prepared_at_iso']),
                target_schema_dict=(
                    dict(raw['target_schema_dict'])
                    if isinstance(raw.get('target_schema_dict'), Mapping)
                    else None
                ),
                candidate_schema_dict=(
                    dict(raw['candidate_schema_dict'])
                    if isinstance(raw.get('candidate_schema_dict'), Mapping)
                    else None
                ),
                write_mode_dict=(
                    dict(raw['write_mode_dict'])
                    if isinstance(raw.get('write_mode_dict'), Mapping)
                    else {}
                ),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ApprovalConfigurationError(
                f'Invalid StagedApprovalEnvelope: {exc}'
            ) from exc


@dataclass(frozen=True, slots=True)
class ApprovalOutcome:
    """Serialized decision returned by ``SQLHITLApprovalOperator``."""

    decision: ApprovalDecision
    requires_approval: bool
    plan_digest: str
    token: ApprovalToken | None = None
    approved_by: str | None = None
    responded_at_iso: str | None = None
    reason: str | None = None
    run_identity: RunFreshnessIdentity | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'decision', ApprovalDecision(self.decision))
        object.__setattr__(self, 'plan_digest', _scrub_text(self.plan_digest))
        if self.approved_by is not None:
            object.__setattr__(self, 'approved_by', _scrub_text(self.approved_by))
        if self.reason is not None:
            object.__setattr__(self, 'reason', _scrub_text(self.reason))
        if self.responded_at_iso is not None:
            object.__setattr__(
                self, 'responded_at_iso', _scrub_text(self.responded_at_iso)
            )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted dictionary representation."""
        return {
            'decision': self.decision.value,
            'requires_approval': self.requires_approval,
            'plan_digest': self.plan_digest,
            'token': self.token.to_dict() if self.token is not None else None,
            'approved_by': self.approved_by,
            'responded_at_iso': self.responded_at_iso,
            'reason': self.reason,
            'run_identity': (
                self.run_identity.to_dict() if self.run_identity is not None else None
            ),
        }

    @classmethod
    def from_dict(cls, raw: object) -> ApprovalOutcome:
        """Deserialize an :class:`ApprovalOutcome` strictly."""
        if not isinstance(raw, Mapping):
            raise ApprovalConfigurationError(
                'ApprovalOutcome payload must be a mapping'
            )
        try:
            decision = ApprovalDecision(str(raw['decision']))
        except (KeyError, ValueError) as exc:
            raise ApprovalConfigurationError(f'Invalid ApprovalOutcome: {exc}') from exc
        raw_token = raw.get('token')
        token: ApprovalToken | None = None
        if raw_token is not None:
            token = ApprovalToken.from_dict(raw_token)
            if token is None:
                raise ApprovalConfigurationError(
                    'ApprovalOutcome contains an invalid approval token'
                )
        raw_run = raw.get('run_identity')
        run_identity: RunFreshnessIdentity | None = None
        if raw_run is not None:
            run_identity = RunFreshnessIdentity.from_dict(raw_run)
            if run_identity is None:
                raise ApprovalConfigurationError(
                    'ApprovalOutcome contains an invalid run_identity'
                )
        return cls(
            decision=decision,
            requires_approval=_require_bool(
                raw.get('requires_approval'), 'requires_approval'
            ),
            plan_digest=str(raw.get('plan_digest', '')),
            token=token,
            approved_by=(
                str(raw['approved_by']) if raw.get('approved_by') is not None else None
            ),
            responded_at_iso=(
                str(raw['responded_at_iso'])
                if raw.get('responded_at_iso') is not None
                else None
            ),
            reason=str(raw['reason']) if raw.get('reason') is not None else None,
            run_identity=run_identity,
        )


# ---------------------------------------------------------------------------
# Secret key & approval token helpers
# ---------------------------------------------------------------------------


def _coerce_secret_bytes(raw: bytes | str | None, *, source: str) -> bytes | None:
    if raw is None:
        return None
    if isinstance(raw, bytes):
        if not raw:
            raise ApprovalConfigurationError(f'Approval secret from {source} is empty')
        return raw
    if isinstance(raw, str):
        if not raw:
            raise ApprovalConfigurationError(f'Approval secret from {source} is empty')
        return raw.encode('utf-8')
    raise ApprovalConfigurationError(
        f'Approval secret from {source} must be bytes or str, got {type(raw).__name__}'
    )


def resolve_approval_secret_key(
    *,
    secret_key: bytes | None = None,
    secret_key_env: str | None = None,
    secret_key_provider: Callable[[], bytes | str | None] | None = None,
    require_hmac: bool = False,
) -> bytes | None:
    """Resolve an optional HMAC signing key without ever exposing its value."""
    resolved = _coerce_secret_bytes(secret_key, source='secret_key')
    if resolved is None and secret_key_provider is not None:
        resolved = _coerce_secret_bytes(
            secret_key_provider(), source='secret_key_provider'
        )
    if resolved is None and secret_key_env is not None:
        resolved = _coerce_secret_bytes(
            os.environ.get(secret_key_env), source=f'env:{secret_key_env}'
        )
    if require_hmac and resolved is None:
        raise ApprovalConfigurationError(
            'HMAC approval authentication is required, but no secret key was configured.'
        )
    return resolved


def issue_hitl_approval_token(  # noqa: PLR0913
    plan: ExecutionPlanFingerprint,
    *,
    approved_by: str | None = None,
    reason: str | None = None,
    run_identity: RunFreshnessIdentity | None = None,
    issued_at: datetime | None = None,
    ttl_seconds: int | None = _DEFAULT_TTL_SECONDS,
    expires_at: datetime | None = None,
    metadata: Mapping[str, Any] | None = None,
    secret_key: bytes | None = None,
    require_hmac: bool = False,
) -> ApprovalToken:
    """Issue a plan- and run-bound :class:`ApprovalToken` for an approved HITL request."""
    if require_hmac and not secret_key:
        raise ApprovalConfigurationError(
            'Cannot issue approval token: require_hmac=True requires a non-empty secret_key.'
        )
    issued_dt = (
        _to_utc_datetime(issued_at) if issued_at is not None else datetime.now(UTC)
    )
    eff_expires = expires_at
    if eff_expires is None and ttl_seconds is not None:
        _require_strict_int(ttl_seconds, 'ttl_seconds', positive=True)
        eff_expires = issued_dt + timedelta(seconds=ttl_seconds)
    return create_approval_token(
        plan,
        approved_by=approved_by,
        reason=reason,
        run_identity=run_identity,
        issued_at=issued_dt,
        expires_at=eff_expires,
        metadata=metadata,
        secret_key=secret_key,
    )


def approval_token_from_hitl_outcome(
    outcome: ApprovalOutcome | Mapping[str, Any],
) -> ApprovalToken:
    """Extract an :class:`ApprovalToken` from an outcome or raise a typed error."""
    parsed = (
        outcome
        if isinstance(outcome, ApprovalOutcome)
        else ApprovalOutcome.from_dict(outcome)
    )
    if parsed.decision is ApprovalDecision.APPROVED and parsed.token is not None:
        return parsed.token
    if parsed.decision is ApprovalDecision.REJECTED:
        raise ApprovalRejectedError(
            parsed.reason or 'Staged materialization was rejected by a human approver.'
        )
    if parsed.decision is ApprovalDecision.TIMED_OUT:
        raise ApprovalTimeoutError(
            parsed.reason or 'Staged materialization approval timed out.'
        )
    raise ApprovalRequiredError(
        parsed.reason
        or 'Staged materialization requires a valid approval token before promotion.'
    )


def build_staged_validation_config_for_approval(
    envelope_or_plan: StagedApprovalEnvelope | ExecutionPlanFingerprint,
    *,
    approval_token: ApprovalTokenInput = None,
    secret_key: bytes | None = None,
    now: datetime | None = None,
    require_run_binding: bool = True,
    **config_kwargs: Any,  # noqa: ANN401
) -> StagedValidationConfig:
    """Build a :class:`StagedValidationConfig` wired to verify an approval token."""
    plan = (
        envelope_or_plan.plan_fingerprint
        if isinstance(envelope_or_plan, StagedApprovalEnvelope)
        else envelope_or_plan
    )
    return StagedValidationConfig(
        plan_fingerprint=plan,
        approval_token=approval_token,
        approval_secret_key=secret_key,
        approval_now=now,
        require_approval_run_binding=require_run_binding,
        **config_kwargs,
    )


# ---------------------------------------------------------------------------
# Fingerprinting & live backend probes
# ---------------------------------------------------------------------------


def compute_staged_materialization_fingerprint(  # noqa: PLR0913
    *,
    sql: str,
    params: Mapping[str, Any] | None,
    target: Table,
    candidate: Table,
    source_conn: str | None,
    dialect: StagedDialect,
    strategy: StagedStrategy,
    write_mode: modes.Replace,
    approval_policy: ApprovalPolicy | None,
    target_schema: SchemaSpec | Mapping[str, str] | None,
    candidate_schema: SchemaSpec | Mapping[str, str] | None,
    schema_contract: SchemaContract | None,
    staged_rows: int | None,
    target_rows: int | None,
    target_snapshot_before: Mapping[str, Any],
    matched_cols: Sequence[str],
    bytes_processed: int | None,
    routing_decision: Any = None,  # noqa: ANN401
    definition: Any = None,  # noqa: ANN401
) -> ExecutionPlanFingerprint:
    """Compute a deterministic fingerprint covering all 7 plan components."""
    def_digest = (
        getattr(definition, 'digest', None)
        if isinstance(getattr(definition, 'digest', None), str)
        else None
    )
    spec = ExecutionPlanSpec(
        sql=sql,
        parameters=params,
        bindings={
            'target': str(target),
            'target_conn_id': target.conn_id,
            'candidate': str(candidate),
            'candidate_conn_id': candidate.conn_id,
            'source_conn': source_conn,
        },
        schema={
            'target_schema': _serialize_schema(target_schema),
            'candidate_schema': _serialize_schema(candidate_schema),
        },
        schema_contract=(
            schema_contract.to_dict() if schema_contract is not None else None
        ),
        policy=approval_policy.to_dict() if approval_policy is not None else None,
        engine={
            'dialect': dialect,
            'strategy': strategy,
            'routing_decision': routing_decision,
        },
        write_mode=write_mode,
        artifacts={
            'candidate_table': str(candidate),
            'target_snapshot_before': dict(target_snapshot_before),
            'target_rows': target_rows,
            'staged_rows': staged_rows,
            'matched_cols': list(matched_cols),
            'bytes_processed': bytes_processed,
        },
        definition_digest=def_digest,
    )
    return fingerprint_execution_plan(spec)


def _format_count_ref(
    table: Table, dialect: StagedDialect, default_project: str | None
) -> str:
    if dialect == 'bigquery':
        return f'`{table.bigquery_table_id(default_project=default_project)}`'
    schema, rel = table.split_postgres_name()
    return f'{schema}.{rel}'


def _probe_table_row_count(
    dst_backend: Any,  # noqa: ANN401
    table: Table,
    dialect: StagedDialect,
    snapshot: Mapping[str, Any] | None = None,
    *,
    default_project: str | None = None,
) -> int | None:
    if snapshot is not None:
        if snapshot.get('exists') is False:
            return None
        raw_bq_rows = snapshot.get('num_rows')
        if isinstance(raw_bq_rows, int) and not isinstance(raw_bq_rows, bool):
            return raw_bq_rows
    read_scalar = getattr(dst_backend, 'read_scalar', None)
    if not callable(read_scalar):
        return None
    ref = _format_count_ref(table, dialect, default_project)
    try:
        value = read_scalar(f'SELECT COUNT(*) FROM {ref}')  # noqa: S608
    except Exception:  # noqa: BLE001 - best-effort probe for nonexistent tables
        return None
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _probe_table_schema(
    dst_backend: Any,  # noqa: ANN401
    table: Table,
) -> tuple[bool, SchemaSpec | Mapping[str, str] | None]:
    get_spec = getattr(dst_backend, 'get_table_schema_spec', None)
    if callable(get_spec):
        try:
            spec = get_spec(table)
        except Exception:  # noqa: BLE001 - table may not exist yet
            return True, None
        return True, spec
    get_schema = getattr(dst_backend, 'get_table_schema', None)
    if callable(get_schema):
        try:
            mapping = get_schema(table)
        except Exception:  # noqa: BLE001 - table may not exist yet
            return True, None
        return True, mapping if isinstance(mapping, Mapping) else None
    return False, None


def _table_label(
    table: Table,
    dialect: StagedDialect,
    default_project: str | None,
) -> str:
    if dialect == 'bigquery':
        return table.bigquery_table_id(default_project=default_project)
    return str(table)


SourceFreshnessInput = (
    Mapping[str, Any] | Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None
)


def _normalize_freshness(
    source_freshness: Mapping[str, Any] | None,
) -> dict[str, str]:
    if not source_freshness:
        return {}
    return {
        _scrub_text(str(k)): _scrub_text(str(v))
        for k, v in sorted(source_freshness.items(), key=lambda pair: str(pair[0]))
    }


def _resolve_source_freshness(
    source: SourceFreshnessInput,
    context: Mapping[str, Any],
) -> Mapping[str, Any] | None:
    if source is None:
        return None
    if isinstance(source, Mapping):
        return source
    return source(context)


def _reconstruct_run_identity(
    context: Mapping[str, Any] | None,
    *,
    expected_task_id: str | None,
    source_freshness: Mapping[str, str],
) -> RunFreshnessIdentity | None:
    run_id = RunFreshnessIdentity.from_airflow_context(
        context,
        fallback_task_id=expected_task_id or 'airsql',
        source_freshness=source_freshness,
    )
    if expected_task_id is not None and run_id is not None:
        return replace(run_id, task_id=expected_task_id)
    return run_id


def _is_not_found_error(exc: BaseException) -> bool:
    name = type(exc).__name__
    if name in {'NotFound', 'UndefinedTable'}:
        return True
    sqlstate = getattr(exc, 'sqlstate', None) or getattr(exc, 'pgcode', None)
    return sqlstate == '42P01'


# ---------------------------------------------------------------------------
# Zero-open-transaction prepare / revalidate / promote / cleanup
# ---------------------------------------------------------------------------


def cleanup_staged_candidate(
    dst_backend: Any,  # noqa: ANN401
    candidate: Table,
    *,
    target: Table | None = None,
    log: Any = None,  # noqa: ANN401
) -> bool:
    """Safely drop a verified AirSQL staging candidate table (fail closed)."""
    if not is_staging_candidate_table(candidate, target):
        raise ValueError(f'Refusing to drop non-staging table {candidate}')
    try:
        dst_backend.drop_table(candidate)
    except Exception as exc:  # noqa: BLE001 - cleanup must not mask primary errors
        if _is_not_found_error(exc):
            return True
        msg = _scrub_text(f'Failed to drop staging candidate {candidate}: {exc}')
        if log is not None and callable(getattr(log, 'warning', None)):
            log.warning('%s', msg)
        else:
            _logger.warning('%s', msg)
        return False
    return True


def _build_candidate_for_prepare(
    target: Table,
    attempt: AttemptStagingIdentity,
    *,
    dialect: StagedDialect,
    strategy: StagedStrategy,
    staging_schema: str | None,
    staging_dataset: str | None,
    default_project: str | None,
) -> Table:
    return build_candidate_table(
        target,
        attempt,
        dialect=dialect,
        strategy=strategy,
        staging_schema=staging_schema,
        staging_dataset=staging_dataset,
        default_project=default_project,
        persistent=True,
    )


def _extract_candidate_meta(
    candidate: Table,
    dialect: StagedDialect,
    default_project: str | None,
) -> tuple[str, str | None, str | None]:
    if dialect == 'bigquery':
        return (
            candidate.bigquery_table_id(default_project=default_project),
            None,
            candidate.project or default_project,
        )
    schema, rel = candidate.split_postgres_name()
    return f'{schema}.{rel}', schema, None


def prepare_staged_materialization(  # noqa: PLR0913
    *,
    dst_backend: Any,  # noqa: ANN401
    sql: str,
    target: Table,
    mode: modes.Replace,
    policy: ApprovalPolicy | None = None,
    context: Mapping[str, Any] | None = None,
    task_id: str = 'airsql',
    params: Mapping[str, Any] | None = None,
    schema_contract: SchemaContract | None = None,
    pre_publish_checks: Sequence[StagedCheck] = (),
    staging_schema: str | None = None,
    staging_dataset: str | None = None,
    publication_strategy: modes.PublicationStrategy = 'auto',
    validation_timeout: float | None = None,
    cleanup_on_failure: bool = True,
    bytes_billed: int | None = None,
    estimated_cost_usd: float | None = None,
    source_freshness: Mapping[str, Any] | None = None,
    extra_evaluators: Sequence[ExtraEvaluator] = (),
    source_conn: str | None = None,
    routing_decision: Any = None,  # noqa: ANN401
    definition: Any = None,  # noqa: ANN401
    materialize_fn: Callable[
        [Table], tuple[int, list[str], int | None, tuple[str, ...]]
    ]
    | None = None,
    operator_template_vars: Mapping[str, Any] | None = None,
    jinja_env: object = None,
    log: Any = None,  # noqa: ANN401
    now: datetime | None = None,
) -> StagedApprovalEnvelope:
    """Materialize into a persistent candidate and evaluate approval policy.

    Never opens a persistent database session or holds locks across HITL pause.
    """
    eff_policy = policy if policy is not None else ApprovalPolicy()
    dialect = _resolve_dialect(dst_backend, target)
    _validate_strategy_for_mode(publication_strategy, mode)
    attempt = AttemptStagingIdentity.from_context(context, fallback_task_id=task_id)
    snapshot_before = dict(dst_backend.capture_target_snapshot(target))
    dummy_cfg = StagedValidationConfig(publication_strategy=publication_strategy)
    strategy = _resolve_strategy(dialect, dummy_cfg, mode, target, snapshot_before)
    default_project = _resolve_default_project(dst_backend, dialect, snapshot_before)
    candidate = _build_candidate_for_prepare(
        target,
        attempt,
        dialect=dialect,
        strategy=strategy,
        staging_schema=staging_schema,
        staging_dataset=staging_dataset,
        default_project=default_project,
    )
    cand_label, cand_schema, cand_project = _extract_candidate_meta(
        candidate, dialect, default_project
    )
    target_label = _table_label(target, dialect, default_project)
    target_rows = _probe_table_row_count(
        dst_backend,
        target,
        dialect,
        snapshot_before,
        default_project=default_project,
    )
    _, target_schema = _probe_table_schema(dst_backend, target)

    staged_rows, matched_cols, mat_bytes, _warnings = _materialize_candidate(
        dst_backend,
        sql,
        candidate,
        target=target,
        dialect=dialect,
        mode=mode,
        strategy=strategy,
        params=params,
        schema_contract=schema_contract,
        materialize_fn=materialize_fn,
    )
    if pre_publish_checks:
        deadline = (
            time.monotonic() + validation_timeout
            if validation_timeout is not None
            else None
        )
        run_ctx = _CheckRunContext(
            dst_backend=dst_backend,
            target=target,
            candidate=candidate,
            dialect=dialect,
            default_project=default_project,
            context=context,
            operator_template_vars=operator_template_vars,
            jinja_env=jinja_env,
            deadline=deadline,
            candidate_label=cand_label,
            target_label=target_label,
        )
        try:
            _run_check_phase(
                pre_publish_checks,
                phase='pre_publish',
                run_ctx=run_ctx,
                promoted=False,
                prior_results=(),
            )
        except Exception:
            if cleanup_on_failure:
                cleanup_staged_candidate(dst_backend, candidate, target=target, log=log)
            raise

    probed_cand_rows = _probe_table_row_count(
        dst_backend, candidate, dialect, default_project=default_project
    )
    candidate_rows = probed_cand_rows if probed_cand_rows is not None else staged_rows
    _, candidate_schema = _probe_table_schema(dst_backend, candidate)
    eff_bytes = bytes_billed if bytes_billed is not None else mat_bytes
    eff_freshness = _normalize_freshness(source_freshness)

    signals = MaterializationRiskSignals(
        target_table=target_label,
        candidate_table=cand_label,
        dialect=dialect,
        target_rows=target_rows,
        candidate_rows=candidate_rows,
        bytes_billed=eff_bytes,
        estimated_cost_usd=estimated_cost_usd,
        target_schema=target_schema,
        candidate_schema=candidate_schema,
    )
    assessment = evaluate_approval_policy(
        eff_policy, signals, extra_evaluators=extra_evaluators
    )
    plan_fp = compute_staged_materialization_fingerprint(
        sql=sql,
        params=params,
        target=target,
        candidate=candidate,
        source_conn=source_conn,
        dialect=dialect,
        strategy=strategy,
        write_mode=mode,
        approval_policy=eff_policy,
        target_schema=target_schema,
        candidate_schema=candidate_schema,
        schema_contract=schema_contract,
        staged_rows=candidate_rows,
        target_rows=target_rows,
        target_snapshot_before=snapshot_before,
        matched_cols=matched_cols,
        bytes_processed=eff_bytes,
        routing_decision=routing_decision,
        definition=definition,
    )
    prepared_dt = _to_utc_datetime(now) if now is not None else datetime.now(UTC)
    expires_iso = (
        prepared_dt + timedelta(seconds=eff_policy.approval_ttl_seconds)
    ).isoformat()
    run_ident = RunFreshnessIdentity.from_airflow_context(
        context,
        fallback_task_id=task_id,
        source_freshness=eff_freshness,
    )
    redacted_plan = build_redacted_plan(
        target_table=target_label,
        candidate_table=cand_label,
        dialect=dialect,
        strategy=strategy,
        sql=sql,
        parameters=params,
        assessment=assessment,
        signals=signals,
        plan_fingerprint=plan_fp,
        run_identity=run_ident,
        expires_at_iso=expires_iso if assessment.requires_approval else None,
    )
    return StagedApprovalEnvelope(
        target_table=target_label,
        target_conn_id=target.conn_id,
        candidate_table=cand_label,
        candidate_conn_id=candidate.conn_id,
        candidate_schema=cand_schema,
        candidate_project=cand_project,
        dialect=dialect,
        strategy=strategy,
        target_snapshot_before=snapshot_before,
        target_rows=target_rows,
        candidate_rows=candidate_rows,
        matched_cols=tuple(matched_cols),
        bytes_processed=eff_bytes,
        source_freshness=eff_freshness,
        plan_fingerprint=plan_fp,
        assessment=assessment,
        redacted_plan=redacted_plan,
        policy=eff_policy,
        attempt=attempt,
        prepared_at_iso=prepared_dt.isoformat(),
        target_schema_dict=_serialize_schema(target_schema),
        candidate_schema_dict=_serialize_schema(candidate_schema),
        write_mode_dict=_serialize_write_mode(mode),
    )


def _extract_token_for_revalidation(
    approval_token: ApprovalTokenInput,
    approval_outcome: ApprovalOutcome | Mapping[str, Any] | None,
    live_plan: ExecutionPlanFingerprint,
    context: Mapping[str, Any] | None,
) -> ApprovalToken | Mapping[str, Any]:
    if approval_token is not None:
        if callable(approval_token):
            return _invoke_approval_token_callable(approval_token, live_plan, context)
        return approval_token
    if approval_outcome is not None:
        return approval_token_from_hitl_outcome(approval_outcome)
    raise ApprovalRequiredError(
        'Promotion requires an approval token or approved HITL outcome.'
    )


def _probe_schema_for_revalidation(
    dst_backend: Any,  # noqa: ANN401
    table: Table,
    fallback: Mapping[str, Any] | None,
) -> SchemaSpec | Mapping[str, Any] | None:
    supported, schema = _probe_table_schema(dst_backend, table)
    if supported:
        return schema
    return fallback


def revalidate_before_promotion(  # noqa: PLR0913
    envelope: StagedApprovalEnvelope,
    *,
    dst_backend: Any,  # noqa: ANN401
    sql: str,
    target: Table,
    mode: modes.Replace,
    policy: ApprovalPolicy | None = None,
    approval_outcome: ApprovalOutcome | Mapping[str, Any] | None = None,
    approval_token: ApprovalTokenInput = None,
    params: Mapping[str, Any] | None = None,
    schema_contract: SchemaContract | None = None,
    context: Mapping[str, Any] | None = None,
    expected_task_id: str | None = None,
    source_freshness: Mapping[str, Any] | None = None,
    bytes_billed: int | None = None,
    estimated_cost_usd: float | None = None,
    extra_evaluators: Sequence[ExtraEvaluator] = (),
    secret_key: bytes | None = None,
    now: datetime | None = None,
    source_conn: str | None = None,
    routing_decision: Any = None,  # noqa: ANN401
    definition: Any = None,  # noqa: ANN401
) -> tuple[ExecutionPlanFingerprint, ApprovalVerification | None]:
    """Re-probe live target/candidate state and verify plan and approval before commit."""
    eff_policy = policy if policy is not None else envelope.policy
    candidate = envelope.build_candidate_table()
    default_project = envelope.candidate_project or target.project
    live_snapshot = dict(dst_backend.capture_target_snapshot(target))
    live_target_rows = _probe_table_row_count(
        dst_backend,
        target,
        envelope.dialect,
        live_snapshot,
        default_project=default_project,
    )
    live_target_schema = _probe_schema_for_revalidation(
        dst_backend, target, envelope.target_schema_dict
    )
    probed_cand_rows = _probe_table_row_count(
        dst_backend,
        candidate,
        envelope.dialect,
        default_project=default_project,
    )
    live_cand_rows = (
        probed_cand_rows if probed_cand_rows is not None else envelope.candidate_rows
    )
    live_cand_schema = _probe_schema_for_revalidation(
        dst_backend, candidate, envelope.candidate_schema_dict
    )
    eff_bytes = bytes_billed if bytes_billed is not None else envelope.bytes_processed

    live_plan = compute_staged_materialization_fingerprint(
        sql=sql,
        params=params,
        target=target,
        candidate=candidate,
        source_conn=source_conn,
        dialect=envelope.dialect,
        strategy=envelope.strategy,
        write_mode=mode,
        approval_policy=eff_policy,
        target_schema=live_target_schema,
        candidate_schema=live_cand_schema,
        schema_contract=schema_contract,
        staged_rows=live_cand_rows,
        target_rows=live_target_rows,
        target_snapshot_before=live_snapshot,
        matched_cols=envelope.matched_cols,
        bytes_processed=eff_bytes,
        routing_decision=routing_decision,
        definition=definition,
    )
    comparison = compare_plan_fingerprints(envelope.plan_fingerprint, live_plan)
    if not comparison.matched:
        raise StaleApprovalError(
            ApprovalVerification(
                status=ApprovalStatus.STALE_PLAN,
                valid=False,
                token_id='',
                comparison=comparison,
                reason=comparison.reason,
            )
        )

    live_signals = MaterializationRiskSignals(
        target_table=envelope.target_table,
        candidate_table=envelope.candidate_table,
        dialect=envelope.dialect,
        target_rows=live_target_rows,
        candidate_rows=live_cand_rows,
        bytes_billed=eff_bytes,
        estimated_cost_usd=estimated_cost_usd,
        target_schema=live_target_schema,
        candidate_schema=live_cand_schema,
    )
    live_assessment = evaluate_approval_policy(
        eff_policy, live_signals, extra_evaluators=extra_evaluators
    )
    if not envelope.requires_approval and not live_assessment.requires_approval:
        return live_plan, None

    if eff_policy.require_hmac and not secret_key:
        raise ApprovalConfigurationError(
            'HMAC approval authentication is required by policy, but secret_key is missing.'
        )
    raw_token = _extract_token_for_revalidation(
        approval_token, approval_outcome, live_plan, context
    )
    eff_freshness = (
        _normalize_freshness(source_freshness)
        if source_freshness is not None
        else dict(envelope.source_freshness)
    )
    verification = verify_staged_approval(
        StagedValidationConfig(
            plan_fingerprint=live_plan,
            approval_token=raw_token,
            approval_secret_key=secret_key,
            approval_now=now,
            require_approval_run_binding=eff_policy.require_run_binding,
        ),
        context=context,
        expected_task_id=expected_task_id,
        source_freshness=eff_freshness,
        require_expiry=eff_policy.require_expiry,
    )
    if verification is None:
        raise ApprovalRequiredError('Promotion requires a verified approval token.')
    return live_plan, verification


def promote_staged_materialization(  # noqa: PLR0913
    envelope: StagedApprovalEnvelope,
    *,
    dst_backend: Any,  # noqa: ANN401
    sql: str,
    target: Table,
    mode: modes.Replace,
    policy: ApprovalPolicy | None = None,
    approval_outcome: ApprovalOutcome | Mapping[str, Any] | None = None,
    approval_token: ApprovalTokenInput = None,
    params: Mapping[str, Any] | None = None,
    schema_contract: SchemaContract | None = None,
    post_publish_checks: Sequence[StagedCheck] = (),
    context: Mapping[str, Any] | None = None,
    expected_task_id: str | None = None,
    source_freshness: Mapping[str, Any] | None = None,
    bytes_billed: int | None = None,
    estimated_cost_usd: float | None = None,
    extra_evaluators: Sequence[ExtraEvaluator] = (),
    secret_key: bytes | None = None,
    now: datetime | None = None,
    source_conn: str | None = None,
    routing_decision: Any = None,  # noqa: ANN401
    definition: Any = None,  # noqa: ANN401
    operator_template_vars: Mapping[str, Any] | None = None,
    jinja_env: object = None,
    cleanup_after_promote: bool = True,
    cleanup_on_failure: bool = False,
    log: Any = None,  # noqa: ANN401
) -> StagedPublishResult:
    """Revalidate plan and approval, then promote the persistent staging candidate."""
    t0 = time.monotonic()
    _, verification = revalidate_before_promotion(
        envelope,
        dst_backend=dst_backend,
        sql=sql,
        target=target,
        mode=mode,
        policy=policy,
        approval_outcome=approval_outcome,
        approval_token=approval_token,
        params=params,
        schema_contract=schema_contract,
        context=context,
        expected_task_id=expected_task_id,
        source_freshness=source_freshness,
        bytes_billed=bytes_billed,
        estimated_cost_usd=estimated_cost_usd,
        extra_evaluators=extra_evaluators,
        secret_key=secret_key,
        now=now,
        source_conn=source_conn,
        routing_decision=routing_decision,
        definition=definition,
    )
    candidate = envelope.build_candidate_table()
    promoted = False
    cleaned_up = False
    try:
        rows_loaded, promo_bytes = _promote_candidate(
            dst_backend,
            candidate,
            target,
            dialect=envelope.dialect,
            mode=mode,
            strategy=envelope.strategy,
            cols=envelope.matched_cols,
            staged_rows=envelope.candidate_rows,
            snapshot_before=envelope.target_snapshot_before,
            expected_oid=envelope.target_snapshot_before.get('oid'),
        )
        promoted = True
    except Exception:
        if cleanup_on_failure:
            cleanup_staged_candidate(dst_backend, candidate, target=target, log=log)
        raise

    if cleanup_after_promote:
        if envelope.strategy == 'swap':
            cleaned_up = True
        else:
            cleaned_up = cleanup_staged_candidate(
                dst_backend, candidate, target=target, log=log
            )

    total_bytes = envelope.bytes_processed
    if promo_bytes is not None:
        total_bytes = (total_bytes or 0) + promo_bytes
    summary = modes.OperationSummary(
        operation_type='staged_replace',
        rows_extracted=envelope.candidate_rows,
        rows_loaded=rows_loaded,
        duration_seconds=time.monotonic() - t0,
        format_used='sql',
        validation_warnings=(),
        bytes_processed=total_bytes,
    )
    base_result = StagedPublishResult(
        target_table=envelope.target_table,
        candidate_table=envelope.candidate_table,
        attempt=envelope.attempt,
        strategy=envelope.strategy,
        promoted=promoted,
        cleaned_up=cleaned_up,
        summary=summary,
        pre_publish_results=(),
        post_publish_results=(),
        approval_verification=verification,
        target_snapshot_before=dict(envelope.target_snapshot_before),
    )
    if not post_publish_checks:
        return base_result
    run_ctx = _CheckRunContext(
        dst_backend=dst_backend,
        target=target,
        candidate=candidate,
        dialect=envelope.dialect,
        default_project=envelope.candidate_project or target.project,
        context=context,
        operator_template_vars=operator_template_vars,
        jinja_env=jinja_env,
        deadline=None,
        candidate_label=envelope.candidate_table,
        target_label=envelope.target_table,
    )
    return _finalize_post_publish(
        post_publish_checks,
        run_ctx=run_ctx,
        base_result=base_result,
    )


# ---------------------------------------------------------------------------
# Lazy Airflow 3 HITL provider loader & operators
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class AirflowHITLOperators:
    """Lazily imported Airflow 3 HITL operator and exception classes."""

    approval_operator: type[Any]
    hitl_operator: type[Any]
    reject_exception: type[BaseException]
    timeout_error: type[BaseException]


def load_airflow_hitl_operators() -> AirflowHITLOperators:
    """Lazily load ``ApprovalOperator`` and HITL exceptions from standard provider."""
    try:
        from airflow.providers.standard.operators import hitl  # noqa: PLC0415

        approval_cls = hitl.ApprovalOperator
        hitl_cls = hitl.HITLOperator
        reject_exc = getattr(hitl, 'HITLRejectException', None)
        timeout_exc = getattr(hitl, 'HITLTimeoutError', None)
        if reject_exc is None or timeout_exc is None:
            from airflow.providers.standard import (  # noqa: PLC0415
                exceptions as std_exc,
            )

            reject_exc = reject_exc or std_exc.HITLRejectException
            timeout_exc = timeout_exc or std_exc.HITLTimeoutError
    except (ModuleNotFoundError, ImportError, AttributeError) as exc:
        raise HITLUnavailableError(detail=str(exc)) from exc
    return AirflowHITLOperators(
        approval_operator=approval_cls,
        hitl_operator=hitl_cls,
        reject_exception=reject_exc,
        timeout_error=timeout_exc,
    )


def _extract_approver(raw_user: object) -> str | None:
    if raw_user is None:
        return None
    if isinstance(raw_user, str):
        return _scrub_text(raw_user)
    if isinstance(raw_user, Mapping):
        for key in ('name', 'username', 'id', 'email'):
            val = raw_user.get(key)
            if val is not None:
                return _scrub_text(str(val))
        return _scrub_text(str(dict(raw_user)))
    for attr in ('name', 'username', 'id', 'email'):
        val = getattr(raw_user, attr, None)
        if val is not None:
            return _scrub_text(str(val))
    return _scrub_text(str(raw_user))


def _format_responded_at(raw_ts: object) -> str | None:
    if raw_ts is None:
        return None
    if isinstance(raw_ts, datetime):
        return _format_utc_iso(raw_ts)
    return _scrub_text(str(raw_ts))


def _resolve_envelope_from_source(
    source: (
        StagedApprovalEnvelope
        | Mapping[str, Any]
        | Callable[[Mapping[str, Any]], StagedApprovalEnvelope | Mapping[str, Any]]
        | None
    ),
    prepare_task_id: str | None,
    context: Mapping[str, Any],
) -> StagedApprovalEnvelope | None:
    raw: object
    if source is not None:
        raw = source(context) if callable(source) else source
    elif prepare_task_id is not None:
        ti = context.get('ti') or context.get('task_instance')
        if ti is None or not callable(getattr(ti, 'xcom_pull', None)):
            return None
        raw = ti.xcom_pull(task_ids=prepare_task_id)
    else:
        return None
    if raw is None:
        return None
    if isinstance(raw, StagedApprovalEnvelope):
        return raw
    return StagedApprovalEnvelope.from_dict(raw)


def _resolve_outcome_from_source(
    source: ApprovalOutcome | Mapping[str, Any] | None,
    approve_task_id: str | None,
    context: Mapping[str, Any],
) -> ApprovalOutcome | None:
    raw: object = source
    if raw is None and approve_task_id is not None:
        ti = context.get('ti') or context.get('task_instance')
        if ti is not None and callable(getattr(ti, 'xcom_pull', None)):
            raw = ti.xcom_pull(task_ids=approve_task_id)
    if raw is None:
        return None
    if isinstance(raw, ApprovalOutcome):
        return raw
    return ApprovalOutcome.from_dict(raw)


def _validate_hitl_init_kwargs(kwargs: Mapping[str, Any]) -> None:
    for forbidden in ('options', 'multiple'):
        if forbidden in kwargs:
            raise ApprovalConfigurationError(
                f'Passing {forbidden!r} to SQLHITLApprovalOperator is not allowed.'
            )
    defaults = kwargs.get('defaults')
    if defaults == _APPROVE_OPTION or (
        isinstance(defaults, Sequence)
        and not isinstance(defaults, (str, bytes))
        and _APPROVE_OPTION in defaults
    ):
        raise ApprovalConfigurationError(
            "Defaulting HITL approval to 'Approve' is forbidden; fail closed instead."
        )


def _supported_init_params(ops: AirflowHITLOperators) -> frozenset[str]:
    names: set[str] = set()
    for cls in (ops.approval_operator, ops.hitl_operator):
        try:
            sig = inspect.signature(cls.__init__)
        except (TypeError, ValueError):
            continue
        names.update(sig.parameters)
    return frozenset(names)


def _apply_hitl_timeout_kwarg(
    call_kw: dict[str, Any],
    supported: frozenset[str],
    policy: ApprovalPolicy | None,
    response_timeout: timedelta | None,
) -> None:
    eff_timeout = response_timeout
    if (
        eff_timeout is None
        and policy is not None
        and policy.response_timeout_seconds is not None
    ):
        eff_timeout = timedelta(seconds=policy.response_timeout_seconds)
    if eff_timeout is None:
        return
    if 'response_timeout' in supported:
        call_kw['response_timeout'] = eff_timeout
    elif 'execution_timeout' not in call_kw:
        call_kw['execution_timeout'] = eff_timeout


def _build_super_hitl_kwargs(  # noqa: PLR0913
    ops: AirflowHITLOperators,
    *,
    task_id: str,
    subject: str,
    body: str | None,
    policy: ApprovalPolicy | None,
    assigned_users: Any,  # noqa: ANN401
    notifiers: Any,  # noqa: ANN401
    ignore_downstream_trigger_rules: bool,
    fail_on_reject: bool,
    response_timeout: timedelta | None,
    extra_kwargs: dict[str, Any],
) -> dict[str, Any]:
    supported = _supported_init_params(ops)
    call_kw: dict[str, Any] = dict(extra_kwargs)
    call_kw['task_id'] = task_id
    call_kw['subject'] = _scrub_text(subject)
    if body is not None:
        call_kw['body'] = _scrub_text(body)
    if (
        policy is not None
        and policy.timeout_action == 'reject'
        and 'defaults' not in call_kw
        and 'defaults' in supported
    ):
        call_kw['defaults'] = [_REJECT_OPTION]
    optional_pairs = (
        ('ignore_downstream_trigger_rules', ignore_downstream_trigger_rules),
        ('fail_on_reject', fail_on_reject),
    )
    call_kw.update({key: val for key, val in optional_pairs if key in supported})
    call_kw.update({
        key: val
        for key, val in (('assigned_users', assigned_users), ('notifiers', notifiers))
        if val is not None and key in supported
    })
    _apply_hitl_timeout_kwarg(call_kw, supported, policy, response_timeout)
    return call_kw


def _hitl_init(  # noqa: PLR0913
    self: _SQLHITLApprovalMixin,
    *,
    task_id: str,
    prepare_task_id: str | None = None,
    promote_task_id: str | None = None,
    envelope: (
        StagedApprovalEnvelope
        | Mapping[str, Any]
        | Callable[[Mapping[str, Any]], StagedApprovalEnvelope | Mapping[str, Any]]
        | None
    ) = None,
    policy: ApprovalPolicy | None = None,
    subject: str = _DEFAULT_SUBJECT,
    body: str | None = None,
    secret_key: bytes | None = None,
    secret_key_env: str | None = None,
    secret_key_provider: Callable[[], bytes | str | None] | None = None,
    assigned_users: Any = None,  # noqa: ANN401
    notifiers: Any = None,  # noqa: ANN401
    ignore_downstream_trigger_rules: bool = False,
    fail_on_reject: bool | None = None,
    response_timeout: timedelta | None = None,
    **kwargs: Any,  # noqa: ANN401
) -> None:
    _validate_hitl_init_kwargs(kwargs)
    ops = load_airflow_hitl_operators()
    eff_fail_on_reject = (
        fail_on_reject
        if fail_on_reject is not None
        else (policy.fail_on_reject if policy is not None else False)
    )
    call_kw = _build_super_hitl_kwargs(
        ops,
        task_id=task_id,
        subject=subject,
        body=body,
        policy=policy,
        assigned_users=assigned_users,
        notifiers=notifiers,
        ignore_downstream_trigger_rules=ignore_downstream_trigger_rules,
        fail_on_reject=eff_fail_on_reject,
        response_timeout=response_timeout,
        extra_kwargs=kwargs,
    )
    ops.approval_operator.__init__(self, **call_kw)
    self._airsql_prepare_task_id = prepare_task_id
    self._airsql_promote_task_id = promote_task_id
    self._airsql_envelope = envelope
    self._airsql_policy = policy
    self._airsql_secret_key = secret_key
    self._airsql_secret_key_env = secret_key_env
    self._airsql_secret_key_provider = secret_key_provider
    self._airsql_fail_on_reject = eff_fail_on_reject
    self._airsql_hitl_ops = ops


class _SQLHITLApprovalMixin:
    """AirSQL wrapper mixin over Airflow 3's native ``ApprovalOperator``."""

    _airsql_prepare_task_id: str | None
    _airsql_promote_task_id: str | None
    _airsql_envelope: Any
    _airsql_policy: ApprovalPolicy | None
    _airsql_secret_key: bytes | None
    _airsql_secret_key_env: str | None
    _airsql_secret_key_provider: Callable[[], bytes | str | None] | None
    _airsql_fail_on_reject: bool
    _airsql_hitl_ops: AirflowHITLOperators
    task_id: str
    subject: str
    body: str | None

    def _resolve_envelope(self, context: Mapping[str, Any]) -> StagedApprovalEnvelope:
        env = _resolve_envelope_from_source(
            self._airsql_envelope, self._airsql_prepare_task_id, context
        )
        if env is None:
            raise ApprovalConfigurationError(
                'SQLHITLApprovalOperator could not resolve a StagedApprovalEnvelope.'
            )
        return env

    def execute(self, context: Mapping[str, Any]) -> Any:  # noqa: ANN401
        """Skip pausing when not required; otherwise delegate to ``ApprovalOperator``."""
        envelope = self._resolve_envelope(context)
        if not envelope.requires_approval:
            return ApprovalOutcome(
                decision=ApprovalDecision.NOT_REQUIRED,
                requires_approval=False,
                plan_digest=envelope.plan_fingerprint.digest,
            ).to_dict()
        self.subject = envelope.redacted_plan.render_subject()
        self.body = envelope.redacted_plan.render_markdown()
        return self._airsql_hitl_ops.approval_operator.execute(self, context)

    def _handle_approve_event(
        self,
        *,
        envelope: StagedApprovalEnvelope,
        policy: ApprovalPolicy,
        context: Mapping[str, Any],
        approved_by: str | None,
        responded_at: str | None,
        issued_at: datetime | None = None,
    ) -> dict[str, Any]:
        secret_key = resolve_approval_secret_key(
            secret_key=self._airsql_secret_key,
            secret_key_env=self._airsql_secret_key_env,
            secret_key_provider=self._airsql_secret_key_provider,
            require_hmac=policy.require_hmac,
        )
        target_task = self._airsql_promote_task_id or self.task_id
        run_identity = _reconstruct_run_identity(
            context,
            expected_task_id=target_task,
            source_freshness=envelope.source_freshness,
        )
        token = issue_hitl_approval_token(
            envelope.plan_fingerprint,
            approved_by=approved_by,
            reason='approved_by_human',
            run_identity=run_identity,
            issued_at=issued_at,
            ttl_seconds=policy.approval_ttl_seconds,
            secret_key=secret_key,
            require_hmac=policy.require_hmac,
        )
        return ApprovalOutcome(
            decision=ApprovalDecision.APPROVED,
            requires_approval=True,
            plan_digest=envelope.plan_fingerprint.digest,
            token=token,
            approved_by=approved_by,
            responded_at_iso=responded_at,
            reason='approved_by_human',
            run_identity=run_identity,
        ).to_dict()

    def execute_complete(
        self,
        context: Mapping[str, Any],
        event: dict[str, Any],
    ) -> Any:  # noqa: ANN401
        """Mint a bound approval token on Approve; never mint on Reject or Timeout."""
        ret = self._airsql_hitl_ops.approval_operator.execute_complete(
            self, context=context, event=event
        )
        chosen_options = ret.get('chosen_options') if isinstance(ret, Mapping) else None
        chosen = chosen_options[0] if chosen_options else None
        approved_by = _extract_approver(
            ret.get('responded_by_user') if isinstance(ret, Mapping) else None
        )
        raw_responded_at = ret.get('responded_at') if isinstance(ret, Mapping) else None
        responded_at = _format_responded_at(raw_responded_at)
        issued_at = raw_responded_at if isinstance(raw_responded_at, datetime) else None
        envelope = self._resolve_envelope(context)
        policy = self._airsql_policy or envelope.policy
        if chosen == _REJECT_OPTION:
            if self._airsql_fail_on_reject:
                raise self._airsql_hitl_ops.reject_exception('Receive "Reject"')
            return ApprovalOutcome(
                decision=ApprovalDecision.REJECTED,
                requires_approval=True,
                plan_digest=envelope.plan_fingerprint.digest,
                approved_by=approved_by,
                responded_at_iso=responded_at,
                reason='rejected_by_human',
            ).to_dict()
        if chosen == _APPROVE_OPTION:
            return self._handle_approve_event(
                envelope=envelope,
                policy=policy,
                context=context,
                approved_by=approved_by,
                responded_at=responded_at,
                issued_at=issued_at,
            )
        raise ApprovalError(f'Unexpected HITL approval option: {chosen!r}')


def _get_hitl_subclass() -> type[Any]:
    ops = load_airflow_hitl_operators()
    base_cls = ops.approval_operator
    cached = _HITL_SUBCLASS_CACHE.get(base_cls)
    if cached is not None:
        return cached
    namespace: dict[str, Any] = {
        '__module__': __name__,
        '__init__': _hitl_init,
        'execute': _SQLHITLApprovalMixin.execute,
        'execute_complete': _SQLHITLApprovalMixin.execute_complete,
        '_resolve_envelope': _SQLHITLApprovalMixin._resolve_envelope,
        '_handle_approve_event': _SQLHITLApprovalMixin._handle_approve_event,
    }
    subclass = type(
        'SQLHITLApprovalOperator',
        (base_cls, _SQLHITLApprovalMixin),
        namespace,
    )
    _HITL_SUBCLASS_CACHE[base_cls] = subclass
    return subclass


class _LazyHITLMeta(type):
    def __call__(cls, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        del cls
        subclass = _get_hitl_subclass()
        return subclass(*args, **kwargs)

    def __instancecheck__(cls, instance: object) -> bool:
        del cls
        return isinstance(instance, _SQLHITLApprovalMixin)

    def __subclasscheck__(cls, subclass: type[Any]) -> bool:
        del cls
        return issubclass(subclass, _SQLHITLApprovalMixin)


class SQLHITLApprovalOperator(metaclass=_LazyHITLMeta):
    """Lazy native subclass of Airflow 3's ``ApprovalOperator``."""

    __module__ = __name__


class SQLStagedPrepareOperator(BaseOperator):
    """Materialize into a persistent staging candidate without destination outlets."""

    template_fields: Collection[str] = ('sql',)

    def __init__(  # noqa: PLR0913
        self,
        *,
        task_id: str,
        sql: str,
        target: Table,
        mode: modes.Replace | None = None,
        policy: ApprovalPolicy | None = None,
        params: Mapping[str, Any] | None = None,
        schema_contract: SchemaContract | None = None,
        pre_publish_checks: Sequence[StagedCheck] = (),
        staging_schema: str | None = None,
        staging_dataset: str | None = None,
        publication_strategy: modes.PublicationStrategy = 'auto',
        validation_timeout: float | None = None,
        cleanup_on_failure: bool = True,
        bytes_billed: int | None = None,
        estimated_cost_usd: float | None = None,
        source_freshness: SourceFreshnessInput = None,
        extra_evaluators: Sequence[ExtraEvaluator] = (),
        source_conn: str | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        kwargs.pop('outlets', None)
        super().__init__(task_id=task_id, outlets=[], **kwargs)
        self.sql = sql
        self.target = target
        self.mode = mode if mode is not None else modes.Replace()
        self.policy = policy if policy is not None else ApprovalPolicy()
        self.query_params = dict(params) if params is not None else None
        self.schema_contract = schema_contract
        self.pre_publish_checks = tuple(pre_publish_checks)
        self.staging_schema = staging_schema
        self.staging_dataset = staging_dataset
        self.publication_strategy = publication_strategy
        self.validation_timeout = validation_timeout
        self.cleanup_on_failure = cleanup_on_failure
        self.bytes_billed = bytes_billed
        self.estimated_cost_usd = estimated_cost_usd
        self.source_freshness: SourceFreshnessInput = (
            source_freshness
            if source_freshness is None or callable(source_freshness)
            else dict(source_freshness)
        )
        self.extra_evaluators = tuple(extra_evaluators)
        self.source_conn = source_conn

    def execute(self, context: Mapping[str, Any]) -> dict[str, Any]:
        """Run ``prepare_staged_materialization`` and return XCom-safe envelope."""
        from airsql.backends import resolve_backend  # noqa: PLC0415

        dst_backend = resolve_backend(self.target.conn_id)
        envelope = prepare_staged_materialization(
            dst_backend=dst_backend,
            sql=self.sql,
            target=self.target,
            mode=self.mode,
            policy=self.policy,
            context=context,
            task_id=self.task_id,
            params=self.query_params,
            schema_contract=self.schema_contract,
            pre_publish_checks=self.pre_publish_checks,
            staging_schema=self.staging_schema,
            staging_dataset=self.staging_dataset,
            publication_strategy=self.publication_strategy,
            validation_timeout=self.validation_timeout,
            cleanup_on_failure=self.cleanup_on_failure,
            bytes_billed=self.bytes_billed,
            estimated_cost_usd=self.estimated_cost_usd,
            source_freshness=_resolve_source_freshness(self.source_freshness, context),
            extra_evaluators=self.extra_evaluators,
            source_conn=self.source_conn,
            log=self.log,
        )
        return envelope.to_dict()


class SQLStagedPromoteOperator(BaseOperator):
    """Revalidate approval and promote a persistent candidate to the target table."""

    template_fields: Collection[str] = ('sql',)

    def __init__(  # noqa: PLR0913
        self,
        *,
        task_id: str,
        sql: str,
        target: Table,
        mode: modes.Replace | None = None,
        policy: ApprovalPolicy | None = None,
        prepare_task_id: str | None = None,
        approve_task_id: str | None = None,
        envelope: StagedApprovalEnvelope | Mapping[str, Any] | None = None,
        approval_outcome: ApprovalOutcome | Mapping[str, Any] | None = None,
        approval_token: ApprovalTokenInput = None,
        secret_key: bytes | None = None,
        secret_key_env: str | None = None,
        secret_key_provider: Callable[[], bytes | str | None] | None = None,
        params: Mapping[str, Any] | None = None,
        schema_contract: SchemaContract | None = None,
        post_publish_checks: Sequence[StagedCheck] = (),
        bytes_billed: int | None = None,
        estimated_cost_usd: float | None = None,
        source_freshness: SourceFreshnessInput = None,
        extra_evaluators: Sequence[ExtraEvaluator] = (),
        source_conn: str | None = None,
        cleanup_after_promote: bool = True,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        user_outlets = kwargs.get('outlets')
        user_supplied = user_outlets is not None
        auto_outlets = [target.as_asset()] if not user_supplied else []
        if not user_supplied:
            kwargs['outlets'] = list(auto_outlets)
        super().__init__(task_id=task_id, **kwargs)
        init_auto_outlets(self, auto_outlets, user_supplied=user_supplied)
        self.sql = sql
        self.target = target
        self.mode = mode if mode is not None else modes.Replace()
        self.policy = policy
        self.prepare_task_id = prepare_task_id
        self.approve_task_id = approve_task_id
        self._envelope = envelope
        self._approval_outcome = approval_outcome
        self.approval_token = approval_token
        self._secret_key = secret_key
        self._secret_key_env = secret_key_env
        self._secret_key_provider = secret_key_provider
        self.query_params = dict(params) if params is not None else None
        self.schema_contract = schema_contract
        self.post_publish_checks = tuple(post_publish_checks)
        self.bytes_billed = bytes_billed
        self.estimated_cost_usd = estimated_cost_usd
        self.source_freshness: SourceFreshnessInput = (
            source_freshness
            if source_freshness is None or callable(source_freshness)
            else dict(source_freshness)
        )
        self.extra_evaluators = tuple(extra_evaluators)
        self.source_conn = source_conn
        self.cleanup_after_promote = cleanup_after_promote
        self._promoted_successfully = False

    def execute(self, context: Mapping[str, Any]) -> dict[str, Any]:
        """Suppress outlets until promotion succeeds, then publish write metrics."""
        from airsql.backends import resolve_backend  # noqa: PLC0415

        self._promoted_successfully = False
        target_assets = [self.target.as_asset()]
        suppress_auto_outlets(self, target_assets)

        envelope = _resolve_envelope_from_source(
            self._envelope, self.prepare_task_id, context
        )
        if envelope is None:
            raise ApprovalConfigurationError(
                'SQLStagedPromoteOperator could not resolve a StagedApprovalEnvelope.'
            )
        outcome = _resolve_outcome_from_source(
            self._approval_outcome, self.approve_task_id, context
        )
        # Defer mandatory HMAC key enforcement to revalidate_before_promotion so
        # non-triggered runs succeed while triggered runs fail closed under the
        # trusted operator policy.
        secret_key = resolve_approval_secret_key(
            secret_key=self._secret_key,
            secret_key_env=self._secret_key_env,
            secret_key_provider=self._secret_key_provider,
            require_hmac=False,
        )
        dst_backend = resolve_backend(self.target.conn_id)
        result = promote_staged_materialization(
            envelope,
            dst_backend=dst_backend,
            sql=self.sql,
            target=self.target,
            mode=self.mode,
            policy=self.policy,
            approval_outcome=outcome,
            approval_token=self.approval_token,
            params=self.query_params,
            schema_contract=self.schema_contract,
            post_publish_checks=self.post_publish_checks,
            context=context,
            expected_task_id=self.task_id,
            source_freshness=_resolve_source_freshness(self.source_freshness, context),
            bytes_billed=self.bytes_billed,
            estimated_cost_usd=self.estimated_cost_usd,
            extra_evaluators=self.extra_evaluators,
            secret_key=secret_key,
            source_conn=self.source_conn,
            cleanup_after_promote=self.cleanup_after_promote,
            cleanup_on_failure=False,
            log=self.log,
        )
        self._promoted_successfully = result.promoted
        if result.promoted:
            publish_write_metrics(
                self,
                context,
                summary=result.summary,
                target_assets=target_assets,
            )
        return result.to_dict()

    def get_openlineage_facets_on_start(self) -> None:
        """Never announce destination output lineage before promotion completes."""
        return

    def get_openlineage_facets_on_complete(
        self,
        task_instance: Any = None,  # noqa: ANN401, ARG002
    ) -> object | None:
        """Emit OpenLineage output facets only after verified promotion."""
        if not self._promoted_successfully:
            return None
        return build_openlineage_facets(inputs=(), outputs=(self.target.as_asset(),))


class SQLStagedCleanupOperator(BaseOperator):
    """Teardown operator that idempotently drops a persistent staging candidate."""

    def __init__(
        self,
        *,
        task_id: str,
        target: Table,
        prepare_task_id: str | None = None,
        envelope: StagedApprovalEnvelope | Mapping[str, Any] | None = None,
        trigger_rule: str | TriggerRule = TriggerRule.ALL_DONE,
        **kwargs: Any,  # noqa: ANN401
    ) -> None:
        kwargs.pop('outlets', None)
        super().__init__(
            task_id=task_id,
            outlets=[],
            trigger_rule=trigger_rule,
            **kwargs,
        )
        self.target = target
        self.prepare_task_id = prepare_task_id
        self._envelope = envelope

    def execute(self, context: Mapping[str, Any]) -> dict[str, Any]:
        """Drop the staged candidate if present; skip cleanly when absent."""
        from airsql.backends import resolve_backend  # noqa: PLC0415

        envelope = _resolve_envelope_from_source(
            self._envelope, self.prepare_task_id, context
        )
        if envelope is None:
            return {'cleaned_up': False, 'skipped': True}
        candidate = envelope.build_candidate_table()
        dst_backend = resolve_backend(candidate.conn_id)
        cleaned = cleanup_staged_candidate(
            dst_backend, candidate, target=self.target, log=self.log
        )
        return {'cleaned_up': cleaned, 'skipped': False}


# ---------------------------------------------------------------------------
# Task graph builder
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HITLMaterializationTasks:
    """Four-task prepare -> approve -> promote -> cleanup DAG subgraph."""

    prepare: SQLStagedPrepareOperator
    approve: Any
    promote: SQLStagedPromoteOperator
    cleanup: SQLStagedCleanupOperator


def build_hitl_materialization_tasks(  # noqa: PLR0913
    *,
    task_id_prefix: str,
    sql: str,
    target: Table,
    mode: modes.Replace | None = None,
    policy: ApprovalPolicy | None = None,
    params: Mapping[str, Any] | None = None,
    schema_contract: SchemaContract | None = None,
    pre_publish_checks: Sequence[StagedCheck] = (),
    post_publish_checks: Sequence[StagedCheck] = (),
    staging_schema: str | None = None,
    staging_dataset: str | None = None,
    publication_strategy: modes.PublicationStrategy = 'auto',
    validation_timeout: float | None = None,
    secret_key: bytes | None = None,
    secret_key_env: str | None = None,
    secret_key_provider: Callable[[], bytes | str | None] | None = None,
    assigned_users: Any = None,  # noqa: ANN401
    notifiers: Any = None,  # noqa: ANN401
    dag: DAG | None = None,
    task_group: TaskGroup | None = None,
    source_freshness: SourceFreshnessInput = None,
    extra_evaluators: Sequence[ExtraEvaluator] = (),
    source_conn: str | None = None,
) -> HITLMaterializationTasks:
    """Build and wire ``prepare >> approve >> promote`` with teardown ``cleanup``."""
    eff_mode = mode if mode is not None else modes.Replace()
    eff_policy = policy if policy is not None else ApprovalPolicy()
    common_kw: dict[str, Any] = {}
    if dag is not None:
        common_kw['dag'] = dag
    if task_group is not None:
        common_kw['task_group'] = task_group

    prepare_id = f'{task_id_prefix}_prepare'
    approve_id = f'{task_id_prefix}_approve'
    promote_id = f'{task_id_prefix}_promote'
    cleanup_id = f'{task_id_prefix}_cleanup'

    prepare = SQLStagedPrepareOperator(
        task_id=prepare_id,
        sql=sql,
        target=target,
        mode=eff_mode,
        policy=eff_policy,
        params=params,
        schema_contract=schema_contract,
        pre_publish_checks=pre_publish_checks,
        staging_schema=staging_schema,
        staging_dataset=staging_dataset,
        publication_strategy=publication_strategy,
        validation_timeout=validation_timeout,
        source_freshness=source_freshness,
        extra_evaluators=extra_evaluators,
        source_conn=source_conn,
        **common_kw,
    )
    approve = SQLHITLApprovalOperator(
        task_id=approve_id,
        prepare_task_id=prepare.task_id,
        promote_task_id=promote_id,
        policy=eff_policy,
        secret_key=secret_key,
        secret_key_env=secret_key_env,
        secret_key_provider=secret_key_provider,
        assigned_users=assigned_users,
        notifiers=notifiers,
        **common_kw,
    )
    promote = SQLStagedPromoteOperator(
        task_id=promote_id,
        sql=sql,
        target=target,
        mode=eff_mode,
        policy=eff_policy,
        prepare_task_id=prepare.task_id,
        approve_task_id=approve.task_id,
        secret_key=secret_key,
        secret_key_env=secret_key_env,
        secret_key_provider=secret_key_provider,
        params=params,
        schema_contract=schema_contract,
        post_publish_checks=post_publish_checks,
        source_freshness=source_freshness,
        extra_evaluators=extra_evaluators,
        source_conn=source_conn,
        **common_kw,
    )
    approve._airsql_promote_task_id = promote.task_id
    cleanup = SQLStagedCleanupOperator(
        task_id=cleanup_id,
        target=target,
        prepare_task_id=prepare.task_id,
        **common_kw,
    )
    prepare >> approve >> promote
    approve >> cleanup
    promote >> cleanup
    as_teardown = getattr(cleanup, 'as_teardown', None)
    if callable(as_teardown):
        as_teardown(setups=prepare)
    return HITLMaterializationTasks(
        prepare=prepare,
        approve=approve,
        promote=promote,
        cleanup=cleanup,
    )


__all__ = [
    'DESTRUCTIVE_SCHEMA_CHANGE_KINDS',
    'AirflowHITLOperators',
    'ApprovalConfigurationError',
    'ApprovalDecision',
    'ApprovalError',
    'ApprovalOutcome',
    'ApprovalPolicy',
    'ApprovalRejectedError',
    'ApprovalRequiredError',
    'ApprovalTimeoutError',
    'ApprovalTrigger',
    'ApprovalTriggerKind',
    'ExtraEvaluator',
    'HITLMaterializationTasks',
    'HITLUnavailableError',
    'MaterializationRiskSignals',
    'RedactedApprovalPlan',
    'RiskAssessment',
    'SQLHITLApprovalOperator',
    'SQLStagedCleanupOperator',
    'SQLStagedPrepareOperator',
    'SQLStagedPromoteOperator',
    'StagedApprovalEnvelope',
    'approval_token_from_hitl_outcome',
    'build_hitl_materialization_tasks',
    'build_redacted_plan',
    'build_staged_validation_config_for_approval',
    'cleanup_staged_candidate',
    'compute_staged_materialization_fingerprint',
    'evaluate_approval_policy',
    'issue_hitl_approval_token',
    'load_airflow_hitl_operators',
    'prepare_staged_materialization',
    'promote_staged_materialization',
    'render_approval_markdown',
    'resolve_approval_secret_key',
    'revalidate_before_promotion',
]
