"""Staged candidate validation and guarded publication for Replace operations."""

from __future__ import annotations

import concurrent.futures
import contextlib
import hashlib
import inspect
import logging
import math
import re
import secrets
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from airsql import modes
from airsql._assets import redact_secret_text
from airsql._recovery import extract_task_identity
from airsql.file import resolve_sql_path
from airsql.table import Table

if TYPE_CHECKING:
    from datetime import datetime

    from airflow.sdk.exceptions import AirflowException as _BaseException

    from airsql.planner.fingerprint import (
        ApprovalToken,
        ApprovalVerification,
        ExecutionPlanFingerprint,
    )
    from airsql.schema import SchemaContract
else:
    try:
        from airflow.sdk.exceptions import AirflowException as _BaseException
    except ImportError:  # pragma: no cover - fallback without Airflow SDK
        _BaseException = RuntimeError

_logger = logging.getLogger(__name__)

_VALID_PHASES: Final[frozenset[str]] = frozenset({'pre_publish', 'post_publish'})
_VALID_STRATEGIES: Final[frozenset[str]] = frozenset({'auto', 'in_place', 'swap'})
_VALID_WRITER_LOCKS: Final[frozenset[str]] = frozenset({'serialize', 'fail_fast'})
_SUPPORTED_DIALECTS: Final[frozenset[str]] = frozenset({'postgres', 'bigquery'})
_PG_SLUG_MAX: Final[int] = 28
_BQ_SLUG_MAX: Final[int] = 48
_TOKEN_LEN: Final[int] = 16
_SLUG_RE: Final[re.Pattern[str]] = re.compile(r'[^a-z0-9_]+')
_DOLLAR_TAG_RE: Final[re.Pattern[str]] = re.compile(r'\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$')

_CLAUSE_KEYWORDS: Final[frozenset[str]] = frozenset({
    'where',
    'join',
    'inner',
    'left',
    'right',
    'full',
    'cross',
    'natural',
    'outer',
    'on',
    'using',
    'group',
    'order',
    'having',
    'limit',
    'offset',
    'union',
    'intersect',
    'except',
    'qualify',
    'window',
    'fetch',
    'for',
    'set',
    'values',
    'into',
    'returning',
    'select',
    'from',
    'tablesample',
    'pivot',
    'unpivot',
    'lateral',
    'with',
    'when',
    'then',
    'else',
    'end',
    'and',
    'or',
})

type CheckInput = StagedCheck | Callable[..., Any] | Any
type ApprovalTokenInput = (
    ApprovalToken
    | Mapping[str, Any]
    | Callable[[ExecutionPlanFingerprint], ApprovalToken | Mapping[str, Any]]
    | Callable[
        [ExecutionPlanFingerprint, Mapping[str, Any]],
        ApprovalToken | Mapping[str, Any],
    ]
    | None
)
type StagedStrategy = Literal['in_place', 'swap', 'create', 'bigquery_atomic']
type StagedDialect = Literal['postgres', 'bigquery']

__all__ = [
    'ApprovalTokenInput',
    'AttemptStagingIdentity',
    'CheckExecutionResult',
    'CheckInput',
    'StagedCheck',
    'StagedCheckFailedError',
    'StagedCheckTimeoutError',
    'StagedPublishResult',
    'StagedValidationConfig',
    'StagedValidationError',
    'bind_check_sql_to_candidate',
    'build_candidate_table',
    'execute_staged_replace',
    'is_staging_candidate_table',
    'post_publish_check',
    'pre_publish_check',
    'render_staged_check_sql',
    'resolve_staged_validation_config',
    'verify_staged_approval',
]


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class StagedValidationError(_BaseException):
    """Base error raised when staged validation or publication fails."""

    def __init__(
        self,
        message: str,
        *,
        phase: modes.CheckPhase | None = None,
        check_name: str | None = None,
        candidate_table: str | None = None,
        target_table: str | None = None,
        promoted: bool = False,
        results: tuple[CheckExecutionResult, ...] = (),
        publish_result: StagedPublishResult | None = None,
    ) -> None:
        self.phase = phase
        self.check_name = check_name
        self.candidate_table = candidate_table
        self.target_table = target_table
        self.promoted = promoted
        self.results = tuple(results)
        self.publish_result = publish_result
        super().__init__(redact_secret_text(message))


class StagedCheckFailedError(StagedValidationError):
    """Raised when a staged validation check returns zero rows or a falsy result."""

    def __init__(  # noqa: PLR0913
        self,
        message: str,
        *,
        row: tuple[Any, ...] | None = None,
        sql_executed: str | None = None,
        phase: modes.CheckPhase | None = None,
        check_name: str | None = None,
        candidate_table: str | None = None,
        target_table: str | None = None,
        promoted: bool = False,
        results: tuple[CheckExecutionResult, ...] = (),
        publish_result: StagedPublishResult | None = None,
    ) -> None:
        self.row = row
        self.sql_executed = (
            redact_secret_text(sql_executed) if sql_executed is not None else None
        )
        super().__init__(
            message,
            phase=phase,
            check_name=check_name,
            candidate_table=candidate_table,
            target_table=target_table,
            promoted=promoted,
            results=results,
            publish_result=publish_result,
        )


class StagedCheckTimeoutError(StagedValidationError, TimeoutError):
    """Raised when a staged validation check exceeds its timeout or deadline."""

    def __init__(  # noqa: PLR0913
        self,
        message: str,
        *,
        timeout_seconds: float | None = None,
        phase: modes.CheckPhase | None = None,
        check_name: str | None = None,
        candidate_table: str | None = None,
        target_table: str | None = None,
        promoted: bool = False,
        results: tuple[CheckExecutionResult, ...] = (),
        publish_result: StagedPublishResult | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        super().__init__(
            message,
            phase=phase,
            check_name=check_name,
            candidate_table=candidate_table,
            target_table=target_table,
            promoted=promoted,
            results=results,
            publish_result=publish_result,
        )


# ---------------------------------------------------------------------------
# Identity & configuration dataclasses
# ---------------------------------------------------------------------------


def _compute_attempt_token(
    dag_id: str,
    run_id: str,
    task_id: str,
    map_index: int,
    try_number: int,
    nonce: str,
) -> str:
    payload = (
        f'{dag_id}\x00{run_id}\x00{task_id}\x00{map_index}\x00{try_number}\x00{nonce}'
    )
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:_TOKEN_LEN]


@dataclass(frozen=True, slots=True)
class AttemptStagingIdentity:
    """Unique identity for a single task attempt's staging candidate."""

    dag_id: str
    run_id: str
    task_id: str
    map_index: int = -1
    try_number: int = 1
    nonce: str = ''
    token: str = ''

    @classmethod
    def from_context(
        cls,
        context: Mapping[str, Any] | None,
        *,
        fallback_task_id: str = 'airsql',
        nonce: str | None = None,
    ) -> AttemptStagingIdentity:
        """Build a collision-resistant attempt identity from an Airflow context."""
        task_ident = extract_task_identity(context, fallback_task_id=fallback_task_id)
        if task_ident is not None:
            dag_id = task_ident.dag_id
            run_id = task_ident.run_id
            task_id = task_ident.task_id
            map_index = task_ident.map_index
            try_number = task_ident.try_number
        else:
            dag_id = 'local'
            run_id = 'manual'
            task_id = fallback_task_id
            map_index = -1
            try_number = 1
        eff_nonce = secrets.token_hex(8) if nonce is None else str(nonce)
        token = _compute_attempt_token(
            dag_id, run_id, task_id, map_index, try_number, eff_nonce
        )
        return cls(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
            try_number=try_number,
            nonce=eff_nonce,
            token=token,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe representation of this attempt identity."""
        return {
            'dag_id': redact_secret_text(self.dag_id),
            'run_id': redact_secret_text(self.run_id),
            'task_id': redact_secret_text(self.task_id),
            'map_index': self.map_index,
            'try_number': self.try_number,
            'nonce': self.nonce,
            'token': self.token,
        }


def _validate_positive_float(value: float | None, name: str) -> None:
    if value is None:
        return
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f'{name} must be a positive finite number, got {value!r}')


def _validate_positive_int(value: int | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f'{name} must be a positive integer, got {value!r}')


def _validate_schema_name(value: str | None, name: str, *, allow_dot: bool) -> None:
    if value is None:
        return
    if not isinstance(value, str) or not value or any(ch.isspace() for ch in value):
        raise ValueError(f'{name} must be a non-empty string without whitespace')
    if not allow_dot and '.' in value:
        raise ValueError(f'{name} must not contain dots')


def _is_set_during_execution(value: object) -> bool:
    if value is None:
        return False
    try:
        from airflow.sdk.definitions._internal.types import (  # noqa: PLC0415
            SET_DURING_EXECUTION,
        )
    except ImportError:
        SET_DURING_EXECUTION = None
    if SET_DURING_EXECUTION is not None and value is SET_DURING_EXECUTION:
        return True
    return type(value).__name__ == 'ArgNotSet' or repr(value) == 'SET_DURING_EXECUTION'


def _is_base_operator(obj: object) -> bool:
    try:
        from airflow.sdk.bases.operator import BaseOperator  # noqa: PLC0415
    except ImportError:
        return False
    return isinstance(obj, BaseOperator)


def _is_task_decorator(obj: object) -> bool:
    if bool(getattr(obj, '_airflow_is_task_decorator', False)):
        return True
    return hasattr(obj, 'operator_class') and hasattr(obj, 'function')


def _extract_file_source_fields(
    provider: object,
) -> tuple[str | None, str | None, tuple[str, ...]]:
    from airsql.definition import SQLFileSource  # noqa: PLC0415

    if not isinstance(provider, SQLFileSource):
        return None, None, ()
    dirs: list[str] = []
    if provider.base_path is not None:
        dirs.append(provider.base_path)
    dirs.extend(provider.search_dirs)
    return provider.file_path, provider.caller_dir, tuple(dirs)


def _staged_check_from_decorator(
    check: Any,  # noqa: ANN401
    *,
    phase: modes.CheckPhase,
    sql_check_cls: type[Any],
) -> StagedCheck:
    op_cls = getattr(check, 'operator_class', None)
    if not isinstance(op_cls, type) or not issubclass(op_cls, sql_check_cls):
        raise TypeError(
            f'Unsupported decorated task operator {op_cls!r}; expected SQLCheckOperator'
        )
    fn = getattr(check, 'function', None)
    kw = dict(getattr(check, 'kwargs', None) or {})
    sql_file = kw.get('sql_file')
    sql_callable = None if sql_file is not None else fn
    conn_id = kw.get('source_conn') or kw.get('conn_id')
    name = (
        kw.get('task_id')
        or getattr(fn, '__name__', None)
        or (Path(sql_file).stem if sql_file is not None else 'staged_check')
    )
    return StagedCheck(
        name=str(name),
        sql_callable=sql_callable,
        sql_file=sql_file,
        sql_caller_dir=kw.get('sql_caller_dir'),
        sql_search_dirs=tuple(kw.get('sql_search_dirs') or ()),
        conn_id=conn_id,
        source_table=kw.get('source_table'),
        template_vars=dict(kw.get('template_vars') or {}),
        query_params=kw.get('query_params'),
        phase=phase,
        timeout_seconds=kw.get('timeout_seconds'),
        lock_timeout=kw.get('lock_timeout'),
        statement_timeout=kw.get('statement_timeout'),
        job_timeout_ms=kw.get('job_timeout_ms'),
        maximum_bytes_billed=kw.get('maximum_bytes_billed'),
        location=kw.get('location'),
        priority=kw.get('priority'),
        require_target_binding=bool(kw.get('require_target_binding', False)),
    )


def _staged_check_from_operator(
    op: Any,  # noqa: ANN401
    *,
    phase: modes.CheckPhase,
) -> StagedCheck:
    from airsql.file import File  # noqa: PLC0415

    raw_sql = getattr(op, 'sql', None)
    sql_text: str | None = None
    sql_file: str | Path | None = None
    sql_caller_dir: str | Path | None = None
    sql_search_dirs: tuple[str | Path, ...] = ()
    tv: dict[str, Any] = dict(getattr(op, 'template_vars', None) or {})

    if isinstance(raw_sql, File):
        sql_file = raw_sql.file_path
        sql_caller_dir = getattr(raw_sql, '_caller_dir', None)
        if raw_sql.base_path is not None:
            sql_search_dirs = (raw_sql.base_path,)
        tv = {**raw_sql.variables, **tv}
    elif isinstance(raw_sql, str) and not _is_set_during_execution(raw_sql):
        sql_text = raw_sql

    provider = getattr(op, '_sql_provider', None)
    if sql_file is None and provider is not None:
        prov_file, prov_caller, prov_dirs = _extract_file_source_fields(provider)
        if prov_file is not None:
            sql_file = prov_file
            sql_caller_dir = prov_caller
            sql_search_dirs = prov_dirs

    conn_id = getattr(op, 'source_conn', None) or getattr(op, 'conn_id', None)
    name = str(getattr(op, 'task_id', None) or 'staged_check')
    return StagedCheck(
        name=name,
        sql=sql_text,
        sql_file=sql_file,
        sql_caller_dir=sql_caller_dir,
        sql_search_dirs=sql_search_dirs,
        conn_id=conn_id,
        source_table=getattr(op, 'source_table', None),
        template_vars=tv,
        query_params=getattr(op, 'query_params', None),
        phase=phase,
        timeout_seconds=getattr(op, 'timeout_seconds', None),
        lock_timeout=getattr(op, 'lock_timeout', None),
        statement_timeout=getattr(op, 'statement_timeout', None),
        job_timeout_ms=getattr(op, 'job_timeout_ms', None),
        maximum_bytes_billed=getattr(op, 'maximum_bytes_billed', None),
        location=getattr(op, 'location', None),
        priority=getattr(op, 'priority', None),
    )


@dataclass(frozen=True, slots=True)
class StagedCheck:
    """Normalized definition of a pre-publish or post-publish validation check."""

    name: str
    sql: str | None = None
    sql_callable: Callable[..., Any] | None = None
    sql_file: str | Path | None = None
    sql_caller_dir: str | Path | None = None
    sql_search_dirs: tuple[str | Path, ...] = ()
    conn_id: str | None = None
    source_table: Table | Sequence[Table] | None = None
    template_vars: Mapping[str, Any] = field(default_factory=dict)
    query_params: Mapping[str, Any] | None = None
    phase: modes.CheckPhase = 'pre_publish'
    timeout_seconds: float | None = None
    lock_timeout: int | str | None = None
    statement_timeout: int | str | None = None
    job_timeout_ms: int | None = None
    maximum_bytes_billed: int | None = None
    location: str | None = None
    priority: Literal['INTERACTIVE', 'BATCH'] | str | None = None
    require_target_binding: bool = False

    def __post_init__(self) -> None:
        if self.phase not in _VALID_PHASES:
            raise ValueError(
                f'Invalid check phase {self.phase!r}; expected '
                "'pre_publish' or 'post_publish'"
            )
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError('StagedCheck name must be a non-empty string')
        _validate_positive_float(self.timeout_seconds, 'timeout_seconds')
        _validate_positive_int(self.job_timeout_ms, 'job_timeout_ms')
        if self.sql is None and self.sql_callable is None and self.sql_file is None:
            raise ValueError(
                f'StagedCheck {self.name!r} requires at least one of '
                'sql, sql_callable, or sql_file'
            )
        object.__setattr__(self, 'sql_search_dirs', tuple(self.sql_search_dirs))
        object.__setattr__(self, 'template_vars', dict(self.template_vars))
        if self.query_params is not None:
            object.__setattr__(self, 'query_params', dict(self.query_params))

    @classmethod
    def from_check(
        cls,
        check: CheckInput,
        *,
        phase: modes.CheckPhase = 'pre_publish',
    ) -> StagedCheck:
        """Normalize a StagedCheck, SQLCheckOperator, decorator, or callable."""
        if isinstance(check, StagedCheck):
            if check.phase != phase:
                raise ValueError(
                    f'Check {check.name!r} has phase {check.phase!r}, '
                    f'expected {phase!r}'
                )
            return check

        if _is_task_decorator(check):
            from airsql.operators import SQLCheckOperator  # noqa: PLC0415

            return _staged_check_from_decorator(
                check, phase=phase, sql_check_cls=SQLCheckOperator
            )

        if _is_base_operator(check):
            from airsql.operators import SQLCheckOperator  # noqa: PLC0415

            if isinstance(check, SQLCheckOperator):
                return _staged_check_from_operator(check, phase=phase)
            raise TypeError(
                f'Unsupported Airflow operator {type(check).__name__}; '
                'expected SQLCheckOperator'
            )

        if callable(check):
            name = getattr(check, '__name__', None) or type(check).__name__
            return cls(name=str(name), sql_callable=check, phase=phase)

        raise TypeError(
            f'Unsupported staged check input of type {type(check).__name__}'
        )


def _build_phase_check(
    check: CheckInput,
    phase: modes.CheckPhase,
    kwargs: dict[str, Any],
) -> StagedCheck:
    explicit_phase = kwargs.pop('phase', None)
    if explicit_phase is not None and explicit_phase != phase:
        raise ValueError(
            f'Cannot override phase to {explicit_phase!r}; expected {phase!r}'
        )
    if check is not None:
        base = StagedCheck.from_check(check, phase=phase)
        return replace(base, **kwargs) if kwargs else base
    raw_name = kwargs.pop('name', None)
    if raw_name is None:
        fn = kwargs.get('sql_callable')
        sql_file = kwargs.get('sql_file')
        if fn is not None:
            raw_name = getattr(fn, '__name__', None) or type(fn).__name__
        elif sql_file is not None:
            raw_name = Path(sql_file).stem
        else:
            raw_name = 'staged_check'
    return StagedCheck(name=str(raw_name), phase=phase, **kwargs)


def pre_publish_check(
    check: CheckInput = None,
    **kwargs: Any,  # noqa: ANN401
) -> StagedCheck:
    """Create or wrap a check explicitly assigned to the ``pre_publish`` phase."""
    return _build_phase_check(check, 'pre_publish', kwargs)


def post_publish_check(
    check: CheckInput = None,
    **kwargs: Any,  # noqa: ANN401
) -> StagedCheck:
    """Create or wrap a check explicitly assigned to the ``post_publish`` phase."""
    return _build_phase_check(check, 'post_publish', kwargs)


def _coerce_check_tuple(
    raw: CheckInput | Sequence[CheckInput] | None,
    *,
    phase: modes.CheckPhase,
) -> tuple[StagedCheck, ...]:
    if raw is None:
        return ()
    if isinstance(raw, (str, bytes, bytearray)):
        raise TypeError(f'Checks for phase {phase!r} must not be a raw string or bytes')
    items: Sequence[CheckInput] = raw if isinstance(raw, Sequence) else (raw,)
    return tuple(StagedCheck.from_check(item, phase=phase) for item in items)


@dataclass(frozen=True, slots=True)
class StagedValidationConfig:
    """Configuration for staged validation and guarded publication."""

    pre_publish_checks: tuple[StagedCheck, ...] = ()
    post_publish_checks: tuple[StagedCheck, ...] = ()
    publication_strategy: modes.PublicationStrategy = 'auto'
    staging_schema: str | None = None
    staging_dataset: str | None = None
    validation_timeout: float | None = None
    cleanup_on_failure: bool = True
    approval_token: ApprovalTokenInput = None
    approval_secret_key: bytes | None = None
    approval_now: datetime | None = None
    plan_fingerprint: ExecutionPlanFingerprint | None = None
    require_approval_run_binding: bool = False
    allow_empty_snapshot: bool | None = None
    writer_lock: modes.WriterLockMode | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'pre_publish_checks',
            _coerce_check_tuple(self.pre_publish_checks, phase='pre_publish'),
        )
        object.__setattr__(
            self,
            'post_publish_checks',
            _coerce_check_tuple(self.post_publish_checks, phase='post_publish'),
        )
        if self.publication_strategy not in _VALID_STRATEGIES:
            raise ValueError(
                f'Invalid publication_strategy {self.publication_strategy!r}; '
                "expected 'auto', 'in_place', or 'swap'"
            )
        _validate_positive_float(self.validation_timeout, 'validation_timeout')
        _validate_schema_name(self.staging_schema, 'staging_schema', allow_dot=False)
        _validate_schema_name(self.staging_dataset, 'staging_dataset', allow_dot=True)
        if self.writer_lock is not None and self.writer_lock not in _VALID_WRITER_LOCKS:
            raise ValueError(
                f'Invalid writer_lock {self.writer_lock!r}; '
                "expected 'serialize' or 'fail_fast'"
            )
        if self.approval_secret_key is not None and (
            not isinstance(self.approval_secret_key, bytes)
            or len(self.approval_secret_key) == 0
        ):
            raise ValueError('approval_secret_key must be non-empty bytes')


def resolve_staged_validation_config(  # noqa: PLR0913
    *,
    checks: CheckInput | Sequence[CheckInput] | None = None,
    post_publish_checks: CheckInput | Sequence[CheckInput] | None = None,
    publication_strategy: modes.PublicationStrategy = 'auto',
    staging_schema: str | None = None,
    staging_dataset: str | None = None,
    validation_timeout: float | None = None,
    approval_token: ApprovalTokenInput = None,
    approval_secret_key: bytes | None = None,
    staged_validation: StagedValidationConfig | None = None,
    mode: modes.WriteMode | None = None,
) -> StagedValidationConfig | None:
    """Resolve and validate staged validation options against the write mode."""
    has_individual = any((
        checks is not None,
        post_publish_checks is not None,
        publication_strategy != 'auto',
        staging_schema is not None,
        staging_dataset is not None,
        validation_timeout is not None,
        approval_token is not None,
        approval_secret_key is not None,
    ))
    if staged_validation is not None:
        if not isinstance(staged_validation, StagedValidationConfig):
            raise TypeError(
                'staged_validation must be a StagedValidationConfig instance'
            )
        if has_individual:
            raise ValueError(
                'Cannot combine staged_validation with individual staged '
                'validation options'
            )
        cfg = staged_validation
    elif not has_individual:
        return None
    else:
        cfg = StagedValidationConfig(
            pre_publish_checks=_coerce_check_tuple(checks, phase='pre_publish'),
            post_publish_checks=_coerce_check_tuple(
                post_publish_checks, phase='post_publish'
            ),
            publication_strategy=publication_strategy,
            staging_schema=staging_schema,
            staging_dataset=staging_dataset,
            validation_timeout=validation_timeout,
            approval_token=approval_token,
            approval_secret_key=approval_secret_key,
        )

    if mode is not None:
        if not isinstance(mode, modes.Replace):
            raise ValueError(
                'Staged validation is only supported with Replace write mode, '
                f'got {type(mode).__name__}'
            )
        _validate_strategy_for_mode(cfg.publication_strategy, mode)
    return cfg


def _validate_strategy_for_mode(
    strategy: modes.PublicationStrategy | StagedStrategy,
    mode: modes.Replace,
) -> None:
    if strategy == 'swap' and (mode.reader_safe or mode.truncate):
        raise ValueError(
            "publication_strategy='swap' is incompatible with "
            'reader_safe=True or truncate=True'
        )


# ---------------------------------------------------------------------------
# Result dataclasses
# ---------------------------------------------------------------------------


def _json_safe_value(value: Any) -> Any:  # noqa: ANN401
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return redact_secret_text(value)
    return redact_secret_text(str(value))


@dataclass(frozen=True, slots=True)
class CheckExecutionResult:
    """Outcome record for one executed pre-publish or post-publish check."""

    name: str
    phase: modes.CheckPhase
    passed: bool
    relation: str
    duration_seconds: float
    row: tuple[Any, ...] | None = None
    error: str | None = None
    timed_out: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted representation."""
        return {
            'name': redact_secret_text(self.name),
            'phase': self.phase,
            'passed': self.passed,
            'relation': redact_secret_text(self.relation),
            'duration_seconds': round(self.duration_seconds, 4),
            'row': (
                [_json_safe_value(item) for item in self.row]
                if self.row is not None
                else None
            ),
            'error': redact_secret_text(self.error) if self.error is not None else None,
            'timed_out': self.timed_out,
        }


@dataclass(frozen=True, slots=True)
class StagedPublishResult:
    """Full outcome record for a staged replace execution."""

    target_table: str
    candidate_table: str
    attempt: AttemptStagingIdentity
    strategy: StagedStrategy
    promoted: bool
    cleaned_up: bool
    summary: modes.OperationSummary
    pre_publish_results: tuple[CheckExecutionResult, ...] = ()
    post_publish_results: tuple[CheckExecutionResult, ...] = ()
    approval_verification: ApprovalVerification | None = None
    target_snapshot_before: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, secret-redacted representation."""
        return {
            'target_table': redact_secret_text(self.target_table),
            'candidate_table': redact_secret_text(self.candidate_table),
            'attempt': self.attempt.to_dict(),
            'strategy': self.strategy,
            'promoted': self.promoted,
            'cleaned_up': self.cleaned_up,
            'summary': self.summary.to_dict(),
            'pre_publish_results': [r.to_dict() for r in self.pre_publish_results],
            'post_publish_results': [r.to_dict() for r in self.post_publish_results],
            'approval_verification': (
                self.approval_verification.to_dict()
                if self.approval_verification is not None
                else None
            ),
            'target_snapshot_before': (
                {k: _json_safe_value(v) for k, v in self.target_snapshot_before.items()}
                if self.target_snapshot_before is not None
                else None
            ),
        }


# ---------------------------------------------------------------------------
# Candidate naming
# ---------------------------------------------------------------------------


def _sanitize_slug(raw_name: str, *, max_len: int) -> str:
    cleaned = _SLUG_RE.sub('_', raw_name.lower()).strip('_')
    return (cleaned or 'target')[:max_len].strip('_') or 'target'


def _effective_token(attempt: AttemptStagingIdentity) -> str:
    if attempt.token:
        return attempt.token[:_TOKEN_LEN].lower()
    return _compute_attempt_token(
        attempt.dag_id,
        attempt.run_id,
        attempt.task_id,
        attempt.map_index,
        attempt.try_number,
        attempt.nonce,
    )


def _split_bq_target_parts(
    target: Table,
    default_project: str | None,
) -> tuple[str | None, str, str]:
    parts = [part.strip('`') for part in target.table_name.split('.')]
    if len(parts) == 3 and all(parts):  # noqa: PLR2004
        return target.project or parts[0], parts[1], parts[2]
    if len(parts) == 2 and all(parts):  # noqa: PLR2004
        return target.project or default_project, parts[0], parts[1]
    raise ValueError(
        f'Invalid BigQuery table name {target.table_name!r}: '
        "expected 'dataset.table' or 'project.dataset.table'"
    )


def _build_pg_candidate(
    target: Table,
    token: str,
    *,
    strategy: StagedStrategy,
    staging_schema: str | None,
    persistent: bool = False,
) -> Table:
    tgt_schema, raw_rel = target.split_postgres_name()
    slug = _sanitize_slug(raw_rel.strip('"'), max_len=_PG_SLUG_MAX)
    cand_name = f'_airsql_stg_{slug}_{token}'
    if persistent:
        eff_schema = staging_schema if staging_schema is not None else tgt_schema
        return Table(
            conn_id=target.conn_id,
            table_name=f'{eff_schema}.{cand_name}',
            temporary=False,
            db_type='postgres',
            postgres_partition_by=target.postgres_partition_by,
            postgres_partition_type=target.postgres_partition_type,
            postgres_partition_expression=target.postgres_partition_expression,
        )
    if staging_schema is not None:
        if strategy == 'swap':
            return Table(
                conn_id=target.conn_id,
                table_name=f'{staging_schema}.{cand_name}',
                temporary=False,
                db_type='postgres',
                postgres_partition_by=target.postgres_partition_by,
                postgres_partition_type=target.postgres_partition_type,
                postgres_partition_expression=target.postgres_partition_expression,
            )
        return Table(
            conn_id=target.conn_id,
            table_name=cand_name,
            temporary=True,
            temp_schema=staging_schema,
            temporary_mode='schema',
            db_type='postgres',
        )
    if strategy == 'swap':
        return Table(
            conn_id=target.conn_id,
            table_name=f'{tgt_schema}.{cand_name}',
            temporary=False,
            db_type='postgres',
            postgres_partition_by=target.postgres_partition_by,
            postgres_partition_type=target.postgres_partition_type,
            postgres_partition_expression=target.postgres_partition_expression,
        )
    return Table(
        conn_id=target.conn_id,
        table_name=cand_name,
        temporary=True,
        temporary_mode='session',
        db_type='postgres',
    )


def build_candidate_table(
    target: Table,
    attempt: AttemptStagingIdentity,
    *,
    dialect: StagedDialect,
    strategy: StagedStrategy,
    staging_schema: str | None = None,
    staging_dataset: str | None = None,
    default_project: str | None = None,
    persistent: bool = False,
) -> Table:
    """Build a collision-free candidate ``Table`` for a single attempt."""
    if dialect not in _SUPPORTED_DIALECTS:
        raise ValueError(f'Unsupported staged validation dialect: {dialect!r}')
    token = _effective_token(attempt)
    if dialect == 'postgres':
        return _build_pg_candidate(
            target,
            token,
            strategy=strategy,
            staging_schema=staging_schema,
            persistent=persistent,
        )
    project, dataset, raw_rel = _split_bq_target_parts(target, default_project)
    eff_dataset = staging_dataset or dataset
    slug = _sanitize_slug(raw_rel, max_len=_BQ_SLUG_MAX)
    cand_name = f'_airsql_stg_{slug}_{token}'
    qualified = (
        f'{project}.{eff_dataset}.{cand_name}'
        if project
        else f'{eff_dataset}.{cand_name}'
    )
    return Table(
        conn_id=target.conn_id,
        table_name=qualified,
        project=project,
        location=target.location,
        schema_fields=list(target.schema_fields) if target.schema_fields else None,
        partition_by=target.partition_by,
        partition_type=target.partition_type,
        cluster_by=list(target.cluster_by),
        db_type='bigquery',
    )


# ---------------------------------------------------------------------------
# SQL rewriter (sqlglot primary + core-safe lexer-aware fallback)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _SqlToken:
    kind: str  # 'word', 'quoted', 'punct', 'ws', 'comment', 'string'
    text: str
    start: int
    end: int


def _scan_block_comment(sql: str, pos: int, *, nested: bool) -> int:
    n = len(sql)
    i = pos + 2
    depth = 1
    while i < n and depth > 0:
        if nested and sql.startswith('/*', i):
            depth += 1
            i += 2
        elif sql.startswith('*/', i):
            depth -= 1
            i += 2
        else:
            i += 1
    return i


def _scan_single_quoted(sql: str, pos: int, *, backslash_escape: bool) -> int:
    n = len(sql)
    i = pos + 1
    while i < n:
        ch = sql[i]
        if backslash_escape and ch == '\\' and i + 1 < n:
            i += 2
            continue
        if ch == "'":
            if i + 1 < n and sql[i + 1] == "'":
                i += 2
                continue
            return i + 1
        i += 1
    return n


def _scan_delimited(sql: str, pos: int, quote: str) -> int:
    n = len(sql)
    i = pos + 1
    while i < n:
        if sql[i] == quote:
            if quote == '"' and i + 1 < n and sql[i + 1] == '"':
                i += 2
                continue
            return i + 1
        i += 1
    return n


def _scan_next_token(
    sql: str,
    i: int,
    *,
    is_pg: bool,
    is_bq: bool,
) -> _SqlToken:
    n = len(sql)
    ch = sql[i]
    if ch.isspace():
        j = i + 1
        while j < n and sql[j].isspace():
            j += 1
        return _SqlToken('ws', sql[i:j], i, j)
    if sql.startswith('--', i) or (is_bq and ch == '#'):
        j = sql.find('\n', i + 1)
        return _SqlToken(
            'comment', sql[i : n if j == -1 else j + 1], i, n if j == -1 else j + 1
        )
    if sql.startswith('/*', i):
        end = _scan_block_comment(sql, i, nested=is_pg)
        return _SqlToken('comment', sql[i:end], i, end)
    tok = _scan_literal_or_ident(sql, i, is_pg=is_pg, is_bq=is_bq)
    if tok is not None:
        return tok
    return _SqlToken('punct', ch, i, i + 1)


def _scan_literal_or_ident(
    sql: str,
    i: int,
    *,
    is_pg: bool,
    is_bq: bool,
) -> _SqlToken | None:
    n = len(sql)
    ch = sql[i]
    if is_pg and ch == '$' and (m := _DOLLAR_TAG_RE.match(sql, i)) is not None:
        tag = m.group(0)
        close = sql.find(tag, m.end())
        end = n if close == -1 else close + len(tag)
        return _SqlToken('string', sql[i:end], i, end)
    if ch == "'":
        end = _scan_single_quoted(sql, i, backslash_escape=is_bq)
        return _SqlToken('string', sql[i:end], i, end)
    if (ch == '"' and is_pg) or (ch == '`' and is_bq):
        end = _scan_delimited(sql, i, ch)
        return _SqlToken('quoted', sql[i:end], i, end)
    if ch.isalpha() or ch == '_':
        j = i + 1
        while j < n and (sql[j].isalnum() or sql[j] in {'_', '$'}):
            j += 1
        return _SqlToken('word', sql[i:j], i, j)
    return None


def _tokenize_sql(sql: str, *, dialect: StagedDialect) -> list[_SqlToken]:
    tokens: list[_SqlToken] = []
    n = len(sql)
    i = 0
    is_pg = dialect == 'postgres'
    is_bq = dialect == 'bigquery'
    while i < n:
        tok = _scan_next_token(sql, i, is_pg=is_pg, is_bq=is_bq)
        tokens.append(tok)
        i = tok.end
    return tokens


def _unquote_ident(token: _SqlToken, dialect: StagedDialect) -> tuple[str, bool]:
    if token.kind == 'quoted':
        if dialect == 'postgres' and token.text.startswith('"'):
            return token.text[1:-1].replace('""', '"'), True
        if dialect == 'bigquery' and token.text.startswith('`'):
            return token.text[1:-1], True
    return token.text, False


def _skip_parens(tokens: list[_SqlToken], idx: int) -> int:
    depth = 1
    i = idx + 1
    while i < len(tokens) and depth > 0:
        if tokens[i].kind == 'punct':
            if tokens[i].text == '(':
                depth += 1
            elif tokens[i].text == ')':
                depth -= 1
        i += 1
    return i


def _is_word(sig: list[_SqlToken], idx: int, word: str) -> bool:
    return idx < len(sig) and sig[idx].kind == 'word' and sig[idx].text.lower() == word


def _is_punct(sig: list[_SqlToken], idx: int, ch: str) -> bool:
    return idx < len(sig) and sig[idx].kind == 'punct' and sig[idx].text == ch


def _consume_cte_list(
    sig: list[_SqlToken],
    start: int,
    *,
    dialect: StagedDialect,
    ctes: set[str],
) -> int:
    i = start + (2 if _is_word(sig, start + 1, 'recursive') else 1)
    while i < len(sig) and sig[i].kind in {'word', 'quoted'}:
        name, _ = _unquote_ident(sig[i], dialect)
        ctes.add(name.lower())
        i += 1
        if _is_punct(sig, i, '('):
            i = _skip_parens(sig, i)
        if not _is_word(sig, i, 'as'):
            break
        i += 1
        if _is_word(sig, i, 'materialized'):
            i += 1
        elif _is_word(sig, i, 'not') and _is_word(sig, i + 1, 'materialized'):
            i += 2
        if _is_punct(sig, i, '('):
            i = _skip_parens(sig, i)
        if not _is_punct(sig, i, ','):
            break
        i += 1
    return i


def _extract_cte_names(
    tokens: list[_SqlToken],
    *,
    dialect: StagedDialect,
) -> frozenset[str]:
    sig = [t for t in tokens if t.kind not in {'ws', 'comment'}]
    ctes: set[str] = set()
    i = 0
    while i < len(sig):
        if _is_word(sig, i, 'with'):
            i = _consume_cte_list(sig, i, dialect=dialect, ctes=ctes)
        else:
            i += 1
    return frozenset(ctes)


def _norm_part(part: str, *, dialect: StagedDialect, quoted: bool) -> str:
    if dialect == 'bigquery':
        return part
    return part if quoted else part.lower()


def _target_match_keys(
    target: Table,
    *,
    dialect: StagedDialect,
    default_project: str | None,
) -> tuple[set[tuple[str | None, str | None, str]], str, str]:
    if dialect == 'bigquery':
        project, dataset, name = _split_bq_target_parts(target, default_project)
        keys: set[tuple[str | None, str | None, str]] = {
            (project, dataset, name),
            (None, dataset, name),
        }
        return keys, dataset, name
    if target.temporary and target.temporary_mode == 'session':
        _, raw_name = target.effective_postgres_name()
        ns = 'pg_temp'
        nn = raw_name.strip('"').lower()
        return {(None, ns, nn)}, ns, nn
    if '.' in target.table_name or target.temp_schema:
        schema, raw_name = target.split_postgres_name()
        ns = schema.strip('"').lower()
        nn = raw_name.strip('"').lower()
        keys = {(None, ns, nn)}
        if ns == 'public':
            keys.add((None, None, nn))
        return keys, ns, nn
    nn = target.table_name.strip('"').lower()
    return {(None, None, nn)}, '', nn


def _candidate_sql_ref(
    candidate: Table,
    *,
    dialect: StagedDialect,
    default_project: str | None,
) -> tuple[str, str]:
    if dialect == 'bigquery':
        tid = candidate.bigquery_table_id(default_project=default_project)
        return f'`{tid}`', tid.rsplit('.', 1)[-1]
    if candidate.temporary and candidate.temporary_mode == 'session':
        _, rel = candidate.effective_postgres_name()
        return f'pg_temp.{rel}', rel
    schema, rel = candidate.split_postgres_name()
    return f'{schema}.{rel}', rel


def _collect_table_ref(
    sig: list[_SqlToken],
    start: int,
    *,
    dialect: StagedDialect,
) -> tuple[list[tuple[str, bool]], int, int, int]:
    """Collect dot-separated identifier parts starting at ``sig[start]``."""
    parts: list[tuple[str, bool]] = []
    idx = start
    span_start = sig[start].start
    span_end = sig[start].end
    while idx < len(sig) and len(parts) < 3:  # noqa: PLR2004
        tok = sig[idx]
        if tok.kind not in {'word', 'quoted'}:
            break
        raw_text, is_quoted = _unquote_ident(tok, dialect)
        if dialect == 'bigquery' and is_quoted and '.' in raw_text:
            parts.extend((seg, True) for seg in raw_text.split('.'))
            span_end = tok.end
            idx += 1
            break
        parts.append((raw_text, is_quoted))
        span_end = tok.end
        idx += 1
        if (
            _is_punct(sig, idx, '.')
            and idx + 1 < len(sig)
            and sig[idx + 1].kind
            in {
                'word',
                'quoted',
            }
        ):
            idx += 1
            continue
        break
    return parts, idx, span_start, span_end


def _has_explicit_alias(sig: list[_SqlToken], after_idx: int) -> bool:
    if after_idx >= len(sig):
        return False
    nxt = sig[after_idx]
    if nxt.kind == 'punct':
        return False
    if nxt.kind == 'quoted':
        return True
    if nxt.kind == 'word':
        low = nxt.text.lower()
        if low == 'as':
            return True
        return low not in _CLAUSE_KEYWORDS
    return False


def _matches_target(
    parts: list[tuple[str, bool]],
    *,
    target_keys: set[tuple[str | None, str | None, str]],
    dialect: StagedDialect,
) -> tuple[bool, str]:
    if not parts or len(parts) > 3:  # noqa: PLR2004
        return False, ''
    normed = [_norm_part(p, dialect=dialect, quoted=q) for p, q in parts]
    orig_last = parts[-1][0]
    if len(normed) == 1:
        key: tuple[str | None, str | None, str] = (None, None, normed[0])
    elif len(normed) == 2:  # noqa: PLR2004
        key = (None, normed[0], normed[1])
    else:
        key = (normed[0], normed[1], normed[2])
    return key in target_keys, orig_last


def _advance_past_alias(sig: list[_SqlToken], idx: int) -> int:
    if _is_word(sig, idx, 'as'):
        return idx + 2
    if idx < len(sig) and _has_explicit_alias(sig, idx):
        return idx + 1
    return idx


def _build_fallback_replacement(
    *,
    cand_ref: str,
    cand_rel: str,
    orig_name: str,
    orig_quoted: bool,
    dialect: StagedDialect,
    has_alias: bool,
) -> str:
    if has_alias or orig_name.lower() == cand_rel.lower():
        return cand_ref
    orig_tok = f'"{orig_name}"' if dialect == 'postgres' and orig_quoted else orig_name
    return f'{cand_ref} AS {orig_tok}'


def _rewrite_sql_fallback(
    sql: str,
    *,
    target: Table,
    candidate: Table,
    dialect: StagedDialect,
    default_project: str | None,
) -> tuple[str, int]:
    tokens = _tokenize_sql(sql, dialect=dialect)
    sig = [t for t in tokens if t.kind not in {'ws', 'comment'}]
    cte_names = _extract_cte_names(tokens, dialect=dialect)
    target_keys, _, _ = _target_match_keys(
        target, dialect=dialect, default_project=default_project
    )
    cand_ref, cand_rel = _candidate_sql_ref(
        candidate, dialect=dialect, default_project=default_project
    )
    edits: list[tuple[int, int, str]] = []
    i = 0
    while i < len(sig):
        if not (_is_word(sig, i, 'from') or _is_word(sig, i, 'join')):
            i += 1
            continue
        i += 1
        while i < len(sig) and sig[i].kind in {'word', 'quoted'}:
            parts, after_idx, span_start, span_end = _collect_table_ref(
                sig, i, dialect=dialect
            )
            if _is_punct(sig, after_idx, '('):
                break
            is_cte = (
                len(parts) == 1 and not parts[0][1] and parts[0][0].lower() in cte_names
            )
            matched, orig_name = (
                (False, '')
                if is_cte
                else _matches_target(parts, target_keys=target_keys, dialect=dialect)
            )
            if matched:
                edits.append((
                    span_start,
                    span_end,
                    _build_fallback_replacement(
                        cand_ref=cand_ref,
                        cand_rel=cand_rel,
                        orig_name=orig_name,
                        orig_quoted=parts[-1][1],
                        dialect=dialect,
                        has_alias=_has_explicit_alias(sig, after_idx),
                    ),
                ))
            i = _advance_past_alias(sig, after_idx)
            if not _is_punct(sig, i, ','):
                break
            i += 1

    if not edits:
        return sql, 0
    out = sql
    for start, end, repl in reversed(edits):
        out = f'{out[:start]}{repl}{out[end:]}'
    return out, len(edits)


def _pg_candidate_identifier(candidate: Table, table_id_cls: type[Any]) -> Any:  # noqa: ANN401
    if candidate.temporary and candidate.temporary_mode == 'session':
        _, rel = candidate.effective_postgres_name()
        return table_id_cls(schema='pg_temp', name=rel)
    if candidate.temporary and candidate.temp_schema:
        _, rel = candidate.effective_postgres_name()
        return table_id_cls(schema=candidate.temp_schema, name=rel)
    schema, rel = candidate.split_postgres_name()
    return table_id_cls(schema=schema, name=rel)


def bind_check_sql_to_candidate(
    sql: str,
    *,
    target: Table,
    candidate: Table,
    dialect: StagedDialect,
    default_project: str | None = None,
) -> tuple[str, int]:
    """Rewrite references to ``target`` in check SQL to point at ``candidate``."""
    try:
        from airsql._extras import MissingExtraError  # noqa: PLC0415
        from airsql.analysis._rewriter import rewrite_sql_tables  # noqa: PLC0415
        from airsql.analysis.types import TableIdentifier  # noqa: PLC0415
    except (ImportError, MissingExtraError):
        return _rewrite_sql_fallback(
            sql,
            target=target,
            candidate=candidate,
            dialect=dialect,
            default_project=default_project,
        )

    if dialect == 'postgres':
        cand_id = _pg_candidate_identifier(candidate, TableIdentifier)
        if target.temporary and target.temporary_mode == 'session':
            _, rel = target.effective_postgres_name()
            tgt_id = TableIdentifier(schema='pg_temp', name=rel)
            default_schema: str | None = 'pg_temp'
        elif '.' in target.table_name or target.temp_schema:
            schema, rel = target.split_postgres_name()
            tgt_id = TableIdentifier(schema=schema, name=rel)
            default_schema = 'public' if schema == 'public' else None
        else:
            tgt_id = TableIdentifier(name=target.table_name)
            default_schema = None
        default_catalog: str | None = None
        replacements: list[tuple[Any, Any]] = [(tgt_id, cand_id)]
    else:
        cand_tid = candidate.bigquery_table_id(default_project=default_project)
        cand_id = TableIdentifier.parse(cand_tid, dialect='bigquery')
        tgt_tid = target.bigquery_table_id(default_project=default_project)
        tgt_id = TableIdentifier.parse(tgt_tid, dialect='bigquery')
        default_catalog = tgt_id.catalog
        default_schema = tgt_id.schema
        replacements = [(tgt_id, cand_id)]
        if tgt_id.catalog is not None and tgt_id.schema is not None:
            replacements.append((
                TableIdentifier(schema=tgt_id.schema, name=tgt_id.name),
                cand_id,
            ))

    result = rewrite_sql_tables(
        sql,
        replacements,
        dialect=dialect,
        default_catalog=default_catalog,
        default_schema=default_schema,
        preserve_implicit_alias=True,
    )
    return result.rewritten_sql, len(result.rewrites)


# ---------------------------------------------------------------------------
# Check rendering
# ---------------------------------------------------------------------------


def _same_table(
    left: Table,
    right: Table,
    *,
    dialect: StagedDialect,
    default_project: str | None,
) -> bool:
    if left.conn_id != right.conn_id:
        return False
    if dialect == 'bigquery':
        try:
            l_id = left.bigquery_table_id(default_project=default_project)
            r_id = right.bigquery_table_id(default_project=default_project)
        except ValueError:
            return left.table_name == right.table_name
        return l_id == r_id
    return left.effective_postgres_name() == right.effective_postgres_name()


def _rebind_value(
    value: Any,  # noqa: ANN401
    *,
    target: Table,
    bound_table: Table,
    dialect: StagedDialect,
    default_project: str | None,
) -> tuple[Any, bool]:
    if isinstance(value, Table):
        if _same_table(value, target, dialect=dialect, default_project=default_project):
            return bound_table, True
        return value, False
    if isinstance(value, Mapping):
        rebound_any = False
        out: dict[Any, Any] = {}
        for k, v in value.items():
            nv, changed = _rebind_value(
                v,
                target=target,
                bound_table=bound_table,
                dialect=dialect,
                default_project=default_project,
            )
            out[k] = nv
            rebound_any = rebound_any or changed
        return out, rebound_any
    if isinstance(value, list):
        rebound_any = False
        out_list: list[Any] = []
        for item in value:
            ni, changed = _rebind_value(
                item,
                target=target,
                bound_table=bound_table,
                dialect=dialect,
                default_project=default_project,
            )
            out_list.append(ni)
            rebound_any = rebound_any or changed
        return out_list, rebound_any
    if isinstance(value, tuple):
        rebound_any = False
        out_items: list[Any] = []
        for item in value:
            ni, changed = _rebind_value(
                item,
                target=target,
                bound_table=bound_table,
                dialect=dialect,
                default_project=default_project,
            )
            out_items.append(ni)
            rebound_any = rebound_any or changed
        return tuple(out_items), rebound_any
    return value, False


def _invoke_sql_callable(
    fn: Callable[..., Any],
    *,
    bound_table: Table,
    candidate: Table,
    phase: modes.CheckPhase,
    source_table: Any,  # noqa: ANN401
    template_vars: Mapping[str, Any],
    context: Mapping[str, Any] | None,
) -> tuple[Any, dict[str, Any], dict[str, Any]]:
    available: dict[str, Any] = {}
    if isinstance(context, Mapping):
        available.update(context)
    available.update(template_vars)
    available['table'] = bound_table
    available['target'] = bound_table
    available['target_table'] = bound_table
    available['source_table'] = bound_table if source_table is None else source_table
    if phase == 'pre_publish':
        available['candidate'] = candidate
        available['candidate_table'] = candidate

    sig = inspect.signature(fn)
    params = sig.parameters
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    call_kwargs = (
        dict(available)
        if has_var_kw
        else {
            name: available[name]
            for name, param in params.items()
            if param.kind
            in {
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            }
            and name in available
        }
    )
    explicit_args: dict[str, Any] = {}
    default_args: dict[str, Any] = {}
    for name, param in params.items():
        if param.kind not in {
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        }:
            continue
        if name in call_kwargs:
            explicit_args[name] = call_kwargs[name]
        elif param.default is not inspect.Parameter.empty:
            default_args[name] = param.default
    return fn(**call_kwargs), default_args, explicit_args


def _read_check_sql_file(
    check: StagedCheck,
    context: Mapping[str, Any] | None,
) -> str:
    assert check.sql_file is not None  # noqa: S101
    caller_dir = (
        Path(check.sql_caller_dir) if check.sql_caller_dir is not None else None
    )
    resolved = resolve_sql_path(
        check.sql_file,
        caller_dir=caller_dir,
        extra_search_dirs=check.sql_search_dirs,
        context=context,
    )
    return resolved.read_text(encoding='utf-8')


def _resolve_raw_check_sql(  # noqa: PLR0913
    check: StagedCheck,
    *,
    bound_table: Table,
    candidate: Table,
    target: Table,
    dialect: StagedDialect,
    default_project: str | None,
    rebound_src: Any,  # noqa: ANN401
    merged_tv: dict[str, Any],
    context: Mapping[str, Any] | None,
) -> tuple[str, dict[str, Any], dict[str, Any], dict[str, Any]]:
    callable_defaults: dict[str, Any] = {}
    callable_explicit: dict[str, Any] = {}
    if check.sql_callable is not None:
        raw_result, callable_defaults, callable_explicit = _invoke_sql_callable(
            check.sql_callable,
            bound_table=bound_table,
            candidate=candidate,
            phase=check.phase,
            source_table=rebound_src,
            template_vars=merged_tv,
            context=context,
        )
    elif check.sql_file is not None:
        raw_result = _read_check_sql_file(check, context)
    else:
        raw_result = check.sql

    from airsql.file import File  # noqa: PLC0415

    if isinstance(raw_result, File):
        file_vars, _ = _rebind_value(
            raw_result.variables,
            target=target,
            bound_table=bound_table,
            dialect=dialect,
            default_project=default_project,
        )
        return (
            raw_result.read_content(context=context),
            {**cast('dict[str, Any]', file_vars), **merged_tv},
            callable_defaults,
            callable_explicit,
        )
    if not isinstance(raw_result, str):
        raise TypeError(
            f'Check {check.name!r} produced {type(raw_result).__name__}, '
            'expected str or File'
        )
    return raw_result, merged_tv, callable_defaults, callable_explicit


def render_staged_check_sql(
    check: StagedCheck,
    *,
    target: Table,
    candidate: Table,
    dialect: StagedDialect,
    context: Mapping[str, Any] | None = None,
    operator_template_vars: Mapping[str, Any] | None = None,
    jinja_env: object = None,
    default_project: str | None = None,
) -> tuple[str, int]:
    """Render check SQL and bind target references to candidate (pre_publish) or target."""
    if check.conn_id is not None and check.conn_id != target.conn_id:
        raise ValueError(
            f'Check {check.name!r} targets connection {check.conn_id!r}, '
            f'but destination table uses {target.conn_id!r}'
        )
    bound_table = candidate if check.phase == 'pre_publish' else target
    rebound_src, _ = _rebind_value(
        check.source_table,
        target=target,
        bound_table=bound_table,
        dialect=dialect,
        default_project=default_project,
    )
    rebound_op_tv, _ = _rebind_value(
        operator_template_vars or {},
        target=target,
        bound_table=bound_table,
        dialect=dialect,
        default_project=default_project,
    )
    rebound_chk_tv, _ = _rebind_value(
        check.template_vars,
        target=target,
        bound_table=bound_table,
        dialect=dialect,
        default_project=default_project,
    )
    merged_tv: dict[str, Any] = {
        **cast('dict[str, Any]', rebound_op_tv),
        **cast('dict[str, Any]', rebound_chk_tv),
    }
    raw_sql, merged_tv, callable_defaults, callable_explicit = _resolve_raw_check_sql(
        check,
        bound_table=bound_table,
        candidate=candidate,
        target=target,
        dialect=dialect,
        default_project=default_project,
        rebound_src=rebound_src,
        merged_tv=merged_tv,
        context=context,
    )

    from airsql.operators import _make_renderer, _rv  # noqa: PLC0415

    render_ctx: dict[str, Any] = {}
    if isinstance(context, Mapping):
        render_ctx.update(context)
    render_ctx['table'] = bound_table
    render_ctx['target'] = bound_table
    render_ctx['target_table'] = bound_table
    render_ctx['source_table'] = bound_table if rebound_src is None else rebound_src
    if check.phase == 'pre_publish':
        render_ctx['candidate'] = candidate
        render_ctx['candidate_table'] = candidate
    render_ctx.update(merged_tv)
    for k, v in callable_defaults.items():
        render_ctx.setdefault(k, v)
    render_ctx.update(callable_explicit)
    render_fn = _make_renderer(None, render_ctx, jinja_env)
    rendered = cast('str', _rv(raw_sql, render_fn))

    if check.phase == 'post_publish':
        return rendered, 0

    rewritten, count = bind_check_sql_to_candidate(
        rendered,
        target=target,
        candidate=candidate,
        dialect=dialect,
        default_project=default_project,
    )
    if check.require_target_binding and count == 0:
        _, cand_rel = _candidate_sql_ref(
            candidate, dialect=dialect, default_project=default_project
        )
        already_bound = cand_rel.lower() in rendered.lower()
        if not already_bound:
            raise ValueError(
                f'Pre-publish check {check.name!r} did not reference '
                f'target table {target}'
            )
    return rewritten, count


# ---------------------------------------------------------------------------
# Approval verification
# ---------------------------------------------------------------------------


def _invoke_approval_token_callable(
    fn: Callable[..., Any],
    plan: ExecutionPlanFingerprint,
    context: Mapping[str, Any] | None,
) -> ApprovalToken | Mapping[str, Any]:
    sig = inspect.signature(fn)
    params = list(sig.parameters.values())
    has_var_pos = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
    pos_count = sum(
        1
        for p in params
        if p.kind
        in {
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        }
    )
    if has_var_pos or pos_count >= 2:  # noqa: PLR2004
        return cast('ApprovalToken | Mapping[str, Any]', fn(plan, context or {}))
    return cast('ApprovalToken | Mapping[str, Any]', fn(plan))


def _unqualified_relation_name(table: Table) -> str:
    raw = table.table_name.strip()
    if not raw:
        return ''
    parts = [part.strip().strip('"`') for part in raw.split('.')]
    return parts[-1] if parts else ''


def _same_bq_table_ref(candidate: Table, target: Table) -> bool:
    try:
        cand_id = candidate.bigquery_table_id()
        tgt_id = target.bigquery_table_id()
    except ValueError:
        c_parts = [p.strip().strip('`') for p in candidate.table_name.split('.')]
        t_parts = [p.strip().strip('`') for p in target.table_name.split('.')]
        return c_parts == t_parts
    c_parts = [p.strip('`') for p in cand_id.split('.')]
    t_parts = [p.strip('`') for p in tgt_id.split('.')]
    if len(c_parts) == len(t_parts):
        return c_parts == t_parts
    return c_parts[-2:] == t_parts[-2:]


def _same_pg_table_ref(candidate: Table, target: Table) -> bool:
    c_schema, c_name = candidate.effective_postgres_name()
    t_schema, t_name = target.effective_postgres_name()
    c_norm = (
        c_schema.strip('"').lower() if c_schema is not None else None,
        c_name.strip('"').lower(),
    )
    t_norm = (
        t_schema.strip('"').lower() if t_schema is not None else None,
        t_name.strip('"').lower(),
    )
    return c_norm == t_norm


def _refers_to_same_table(candidate: Table, target: Table) -> bool:
    if candidate.conn_id != target.conn_id:
        return False
    cand_dialect = candidate.db_type
    tgt_dialect = target.db_type
    if (
        cand_dialect is not None
        and tgt_dialect is not None
        and cand_dialect != tgt_dialect
    ):
        return False
    eff_dialect = cand_dialect or tgt_dialect
    if (
        eff_dialect == 'bigquery'
        or candidate.project is not None
        or target.project is not None
    ):
        return _same_bq_table_ref(candidate, target)
    return _same_pg_table_ref(candidate, target)


def is_staging_candidate_table(
    candidate: Table,
    target: Table | None = None,
) -> bool:
    """Return True iff ``candidate`` is a prefixed AirSQL staging relation.

    When ``target`` is supplied, also rejects candidates that resolve to the
    same relation as ``target`` on the same connection and dialect.
    """
    if not isinstance(candidate, Table):
        return False
    unqualified = _unqualified_relation_name(candidate)
    if not unqualified.startswith('_airsql_stg_'):
        return False
    return not (target is not None and _refers_to_same_table(candidate, target))


def verify_staged_approval(  # noqa: PLR0913
    config: StagedValidationConfig,
    *,
    definition: Any = None,  # noqa: ANN401
    rendered_sql: str | None = None,
    target: Table | None = None,
    mode: modes.Replace | None = None,
    context: Mapping[str, Any] | None = None,
    routing_decision: Any = None,  # noqa: ANN401
    parameters: Mapping[str, Any] | None = None,
    source_freshness: Mapping[str, Any] | None = None,
    expected_task_id: str | None = None,
    require_expiry: bool = False,
) -> ApprovalVerification | None:
    """Verify an approval token before promoting a staged candidate."""
    if config.approval_token is None:
        return None

    from airsql.planner.fingerprint import (  # noqa: PLC0415
        ApprovalStatus,
        ApprovalVerification,
        ExecutionPlanSpec,
        RunFreshnessIdentity,
        StaleApprovalError,
        fingerprint_execution_plan,
        fingerprint_from_definition,
        verify_approval_token,
    )

    if config.plan_fingerprint is not None:
        plan = config.plan_fingerprint
    elif definition is not None:
        plan = fingerprint_from_definition(
            definition,
            rendered_sql=rendered_sql,
            parameters=parameters,
            routing_decision=routing_decision,
        )
    else:
        plan = fingerprint_execution_plan(
            ExecutionPlanSpec(
                sql=rendered_sql,
                bindings={'target': str(target)} if target is not None else None,
                write_mode=mode,
                parameters=parameters,
            )
        )

    raw_token = (
        _invoke_approval_token_callable(config.approval_token, plan, context)
        if callable(config.approval_token)
        else config.approval_token
    )
    current_run = RunFreshnessIdentity.from_airflow_context(
        context,
        fallback_task_id=expected_task_id or 'airsql',
        source_freshness=source_freshness,
    )
    if expected_task_id is not None and current_run is not None:
        current_run = replace(current_run, task_id=expected_task_id)
    if config.require_approval_run_binding and current_run is None:
        raise StaleApprovalError(
            ApprovalVerification(
                status=ApprovalStatus.RUN_MISMATCH,
                valid=False,
                token_id='',
                reason='missing_current_run_identity',
            )
        )
    return verify_approval_token(
        raw_token,
        plan,
        current_run=current_run,
        now=config.approval_now,
        secret_key=config.approval_secret_key,
        require_run_binding=config.require_approval_run_binding,
        require_expiry=require_expiry,
    ).require_valid()


# ---------------------------------------------------------------------------
# Execution helpers & orchestrator
# ---------------------------------------------------------------------------


def _is_timeout_error(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, concurrent.futures.TimeoutError)):
        return True
    if getattr(exc, 'sqlstate', None) == '57014':
        return True
    if getattr(exc, 'pgcode', None) == '57014':
        return True
    return type(exc).__name__ == 'QueryCanceled'


def _effective_check_timeout(
    check: StagedCheck,
    deadline: float | None,
) -> float | None:
    remaining: float | None = None
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return 0.0
    if check.timeout_seconds is None:
        return remaining
    if remaining is None:
        return check.timeout_seconds
    return min(check.timeout_seconds, remaining)


def _resolve_dialect(dst_backend: Any, target: Table) -> StagedDialect:  # noqa: ANN401
    dialect = getattr(dst_backend, 'dialect', None) or target.resolve_dialect()
    if dialect not in _SUPPORTED_DIALECTS:
        raise ValueError(
            f'Staged validation only supports postgres and bigquery, got {dialect!r}'
        )
    return cast('StagedDialect', dialect)


def _resolve_effective_mode(
    mode: modes.Replace,
    config: StagedValidationConfig,
) -> modes.Replace:
    updates: dict[str, Any] = {}
    if config.allow_empty_snapshot is not None:
        updates['allow_empty_snapshot'] = config.allow_empty_snapshot
    if config.writer_lock is not None:
        updates['writer_lock'] = config.writer_lock
    return replace(mode, **updates) if updates else mode


def _resolve_strategy(
    dialect: StagedDialect,
    config: StagedValidationConfig,
    mode: modes.Replace,
    target: Table,
    snapshot_before: Mapping[str, Any],
) -> StagedStrategy:
    if dialect == 'bigquery':
        return 'bigquery_atomic'
    if config.publication_strategy == 'swap':
        return 'swap'
    if config.publication_strategy == 'in_place':
        if not snapshot_before.get('exists'):
            raise ValueError(f'Table {target} does not exist')
        return 'in_place'
    if snapshot_before.get('exists') or mode.reader_safe or mode.truncate:
        return 'in_place'
    return 'create'


def _validate_check_connections(
    config: StagedValidationConfig,
    target: Table,
) -> None:
    for check in (*config.pre_publish_checks, *config.post_publish_checks):
        if check.conn_id is not None and check.conn_id != target.conn_id:
            raise ValueError(
                f'Check {check.name!r} targets connection {check.conn_id!r}, '
                f'but destination table uses {target.conn_id!r}'
            )


def _resolve_default_project(
    dst_backend: Any,  # noqa: ANN401
    dialect: StagedDialect,
    snapshot_before: Mapping[str, Any],
) -> str | None:
    if dialect != 'bigquery':
        return None
    proj = getattr(dst_backend, 'project', None) or getattr(
        dst_backend, 'project_id', None
    )
    if isinstance(proj, str) and proj:
        return proj
    tid = snapshot_before.get('table_id')
    if isinstance(tid, str):
        parts = tid.split('.')
        if len(parts) == 3 and parts[0]:  # noqa: PLR2004
            return parts[0]
    return None


@dataclass(frozen=True, slots=True)
class _CheckRunContext:
    dst_backend: Any
    target: Table
    candidate: Table
    dialect: StagedDialect
    default_project: str | None
    context: Mapping[str, Any] | None
    operator_template_vars: Mapping[str, Any] | None
    jinja_env: object
    deadline: float | None
    candidate_label: str
    target_label: str


def _execute_check_query(
    check: StagedCheck,
    check_sql: str,
    run_ctx: _CheckRunContext,
    eff_timeout: float | None,
) -> list[tuple[Any, ...]]:
    if run_ctx.dialect == 'postgres':
        return cast(
            'list[tuple[Any, ...]]',
            run_ctx.dst_backend.run_staged_check(
                check_sql,
                params=check.query_params,
                timeout_seconds=eff_timeout,
                lock_timeout=check.lock_timeout,
                statement_timeout=check.statement_timeout,
            ),
        )
    return cast(
        'list[tuple[Any, ...]]',
        run_ctx.dst_backend.run_staged_check(
            check_sql,
            params=check.query_params,
            timeout_seconds=eff_timeout,
            job_timeout_ms=check.job_timeout_ms,
            maximum_bytes_billed=check.maximum_bytes_billed,
            location=check.location,
            priority=check.priority,
        ),
    )


def _run_check_phase(
    checks: Sequence[StagedCheck],
    *,
    phase: modes.CheckPhase,
    run_ctx: _CheckRunContext,
    promoted: bool,
    prior_results: Sequence[CheckExecutionResult],
) -> list[CheckExecutionResult]:
    results: list[CheckExecutionResult] = []
    relation = (
        run_ctx.candidate_label if phase == 'pre_publish' else run_ctx.target_label
    )
    for check in checks:
        t0 = time.monotonic()
        eff_timeout = _effective_check_timeout(check, run_ctx.deadline)
        if eff_timeout is not None and eff_timeout <= 0:
            msg = (
                f'Post-publish check {check.name!r} timed out after target '
                f'{run_ctx.target_label!r} was already promoted (deadline exceeded)'
                if phase == 'post_publish'
                else f'Validation deadline exceeded before check {check.name!r}'
            )
            res = CheckExecutionResult(
                name=check.name,
                phase=phase,
                passed=False,
                relation=relation,
                duration_seconds=0.0,
                error=msg,
                timed_out=True,
            )
            results.append(res)
            raise StagedCheckTimeoutError(
                msg,
                timeout_seconds=0.0,
                phase=phase,
                check_name=check.name,
                candidate_table=run_ctx.candidate_label,
                target_table=run_ctx.target_label,
                promoted=promoted,
                results=tuple((*prior_results, *results)),
            )

        check_sql, _ = render_staged_check_sql(
            check,
            target=run_ctx.target,
            candidate=run_ctx.candidate,
            dialect=run_ctx.dialect,
            context=run_ctx.context,
            operator_template_vars=run_ctx.operator_template_vars,
            jinja_env=run_ctx.jinja_env,
            default_project=run_ctx.default_project,
        )
        try:
            rows = _execute_check_query(check, check_sql, run_ctx, eff_timeout)
        except Exception as exc:
            dur = time.monotonic() - t0
            if _is_timeout_error(exc):
                msg = (
                    f'Post-publish check {check.name!r} timed out after target '
                    f'{run_ctx.target_label!r} was already promoted ({dur:.2f}s)'
                    if phase == 'post_publish'
                    else f'Staged check {check.name!r} timed out after {dur:.2f}s'
                )
                results.append(
                    CheckExecutionResult(
                        name=check.name,
                        phase=phase,
                        passed=False,
                        relation=relation,
                        duration_seconds=dur,
                        error=msg,
                        timed_out=True,
                    )
                )
                raise StagedCheckTimeoutError(
                    msg,
                    timeout_seconds=eff_timeout,
                    phase=phase,
                    check_name=check.name,
                    candidate_table=run_ctx.candidate_label,
                    target_table=run_ctx.target_label,
                    promoted=promoted,
                    results=tuple((*prior_results, *results)),
                ) from exc
            raise

        now = time.monotonic()
        dur = now - t0
        if (eff_timeout is not None and dur > eff_timeout) or (
            run_ctx.deadline is not None and now > run_ctx.deadline
        ):
            msg = (
                f'Post-publish check {check.name!r} timed out after target '
                f'{run_ctx.target_label!r} was already promoted ({dur:.2f}s)'
                if phase == 'post_publish'
                else f'Staged check {check.name!r} timed out after {dur:.2f}s'
            )
            results.append(
                CheckExecutionResult(
                    name=check.name,
                    phase=phase,
                    passed=False,
                    relation=relation,
                    duration_seconds=dur,
                    error=msg,
                    timed_out=True,
                )
            )
            raise StagedCheckTimeoutError(
                msg,
                timeout_seconds=eff_timeout,
                phase=phase,
                check_name=check.name,
                candidate_table=run_ctx.candidate_label,
                target_table=run_ctx.target_label,
                promoted=promoted,
                results=tuple((*prior_results, *results)),
            )
        first_row = tuple(rows[0]) if rows else None
        if not first_row or not all(first_row):
            reason = (
                'returned zero rows'
                if not first_row
                else f'failed with row {first_row!s}'
            )
            msg = (
                f'Post-publish check {check.name!r} failed after target '
                f'{run_ctx.target_label!r} was already promoted: {reason}'
                if phase == 'post_publish'
                else f'Staged check {check.name!r} {reason}'
            )
            results.append(
                CheckExecutionResult(
                    name=check.name,
                    phase=phase,
                    passed=False,
                    relation=relation,
                    duration_seconds=dur,
                    row=first_row,
                    error=msg,
                )
            )
            raise StagedCheckFailedError(
                msg,
                row=first_row,
                sql_executed=check_sql,
                phase=phase,
                check_name=check.name,
                candidate_table=run_ctx.candidate_label,
                target_table=run_ctx.target_label,
                promoted=promoted,
                results=tuple((*prior_results, *results)),
            )

        results.append(
            CheckExecutionResult(
                name=check.name,
                phase=phase,
                passed=True,
                relation=relation,
                duration_seconds=dur,
                row=first_row,
            )
        )
    return results


def _cleanup_candidate(
    dst_backend: Any,  # noqa: ANN401
    candidate: Table,
    *,
    dialect: StagedDialect,
    strategy: StagedStrategy,
    promoted: bool,
    cleanup_on_failure: bool,
    log: Any,  # noqa: ANN401
) -> bool:
    if not promoted and not cleanup_on_failure:
        return False
    if strategy == 'swap' and promoted:
        return True
    is_pg_session_temp = (
        dialect == 'postgres'
        and candidate.temporary
        and candidate.temporary_mode == 'session'
    )
    if is_pg_session_temp and not promoted:
        # Session rollback drops uncommitted session-temp candidate cleanly.
        return True
    try:
        dst_backend.drop_table(candidate)
    except Exception as exc:  # noqa: BLE001 - cleanup must never mask primary error
        msg = redact_secret_text(f'Failed to drop staging candidate {candidate}: {exc}')
        if log is not None and callable(getattr(log, 'warning', None)):
            log.warning('%s', msg)
        else:
            _logger.warning('%s', msg)
        return False
    return True


def _materialize_candidate(  # noqa: PLR0913
    dst_backend: Any,  # noqa: ANN401
    sql: str,
    candidate: Table,
    *,
    target: Table,
    dialect: StagedDialect,
    mode: modes.Replace,
    strategy: StagedStrategy,
    params: Mapping[str, Any] | None,
    schema_contract: SchemaContract | None,
    materialize_fn: Callable[
        [Table], tuple[int, list[str], int | None, tuple[str, ...]]
    ]
    | None,
) -> tuple[int, list[str], int | None, tuple[str, ...]]:
    if materialize_fn is not None:
        return materialize_fn(candidate)
    if dialect == 'postgres':
        staged_rows, matched_cols, warnings = dst_backend.materialize_staged_candidate(
            sql,
            candidate,
            target=target,
            mode=mode,
            params=params,
            schema_contract=schema_contract,
            project_to_target=(strategy != 'swap'),
        )
        return staged_rows, matched_cols, None, warnings
    staged_rows, bytes_processed, warnings = dst_backend.materialize_staged_candidate(
        sql,
        candidate,
        target=target,
        mode=mode,
        params=params,
        schema_contract=schema_contract,
    )
    return staged_rows, [], bytes_processed, warnings


def _promote_candidate(  # noqa: PLR0913
    dst_backend: Any,  # noqa: ANN401
    candidate: Table,
    target: Table,
    *,
    dialect: StagedDialect,
    mode: modes.Replace,
    strategy: StagedStrategy,
    cols: Sequence[str],
    staged_rows: int,
    snapshot_before: Mapping[str, Any],
    expected_oid: int | None,
) -> tuple[int, int | None]:
    if dialect == 'postgres':
        rows_loaded = cast(
            'int',
            dst_backend.promote_staged_candidate(
                candidate,
                target,
                mode=mode,
                strategy=strategy,
                cols=cols,
                staged_rows=staged_rows,
                expected_oid=expected_oid,
            ),
        )
        return rows_loaded, None
    rows_loaded, promo_bytes = cast(
        'tuple[int, int | None]',
        dst_backend.promote_staged_candidate(
            candidate,
            target,
            mode=mode,
            expected_snapshot=snapshot_before,
            staged_rows=staged_rows,
        ),
    )
    return rows_loaded, promo_bytes


def _finalize_post_publish(
    checks: Sequence[StagedCheck],
    *,
    run_ctx: _CheckRunContext,
    base_result: StagedPublishResult,
) -> StagedPublishResult:
    try:
        post_results = _run_check_phase(
            checks,
            phase='post_publish',
            run_ctx=run_ctx,
            promoted=True,
            prior_results=base_result.pre_publish_results,
        )
    except StagedValidationError as exc:
        exc.publish_result = replace(
            base_result,
            post_publish_results=tuple(
                r for r in exc.results if r.phase == 'post_publish'
            ),
        )
        raise
    except Exception as exc:
        raise StagedValidationError(
            f'Post-publish validation raised {type(exc).__name__} after target '
            f'{run_ctx.target_label!r} was already promoted: {exc}',
            phase='post_publish',
            candidate_table=run_ctx.candidate_label,
            target_table=run_ctx.target_label,
            promoted=True,
            results=base_result.pre_publish_results,
            publish_result=base_result,
        ) from exc
    return replace(base_result, post_publish_results=tuple(post_results))


def execute_staged_replace(  # noqa: PLR0913
    *,
    src_backend: Any,  # noqa: ANN401, ARG001
    dst_backend: Any,  # noqa: ANN401
    sql: str,
    target: Table,
    mode: modes.Replace,
    config: StagedValidationConfig,
    context: Mapping[str, Any] | None = None,
    task_id: str = 'airsql',
    definition: Any = None,  # noqa: ANN401
    params: Mapping[str, Any] | None = None,
    schema_contract: SchemaContract | None = None,
    operator_template_vars: Mapping[str, Any] | None = None,
    jinja_env: object = None,
    materialize_fn: Callable[
        [Table], tuple[int, list[str], int | None, tuple[str, ...]]
    ]
    | None = None,
    log: Any = None,  # noqa: ANN401
    routing_decision: Any = None,  # noqa: ANN401
) -> StagedPublishResult:
    """Execute a Replace write into an isolated candidate, validate, and promote."""
    t0 = time.monotonic()
    dialect = _resolve_dialect(dst_backend, target)
    _validate_check_connections(config, target)
    eff_mode = _resolve_effective_mode(mode, config)
    _validate_strategy_for_mode(config.publication_strategy, eff_mode)

    attempt = AttemptStagingIdentity.from_context(context, fallback_task_id=task_id)
    snapshot_before: dict[str, Any] = dict(dst_backend.capture_target_snapshot(target))
    strategy = _resolve_strategy(dialect, config, eff_mode, target, snapshot_before)
    default_project = _resolve_default_project(dst_backend, dialect, snapshot_before)
    candidate = build_candidate_table(
        target,
        attempt,
        dialect=dialect,
        strategy=strategy,
        staging_schema=config.staging_schema,
        staging_dataset=config.staging_dataset,
        default_project=default_project,
    )
    candidate_label = (
        candidate.bigquery_table_id(default_project=default_project)
        if dialect == 'bigquery'
        else str(candidate)
    )
    target_label = (
        target.bigquery_table_id(default_project=default_project)
        if dialect == 'bigquery'
        else str(target)
    )
    deadline = (
        time.monotonic() + config.validation_timeout
        if config.validation_timeout is not None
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
        candidate_label=candidate_label,
        target_label=target_label,
    )

    is_pg_session_temp = (
        dialect == 'postgres'
        and candidate.temporary
        and candidate.temporary_mode == 'session'
    )
    use_session = dialect == 'postgres' and (
        is_pg_session_temp
        or (
            strategy in {'in_place', 'swap'}
            and eff_mode.writer_lock == 'fail_fast'
            and bool(snapshot_before.get('exists'))
        )
    )
    session_cm = dst_backend.session() if use_session else contextlib.nullcontext()

    promoted = False
    cleaned_up = False
    pre_results: list[CheckExecutionResult] = []
    approval_verification: ApprovalVerification | None = None
    staged_rows = 0
    rows_loaded = 0
    bytes_processed: int | None = None
    warnings: tuple[str, ...] = ()

    with session_cm:
        lock_oid: int | None = None
        if (
            dialect == 'postgres'
            and use_session
            and eff_mode.writer_lock == 'fail_fast'
            and snapshot_before.get('exists')
        ):
            lock_oid = cast('int', dst_backend.acquire_replace_lock(target, eff_mode))

        try:
            staged_rows, matched_cols, bytes_processed, warnings = (
                _materialize_candidate(
                    dst_backend,
                    sql,
                    candidate,
                    target=target,
                    dialect=dialect,
                    mode=eff_mode,
                    strategy=strategy,
                    params=params,
                    schema_contract=schema_contract,
                    materialize_fn=materialize_fn,
                )
            )
            pre_results = _run_check_phase(
                config.pre_publish_checks,
                phase='pre_publish',
                run_ctx=run_ctx,
                promoted=False,
                prior_results=(),
            )
            approval_verification = verify_staged_approval(
                config,
                definition=definition,
                rendered_sql=sql,
                target=target,
                mode=eff_mode,
                context=context,
                routing_decision=routing_decision,
                parameters=params,
            )
            expected_oid = (
                lock_oid if lock_oid is not None else snapshot_before.get('oid')
            )
            rows_loaded, promo_bytes = _promote_candidate(
                dst_backend,
                candidate,
                target,
                dialect=dialect,
                mode=eff_mode,
                strategy=strategy,
                cols=matched_cols,
                staged_rows=staged_rows,
                snapshot_before=snapshot_before,
                expected_oid=expected_oid,
            )
            if promo_bytes is not None:
                bytes_processed = (bytes_processed or 0) + promo_bytes
            promoted = True
        finally:
            cleaned_up = _cleanup_candidate(
                dst_backend,
                candidate,
                dialect=dialect,
                strategy=strategy,
                promoted=promoted,
                cleanup_on_failure=config.cleanup_on_failure,
                log=log,
            )

    summary = modes.OperationSummary(
        operation_type='staged_replace',
        rows_extracted=staged_rows,
        rows_loaded=rows_loaded,
        duration_seconds=time.monotonic() - t0,
        format_used='sql',
        validation_warnings=warnings,
        bytes_processed=bytes_processed,
    )
    base_result = StagedPublishResult(
        target_table=target_label,
        candidate_table=candidate_label,
        attempt=attempt,
        strategy=strategy,
        promoted=promoted,
        cleaned_up=cleaned_up,
        summary=summary,
        pre_publish_results=tuple(pre_results),
        post_publish_results=(),
        approval_verification=approval_verification,
        target_snapshot_before=snapshot_before,
    )
    return _finalize_post_publish(
        config.post_publish_checks,
        run_ctx=run_ctx,
        base_result=base_result,
    )
