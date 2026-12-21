"""Catalog-qualified Trino federation planning without eager provider imports.

This module validates Trino catalog mappings, write targets, and catalog-aware
SQL rewrites without importing ``trino``, ``airflow.providers.trino``, or
``sqlglot`` at module load time.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from airsql.backends.trino import quote_trino_identifier
from airsql.planner.capabilities import (
    CapabilityState,
    EffectiveCapabilities,
    EngineKind,
    FederationMapping,
    FederationMechanism,
    FederationSourceType,
    _reject_secret,
    _require_non_empty,
    redact_secrets,
)
from airsql.planner.policies import MovementMode, PlannerPolicy

if TYPE_CHECKING:
    from collections.abc import Mapping

    from airsql.analysis.types import AnalysisDialect
    from airsql.modes import LoadStrategy, WriteMode
    from airsql.planner.capabilities import WriteModeKind
    from airsql.table import Table

__all__ = [
    'TrinoCatalogMapping',
    'TrinoCatalogPlan',
    'TrinoCatalogPlanError',
    'TrinoCatalogRejection',
    'TrinoCatalogRejectionCode',
    'build_trino_qualified_table',
    'plan_trino_catalog_source',
    'rewrite_sql_with_trino_catalogs',
    'validate_trino_write_target',
]

_MAX_TABLE_PARTS = 3
_TWO_TABLE_PARTS = 2
_INSTALL_TRINO_HINT = 'Install the optional extra: pip install "airsql[trino]"'


class TrinoCatalogRejectionCode(StrEnum):
    """Machine-readable reasons Trino catalog planning rejected a source or target."""

    MISSING_TRINO_EXTRA = 'missing_trino_extra'
    TARGET_NOT_TRINO = 'target_not_trino'
    MISSING_CATALOG_MAPPING = 'missing_catalog_mapping'
    UNAPPROVED_CATALOG_MAPPING = 'unapproved_catalog_mapping'
    INVALID_CATALOG_IDENTIFIER = 'invalid_catalog_identifier'
    MOVEMENT_DENIED = 'movement_denied'
    FEDERATION_DISABLED = 'federation_disabled'
    UNSUPPORTED_WRITE_MODE = 'unsupported_write_mode'
    READ_ONLY_TARGET = 'read_only_target'


def _validate_catalog_part(value: str, field_name: str) -> str:
    cleaned = _require_non_empty(value, field_name)
    _reject_secret(cleaned, field_name)
    if '.' in cleaned:
        raise ValueError(f'{field_name} must not contain dots: {cleaned!r}')
    quote_trino_identifier(cleaned)
    return cleaned


@dataclass(frozen=True, slots=True, kw_only=True)
class TrinoCatalogMapping:
    """Approved mapping from a source connection to a Trino catalog reference."""

    source_conn_id: str
    trino_conn_id: str
    catalog: str
    schema: str | None = None
    table: str | None = None
    approved: bool = True
    read_only: bool = True

    def __post_init__(self) -> None:
        source_conn_id = _require_non_empty(self.source_conn_id, 'source_conn_id')
        trino_conn_id = _require_non_empty(self.trino_conn_id, 'trino_conn_id')
        _reject_secret(source_conn_id, 'source_conn_id')
        _reject_secret(trino_conn_id, 'trino_conn_id')
        catalog = _validate_catalog_part(self.catalog, 'catalog')
        schema = (
            _validate_catalog_part(self.schema, 'schema')
            if self.schema is not None
            else None
        )
        table = (
            _validate_catalog_part(self.table, 'table')
            if self.table is not None
            else None
        )
        object.__setattr__(self, 'source_conn_id', source_conn_id)
        object.__setattr__(self, 'trino_conn_id', trino_conn_id)
        object.__setattr__(self, 'catalog', catalog)
        object.__setattr__(self, 'schema', schema)
        object.__setattr__(self, 'table', table)

    def to_federation_mapping(self) -> FederationMapping:
        """Convert this catalog mapping into a planner FederationMapping."""
        return FederationMapping(
            source_conn_id=self.source_conn_id,
            target_conn_id=self.trino_conn_id,
            federation_conn_id=self.trino_conn_id,
            mechanism=FederationMechanism.TRINO_CATALOG,
            source_type=FederationSourceType.TRINO_CATALOG_SOURCE,
            approved=self.approved,
            read_only=self.read_only,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'source_conn_id': self.source_conn_id,
            'trino_conn_id': self.trino_conn_id,
            'catalog': self.catalog,
            'schema': self.schema,
            'table': self.table,
            'approved': self.approved,
            'read_only': self.read_only,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class TrinoCatalogRejection:
    """Sanitized explanation for one Trino catalog rejection."""

    code: TrinoCatalogRejectionCode
    message: str
    remediation: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'code', TrinoCatalogRejectionCode(self.code))
        object.__setattr__(self, 'message', redact_secrets(self.message))
        if self.remediation is not None:
            object.__setattr__(self, 'remediation', redact_secrets(self.remediation))

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'code': self.code.value,
            'message': self.message,
            'remediation': self.remediation,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class TrinoCatalogPlan:
    """Outcome of planning a Trino catalog source or validating a write target."""

    binding_name: str
    is_allowed: bool
    trino_conn_id: str
    catalog: str | None = None
    schema: str | None = None
    table: str | None = None
    qualified_table_sql: str | None = None
    rejections: tuple[TrinoCatalogRejection, ...] = ()
    warnings: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'warnings',
            tuple(redact_secrets(warning) for warning in self.warnings),
        )

    def require_allowed(self) -> TrinoCatalogPlan:
        """Return self when allowed or raise TrinoCatalogPlanError."""
        if not self.is_allowed:
            raise TrinoCatalogPlanError(self)
        return self

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary representation."""
        return {
            'binding_name': self.binding_name,
            'is_allowed': self.is_allowed,
            'trino_conn_id': self.trino_conn_id,
            'catalog': self.catalog,
            'schema': self.schema,
            'table': self.table,
            'qualified_table_sql': self.qualified_table_sql,
            'rejections': [rejection.to_dict() for rejection in self.rejections],
            'warnings': list(self.warnings),
        }

    def explain(self) -> str:
        """Return a deterministic, redacted human-readable summary."""
        status = 'allowed' if self.is_allowed else 'rejected'
        lines = [
            f'Trino catalog plan for {self.binding_name!r} '
            f'(conn={self.trino_conn_id!r}): {status}'
        ]
        if self.qualified_table_sql is not None:
            lines.append(f'  qualified_table: {self.qualified_table_sql}')
        for rejection in self.rejections:
            line = f'  - {rejection.code.value}: {rejection.message}'
            if rejection.remediation is not None:
                line += f' (remediation: {rejection.remediation})'
            lines.append(line)
        lines.extend(f'  warning: {warning}' for warning in self.warnings)
        return redact_secrets('\n'.join(lines))


class TrinoCatalogPlanError(ValueError):
    """Raised when a TrinoCatalogPlan is rejected."""

    def __init__(self, plan: TrinoCatalogPlan) -> None:
        self.plan = plan
        super().__init__(plan.explain())


def build_trino_qualified_table(
    catalog: str,
    schema: str | None,
    table: str,
) -> str:
    """Build a double-quoted Trino catalog[.schema].table SQL reference."""
    parts = [
        quote_trino_identifier(_validate_catalog_part(catalog, 'catalog')),
    ]
    if schema is not None:
        parts.append(quote_trino_identifier(_validate_catalog_part(schema, 'schema')))
    parts.append(quote_trino_identifier(_validate_catalog_part(table, 'table')))
    return '.'.join(parts)


def _split_source_table_name(raw_name: str) -> tuple[str | None, str]:
    if not raw_name or not raw_name.strip():
        raise ValueError(f'Invalid source table name: {raw_name!r}')
    parts = raw_name.split('.')
    if len(parts) > _MAX_TABLE_PARTS or any(
        not part or not part.strip() for part in parts
    ):
        raise ValueError(f'Invalid source table name: {raw_name!r}')
    if len(parts) == _MAX_TABLE_PARTS:
        return parts[1].strip(), parts[2].strip()
    if len(parts) == _TWO_TABLE_PARTS:
        return parts[0].strip(), parts[1].strip()
    return None, parts[0].strip()


def _resolve_target_identifier(
    source_table: Table,
    mapping: TrinoCatalogMapping,
) -> tuple[str, str | None, str, str]:
    if mapping.schema is not None and mapping.table is not None:
        schema: str | None = mapping.schema
        table = mapping.table
    else:
        parsed_schema, parsed_table = _split_source_table_name(source_table.table_name)
        schema = mapping.schema if mapping.schema is not None else parsed_schema
        table = mapping.table if mapping.table is not None else parsed_table
    catalog = _validate_catalog_part(mapping.catalog, 'catalog')
    validated_schema = (
        _validate_catalog_part(schema, 'schema') if schema is not None else None
    )
    validated_table = _validate_catalog_part(table, 'table')
    qualified = build_trino_qualified_table(catalog, validated_schema, validated_table)
    return catalog, validated_schema, validated_table, qualified


def _check_policy_and_target(
    target_caps: EffectiveCapabilities,
    policy: PlannerPolicy,
) -> list[TrinoCatalogRejection]:
    rejections: list[TrinoCatalogRejection] = []
    if target_caps.engine_kind is not EngineKind.TRINO:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.TARGET_NOT_TRINO,
                message=(
                    f'Target connection {target_caps.conn_id!r} uses engine '
                    f'{target_caps.engine_kind.value!r}, expected trino'
                ),
            )
        )
    if target_caps.provider_available is CapabilityState.UNSUPPORTED:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.MISSING_TRINO_EXTRA,
                message=(
                    f'Trino provider modules are unavailable for '
                    f'{target_caps.conn_id!r}'
                ),
                remediation=_INSTALL_TRINO_HINT,
            )
        )
    if policy.movement is MovementMode.DENY:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.MOVEMENT_DENIED,
                message='Trino catalog federation is denied by movement policy',
            )
        )
    if not policy.allow_federation:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.FEDERATION_DISABLED,
                message='Federated queries are disabled by planner policy',
            )
        )
    return rejections


def _check_mapping_binding(
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: TrinoCatalogMapping | None,
) -> list[TrinoCatalogRejection]:
    if mapping is None:
        return [
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.MISSING_CATALOG_MAPPING,
                message=(
                    f'No TrinoCatalogMapping declared for source '
                    f'{source_caps.conn_id!r} on target {target_caps.conn_id!r}'
                ),
                remediation='Provide an approved TrinoCatalogMapping entry.',
            )
        ]
    rejections: list[TrinoCatalogRejection] = []
    if not mapping.approved:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.UNAPPROVED_CATALOG_MAPPING,
                message=(
                    f'TrinoCatalogMapping for {mapping.source_conn_id!r} -> '
                    f'{mapping.trino_conn_id!r} is not approved'
                ),
            )
        )
    if source_caps.conn_id != mapping.source_conn_id:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.MISSING_CATALOG_MAPPING,
                message=(
                    f'TrinoCatalogMapping source_conn_id {mapping.source_conn_id!r} '
                    f'does not match source {source_caps.conn_id!r}'
                ),
            )
        )
    if target_caps.conn_id != mapping.trino_conn_id:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.MISSING_CATALOG_MAPPING,
                message=(
                    f'TrinoCatalogMapping trino_conn_id {mapping.trino_conn_id!r} '
                    f'does not match target {target_caps.conn_id!r}'
                ),
            )
        )
    return rejections


def plan_trino_catalog_source(
    *,
    binding_name: str,
    source_table: Table,
    source_caps: EffectiveCapabilities,
    target_caps: EffectiveCapabilities,
    mapping: TrinoCatalogMapping | None,
    policy: PlannerPolicy,
) -> TrinoCatalogPlan:
    """Validate and resolve a catalog-qualified Trino reference for a source table."""
    rejections = [
        *_check_policy_and_target(target_caps, policy),
        *_check_mapping_binding(source_caps, target_caps, mapping),
    ]
    catalog: str | None = None
    schema: str | None = None
    table: str | None = None
    qualified_table_sql: str | None = None

    if mapping is not None:
        try:
            catalog, schema, table, qualified_table_sql = _resolve_target_identifier(
                source_table, mapping
            )
        except ValueError as exc:
            rejections.append(
                TrinoCatalogRejection(
                    code=TrinoCatalogRejectionCode.INVALID_CATALOG_IDENTIFIER,
                    message=str(exc),
                )
            )
            qualified_table_sql = None

    is_allowed = not rejections and qualified_table_sql is not None
    return TrinoCatalogPlan(
        binding_name=binding_name,
        is_allowed=is_allowed,
        trino_conn_id=target_caps.conn_id,
        catalog=catalog,
        schema=schema,
        table=table,
        qualified_table_sql=qualified_table_sql if is_allowed else None,
        rejections=tuple(rejections),
    )


def validate_trino_write_target(
    target_caps: EffectiveCapabilities,
    write_mode: WriteMode | LoadStrategy | WriteModeKind | str | None,
) -> TrinoCatalogPlan:
    """Validate that a Trino target connection supports the requested write mode."""
    rejections: list[TrinoCatalogRejection] = []
    if target_caps.engine_kind is not EngineKind.TRINO:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.TARGET_NOT_TRINO,
                message=(
                    f'Target connection {target_caps.conn_id!r} uses engine '
                    f'{target_caps.engine_kind.value!r}, expected trino'
                ),
            )
        )
    if target_caps.is_read_only:
        rejections.append(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.READ_ONLY_TARGET,
                message=f'Trino target {target_caps.conn_id!r} is read-only',
            )
        )
    elif write_mode is not None:
        resolution = target_caps.resolve_write_mode(write_mode)
        if not resolution.state.is_supported:
            rejections.append(
                TrinoCatalogRejection(
                    code=TrinoCatalogRejectionCode.UNSUPPORTED_WRITE_MODE,
                    message=resolution.reason,
                )
            )
    return TrinoCatalogPlan(
        binding_name=target_caps.conn_id,
        is_allowed=not rejections,
        trino_conn_id=target_caps.conn_id,
        rejections=tuple(rejections),
    )


def _invalid_rewrite_plan(plan: TrinoCatalogPlan, message: str) -> TrinoCatalogPlan:
    return TrinoCatalogPlan(
        binding_name=plan.binding_name,
        is_allowed=False,
        trino_conn_id=plan.trino_conn_id,
        catalog=plan.catalog,
        schema=plan.schema,
        table=plan.table,
        rejections=(
            *plan.rejections,
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.INVALID_CATALOG_IDENTIFIER,
                message=message,
            ),
        ),
        warnings=plan.warnings,
    )


def _append_plan_replacements(
    *,
    key_name: str,
    plan: TrinoCatalogPlan,
    sources: Mapping[str, Table],
    seen_keys: set[str],
    replacements: list[tuple[str | Table, Any]],
    table_identifier_cls: type[Any],
) -> None:
    if not plan.is_allowed:
        raise TrinoCatalogPlanError(plan)
    if plan.table is None:
        raise TrinoCatalogPlanError(
            _invalid_rewrite_plan(
                plan,
                f'Cannot rewrite Trino binding {plan.binding_name!r}: table is missing',
            )
        )
    if plan.catalog is not None and plan.schema is None:
        raise TrinoCatalogPlanError(
            _invalid_rewrite_plan(
                plan,
                f'Cannot rewrite Trino binding {plan.binding_name!r}: '
                'schema is required when catalog is set',
            )
        )
    target_id = table_identifier_cls(
        catalog=plan.catalog,
        schema=plan.schema,
        name=plan.table,
        quoted_catalog=plan.catalog is not None,
        quoted_schema=plan.schema is not None,
        quoted_name=True,
    )
    for binding in (key_name, plan.binding_name):
        if binding and binding not in seen_keys:
            seen_keys.add(binding)
            replacements.append((binding, target_id))
        source_table = sources.get(binding)
        if source_table is not None:
            table_key = f'table:{source_table.conn_id}:{source_table.table_name}'
            if table_key not in seen_keys:
                seen_keys.add(table_key)
                replacements.append((source_table, target_id))


def rewrite_sql_with_trino_catalogs(
    sql: str,
    catalog_plans: Mapping[str, TrinoCatalogPlan],
    *,
    sources: Mapping[str, Table] | None = None,
    execution_dialect: AnalysisDialect = 'postgres',
) -> str:
    """Rewrite logical or physical table references to Trino catalog identifiers."""
    if not catalog_plans:
        return sql
    from airsql.analysis import rewrite_sql_tables  # noqa: PLC0415
    from airsql.analysis.types import TableIdentifier  # noqa: PLC0415

    source_map = sources or {}
    seen_keys: set[str] = set()
    replacements: list[tuple[str | Table, Any]] = []
    for key_name, plan in catalog_plans.items():
        _append_plan_replacements(
            key_name=key_name,
            plan=plan,
            sources=source_map,
            seen_keys=seen_keys,
            replacements=replacements,
            table_identifier_cls=TableIdentifier,
        )
    if not replacements:
        return sql
    result = rewrite_sql_tables(
        sql,
        replacements,
        dialect=execution_dialect,
        preserve_implicit_alias=True,
    )
    return result.rewritten_sql
