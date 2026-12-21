"""Declarative SCD Type 2 planning and SQL builders for PostgreSQL and BigQuery."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, LiteralString, cast

from airsql.modes import normalize_scd2_timestamp, validate_scd2_identifier

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from psycopg.sql import Composable, Composed

    from airsql import modes

_EFF_AT_COL = '_airsql_scd2_eff_at'
_ACTION_COL = '_airsql_scd2_action'
_OP_COL = '_airsql_scd2_op'
_RN_COL = '_airsql_scd2_rn'
_INTERNAL_COLUMNS: frozenset[str] = frozenset({
    _EFF_AT_COL,
    _ACTION_COL,
    _OP_COL,
    _RN_COL,
})

_BQ_TABLE_ID_RE = re.compile(r'^[A-Za-z0-9_.\-]+$')
_BQ_PARTITION_TRUNC_TYPES: frozenset[str] = frozenset({'HOUR', 'MONTH', 'YEAR'})


class SCD2Error(ValueError):
    """Base error for declarative SCD Type 2 operations."""


class SCD2ValidationError(SCD2Error):
    """Raised when an SCD2 configuration, schema, or input row is invalid."""


class SCD2DuplicateKeyError(SCD2Error):
    """Raised when duplicate business keys are found under policy 'error'."""


class SCD2LateArrivalError(SCD2Error):
    """Raised when late-arriving rows are found under policy 'error'."""


_BQ_ERROR_MARKERS: tuple[tuple[str, type[SCD2Error]], ...] = (
    ('AIRSQL_SCD2_DUPLICATE_KEY_ERROR:', SCD2DuplicateKeyError),
    ('AIRSQL_SCD2_LATE_ARRIVAL_ERROR:', SCD2LateArrivalError),
    ('AIRSQL_SCD2_VALIDATION_ERROR:', SCD2ValidationError),
)


@dataclass(frozen=True, slots=True)
class ResolvedSCD2Plan:
    """Resolved column layout and temporal policy for an SCD2 write."""

    business_keys: tuple[str, ...]
    tracked_columns: tuple[str, ...]
    data_columns: tuple[str, ...]
    history_columns: tuple[str, ...]
    all_target_columns: tuple[str, ...]
    valid_from_column: str
    valid_to_column: str
    is_current_column: str | None
    open_valid_to_iso: str | None
    effective_at_iso: str | None
    effective_at_column: str | None
    duplicate_key_policy: modes.SCD2DuplicateKeyPolicy
    late_arrival_policy: modes.SCD2LateArrivalPolicy
    deduplicate_order_by: tuple[str, ...] | None
    target_exists: bool


@dataclass(frozen=True, slots=True)
class PostgresSCD2Statements:
    """Ordered PostgreSQL SQL statements for executing a resolved SCD2 plan."""

    create_raw: Composed
    check_null_keys: Composed
    check_null_effective_at: Composed | None
    check_open_bound: Composed | None
    check_duplicate_keys: Composed | None
    create_stage: Composed
    create_target_col_defs: tuple[tuple[str, str], ...]
    initial_insert: Composed | None
    lock_target: Composed | None
    check_late_arrival: Composed | None
    delete_late_arrival: Composed | None
    create_actions: Composed | None
    close_superseded: Composed | None
    insert_versions: Composed | None


def _validate_source_columns(
    mode: modes.SCD2, source_columns: Sequence[str]
) -> tuple[str, ...]:
    if isinstance(source_columns, (str, bytes, bytearray)):
        raise SCD2ValidationError('source_columns must be a sequence of column names')
    src_cols = tuple(source_columns)
    if not src_cols:
        raise SCD2ValidationError('source_columns must not be empty')
    seen: set[str] = set()
    for col in src_cols:
        if col in seen:
            raise SCD2ValidationError(
                f'source_columns contains duplicate column {col!r}'
            )
        seen.add(col)

    forbidden_src: set[str] = set(_INTERNAL_COLUMNS)
    forbidden_src.add(mode.valid_to_column)
    if mode.is_current_column is not None:
        forbidden_src.add(mode.is_current_column)
    if mode.effective_at_column != mode.valid_from_column:
        forbidden_src.add(mode.valid_from_column)
    collisions = sorted(seen & forbidden_src)
    if collisions:
        raise SCD2ValidationError(
            f'source_columns collide with managed or internal SCD2 columns: {collisions}'
        )

    required_src = (
        *mode.business_keys,
        *(mode.tracked_columns or ()),
        *((mode.effective_at_column,) if mode.effective_at_column is not None else ()),
        *(mode.deduplicate_order_by or ()),
    )
    missing = sorted(dict.fromkeys(c for c in required_src if c not in seen))
    if missing:
        raise SCD2ValidationError(
            f'source_columns missing required SCD2 column(s): {missing}'
        )
    return src_cols


def _resolve_data_columns(
    mode: modes.SCD2,
    src_cols: tuple[str, ...],
    history_columns: tuple[str, ...],
    target_columns: Sequence[str] | None,
) -> tuple[tuple[str, ...], bool]:
    history_set = set(history_columns)
    if target_columns is None:
        bk_set = set(mode.business_keys)
        explicit_tracked_set = set(mode.tracked_columns or ())
        control_only: set[str] = set()
        if mode.effective_at_column is not None:
            control_only.add(mode.effective_at_column)
        if mode.deduplicate_order_by is not None:
            control_only.update(
                c
                for c in mode.deduplicate_order_by
                if c not in bk_set and c not in explicit_tracked_set
            )
        excluded = history_set | control_only
        return tuple(c for c in src_cols if c not in excluded), False

    tgt_set = set(target_columns)
    missing_history = [c for c in history_columns if c not in tgt_set]
    if missing_history:
        raise SCD2ValidationError(
            f'target_columns missing required SCD2 history column(s): {missing_history}'
        )
    required_tgt = (*mode.business_keys, *(mode.tracked_columns or ()))
    missing_tgt = sorted(dict.fromkeys(c for c in required_tgt if c not in tgt_set))
    if missing_tgt:
        raise SCD2ValidationError(
            f'target_columns missing required SCD2 column(s): {missing_tgt}'
        )
    data_cols = tuple(c for c in src_cols if c in tgt_set and c not in history_set)
    return data_cols, True


def _resolve_effective_timestamps(
    mode: modes.SCD2, default_effective_at: datetime | None
) -> tuple[str | None, str | None]:
    open_iso = (
        None
        if mode.open_valid_to is None
        else normalize_scd2_timestamp(mode.open_valid_to, field_name='open_valid_to')
    )
    if mode.effective_at_column is not None:
        eff_iso: str | None = None
    elif mode.effective_at is not None:
        eff_iso = normalize_scd2_timestamp(mode.effective_at, field_name='effective_at')
    else:
        fallback = (
            default_effective_at
            if default_effective_at is not None
            else datetime.now(UTC)
        )
        eff_iso = normalize_scd2_timestamp(fallback, field_name='effective_at')

    if (
        eff_iso is not None
        and open_iso is not None
        and datetime.fromisoformat(eff_iso) >= datetime.fromisoformat(open_iso)
    ):
        raise SCD2ValidationError(
            'effective_at must be strictly earlier than open_valid_to'
        )
    return eff_iso, open_iso


def resolve_scd2_columns(
    mode: modes.SCD2,
    source_columns: Sequence[str],
    target_columns: Sequence[str] | None = None,
    *,
    default_effective_at: datetime | None = None,
) -> ResolvedSCD2Plan:
    """Resolve source/target columns and timestamps for a declarative SCD2 write."""
    src_cols = _validate_source_columns(mode, source_columns)
    history_columns = (
        (mode.valid_from_column, mode.valid_to_column, mode.is_current_column)
        if mode.is_current_column is not None
        else (mode.valid_from_column, mode.valid_to_column)
    )
    data_columns, target_exists = _resolve_data_columns(
        mode, src_cols, history_columns, target_columns
    )
    data_set = set(data_columns)
    missing_bk = [c for c in mode.business_keys if c not in data_set]
    if missing_bk:
        raise SCD2ValidationError(
            f'business_keys missing from resolved data columns: {missing_bk}'
        )
    bk_set = set(mode.business_keys)
    dedup_set = set(mode.deduplicate_order_by or ())
    tracked_columns = (
        mode.tracked_columns
        if mode.tracked_columns is not None
        else tuple(
            c
            for c in data_columns
            if c not in bk_set and c != mode.effective_at_column and c not in dedup_set
        )
    )
    if not tracked_columns:
        raise SCD2ValidationError(
            'SCD2 requires at least one tracked column outside business_keys'
        )
    eff_iso, open_iso = _resolve_effective_timestamps(mode, default_effective_at)
    return ResolvedSCD2Plan(
        business_keys=mode.business_keys,
        tracked_columns=tracked_columns,
        data_columns=data_columns,
        history_columns=history_columns,
        all_target_columns=(*data_columns, *history_columns),
        valid_from_column=mode.valid_from_column,
        valid_to_column=mode.valid_to_column,
        is_current_column=mode.is_current_column,
        open_valid_to_iso=open_iso,
        effective_at_iso=eff_iso,
        effective_at_column=mode.effective_at_column,
        duplicate_key_policy=mode.duplicate_key_policy,
        late_arrival_policy=mode.late_arrival_policy,
        deduplicate_order_by=mode.deduplicate_order_by,
        target_exists=target_exists,
    )


def _pg_lit(query: str) -> LiteralString:
    return cast('LiteralString', query)


class _PostgresSCD2Builder:
    """Lazy-import wrapper around psycopg.sql to keep module imports SDK-free."""

    def __init__(self, plan: ResolvedSCD2Plan) -> None:
        from psycopg import sql as pg_sql  # noqa: PLC0415

        self._sql = pg_sql
        self._plan = plan

    def open_expr(self) -> Composable:
        if self._plan.open_valid_to_iso is not None:
            return self._sql.SQL('CAST({} AS TIMESTAMPTZ)').format(
                self._sql.Literal(self._plan.open_valid_to_iso)
            )
        return self._sql.SQL('CAST(NULL AS TIMESTAMPTZ)')

    def eff_expr(self, alias: str) -> Composed:
        if self._plan.effective_at_iso is not None:
            return self._sql.SQL('CAST({} AS TIMESTAMPTZ)').format(
                self._sql.Literal(self._plan.effective_at_iso)
            )
        if self._plan.effective_at_column is None:
            raise SCD2ValidationError('SCD2 plan has neither effective_at nor column')
        return self._sql.SQL('CAST({}.{} AS TIMESTAMPTZ)').format(
            self._sql.Identifier(alias),
            self._sql.Identifier(self._plan.effective_at_column),
        )

    def qual_list(self, alias: str, cols: Sequence[str]) -> Composed:
        a = self._sql.Identifier(alias)
        return self._sql.SQL(', ').join(
            self._sql.SQL('{}.{}').format(a, self._sql.Identifier(c)) for c in cols
        )

    def bk_eq(self, left: str, right: str) -> Composed:
        l_id, r_id = self._sql.Identifier(left), self._sql.Identifier(right)
        return self._sql.SQL(' AND ').join(
            self._sql.SQL('{}.{} = {}.{}').format(
                l_id, self._sql.Identifier(c), r_id, self._sql.Identifier(c)
            )
            for c in self._plan.business_keys
        )

    def current_preds(self, alias: str) -> tuple[Composed, Composed]:
        a = self._sql.Identifier(alias)
        if self._plan.is_current_column is not None:
            col = self._sql.Identifier(self._plan.is_current_column)
            return (
                self._sql.SQL('{}.{} IS TRUE').format(a, col),
                self._sql.SQL('{}.{} IS NOT TRUE').format(a, col),
            )
        vt = self._sql.Identifier(self._plan.valid_to_column)
        if self._plan.open_valid_to_iso is None:
            return (
                self._sql.SQL('{}.{} IS NULL').format(a, vt),
                self._sql.SQL('{}.{} IS NOT NULL').format(a, vt),
            )
        open_expr = self.open_expr()
        return (
            self._sql.SQL('{}.{} IS NOT DISTINCT FROM {}').format(a, vt, open_expr),
            self._sql.SQL('{}.{} IS DISTINCT FROM {}').format(a, vt, open_expr),
        )

    def changed_pred(self, src: str, tgt: str) -> Composed:
        s_id, t_id = self._sql.Identifier(src), self._sql.Identifier(tgt)
        return self._sql.SQL(' OR ').join(
            self._sql.SQL('{}.{} IS DISTINCT FROM {}.{}').format(
                s_id, self._sql.Identifier(c), t_id, self._sql.Identifier(c)
            )
            for c in self._plan.tracked_columns
        )

    def late_arrival_where(self, target_ident: Composable) -> Composed:
        is_curr, is_closed = self.current_preds('t')
        return self._sql.SQL(
            'EXISTS (SELECT 1 FROM {target} AS t WHERE {bk_eq} AND {is_curr} AND '
            '(s.{eff} < t.{vf} OR (s.{eff} = t.{vf} AND ({changed})))) '
            'OR EXISTS (SELECT 1 FROM {target} AS t WHERE {bk_eq} AND {is_closed} AND '
            '(s.{eff} < t.{vf} OR (t.{vt} IS NOT NULL AND t.{vt} IS DISTINCT FROM {open_expr} '
            'AND s.{eff} < t.{vt})))'
        ).format(
            target=target_ident,
            bk_eq=self.bk_eq('t', 's'),
            is_curr=is_curr,
            is_closed=is_closed,
            changed=self.changed_pred('s', 't'),
            open_expr=self.open_expr(),
            vf=self._sql.Identifier(self._plan.valid_from_column),
            vt=self._sql.Identifier(self._plan.valid_to_column),
            eff=self._sql.Identifier(_EFF_AT_COL),
        )

    def stage_stmt(self, raw_ident: Composable, stg_ident: Composable) -> Composed:
        r_data = self.qual_list('r', self._plan.data_columns)
        eff_expr = self.eff_expr('r')
        eff = self._sql.Identifier(_EFF_AT_COL)
        if self._plan.duplicate_key_policy != 'deduplicate_latest':
            return self._sql.SQL(
                'CREATE TEMP TABLE {stg} ON COMMIT DROP AS '
                'SELECT {r_data}, {eff_expr} AS {eff} FROM {raw} AS r'
            ).format(
                stg=stg_ident, r_data=r_data, eff_expr=eff_expr, eff=eff, raw=raw_ident
            )

        order_cols = (
            self._plan.deduplicate_order_by
            if self._plan.deduplicate_order_by is not None
            else (
                (self._plan.effective_at_column,)
                if self._plan.effective_at_column is not None
                else ()
            )
        )
        if not order_cols:
            raise SCD2ValidationError(
                "duplicate_key_policy='deduplicate_latest' requires effective_at_column or deduplicate_order_by"
            )
        data_list = self._sql.SQL(', ').join(
            self._sql.Identifier(c) for c in self._plan.data_columns
        )
        part_by = self.qual_list('r', self._plan.business_keys)
        order_by = self._sql.SQL(', ').join(
            self._sql.SQL('r.{} DESC NULLS LAST').format(self._sql.Identifier(c))
            for c in order_cols
        )
        rn = self._sql.Identifier(_RN_COL)
        return self._sql.SQL(
            'CREATE TEMP TABLE {stg} ON COMMIT DROP AS '
            'SELECT {data_list}, {eff} FROM ('
            'SELECT {r_data}, {eff_expr} AS {eff}, '
            'ROW_NUMBER() OVER (PARTITION BY {part_by} ORDER BY {order_by}) AS {rn} '
            'FROM {raw} AS r) AS _airsql_dedup WHERE {rn} = 1'
        ).format(
            stg=stg_ident,
            data_list=data_list,
            eff=eff,
            r_data=r_data,
            eff_expr=eff_expr,
            part_by=part_by,
            order_by=order_by,
            rn=rn,
            raw=raw_ident,
        )

    def build_initial_load(
        self,
        target_ident: Composable,
        stg_ident: Composable,
        raw_col_types: Mapping[str, str] | None,
    ) -> tuple[tuple[tuple[str, str], ...], Composed]:
        types = raw_col_types or {}
        col_defs: list[tuple[str, str]] = [
            (col, types.get(col, 'TEXT')) for col in self._plan.data_columns
        ]
        col_defs.append((self._plan.valid_from_column, 'TIMESTAMPTZ NOT NULL'))
        vt_type = (
            'TIMESTAMPTZ NOT NULL'
            if self._plan.open_valid_to_iso is not None
            else 'TIMESTAMPTZ'
        )
        col_defs.append((self._plan.valid_to_column, vt_type))
        if self._plan.is_current_column is not None:
            col_defs.append((self._plan.is_current_column, 'BOOLEAN NOT NULL'))

        all_cols = self._sql.SQL(', ').join(
            self._sql.Identifier(c) for c in self._plan.all_target_columns
        )
        eff = self._sql.Identifier(_EFF_AT_COL)
        select_parts: list[Composable] = [
            self.qual_list('s', self._plan.data_columns),
            self._sql.SQL('s.{}').format(eff),
            self.open_expr(),
        ]
        if self._plan.is_current_column is not None:
            select_parts.append(self._sql.SQL('TRUE'))
        insert_stmt = self._sql.SQL(
            'INSERT INTO {target} ({all_cols}) SELECT {sel} FROM {stg} AS s'
        ).format(
            target=target_ident,
            all_cols=all_cols,
            sel=self._sql.SQL(', ').join(select_parts),
            stg=stg_ident,
        )
        return tuple(col_defs), insert_stmt

    def build_incremental(
        self,
        target_ident: Composable,
        stg_ident: Composable,
        act_ident: Composable,
    ) -> tuple[
        Composed, Composed | None, Composed | None, Composed, Composed, Composed
    ]:
        lock_stmt = self._sql.SQL(
            'LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE'
        ).format(target=target_ident)
        late_where = self.late_arrival_where(target_ident)
        check_late = (
            self._sql.SQL('SELECT COUNT(*) FROM {stg} AS s WHERE {late_where}').format(
                stg=stg_ident, late_where=late_where
            )
            if self._plan.late_arrival_policy == 'error'
            else None
        )
        delete_late = (
            self._sql.SQL('DELETE FROM {stg} AS s WHERE {late_where}').format(
                stg=stg_ident, late_where=late_where
            )
            if self._plan.late_arrival_policy == 'ignore'
            else None
        )
        eff = self._sql.Identifier(_EFF_AT_COL)
        action = self._sql.Identifier(_ACTION_COL)
        is_curr, _ = self.current_preds('t')
        create_actions = self._sql.SQL(
            'CREATE TEMP TABLE {act} ON COMMIT DROP AS '
            'SELECT {s_data}, s.{eff}, '
            "CASE WHEN t.{vf} IS NULL THEN 'insert' "
            "WHEN ({changed}) THEN 'change' ELSE 'unchanged' END AS {action} "
            'FROM {stg} AS s LEFT JOIN {target} AS t '
            'ON {bk_eq} AND {is_curr}'
        ).format(
            act=act_ident,
            s_data=self.qual_list('s', self._plan.data_columns),
            eff=eff,
            vf=self._sql.Identifier(self._plan.valid_from_column),
            changed=self.changed_pred('s', 't'),
            action=action,
            stg=stg_ident,
            target=target_ident,
            bk_eq=self.bk_eq('t', 's'),
            is_curr=is_curr,
        )
        set_parts: list[Composed] = [
            self._sql.SQL('{} = a.{}').format(
                self._sql.Identifier(self._plan.valid_to_column), eff
            )
        ]
        if self._plan.is_current_column is not None:
            set_parts.append(
                self._sql.SQL('{} = FALSE').format(
                    self._sql.Identifier(self._plan.is_current_column)
                )
            )
        close_superseded = self._sql.SQL(
            'UPDATE {target} AS t SET {sets} FROM {act} AS a '
            "WHERE {bk_eq} AND {is_curr} AND a.{action} = 'change'"
        ).format(
            target=target_ident,
            sets=self._sql.SQL(', ').join(set_parts),
            act=act_ident,
            bk_eq=self.bk_eq('t', 'a'),
            is_curr=is_curr,
            action=action,
        )
        all_cols = self._sql.SQL(', ').join(
            self._sql.Identifier(c) for c in self._plan.all_target_columns
        )
        insert_parts: list[Composable] = [
            self.qual_list('a', self._plan.data_columns),
            self._sql.SQL('a.{}').format(eff),
            self.open_expr(),
        ]
        if self._plan.is_current_column is not None:
            insert_parts.append(self._sql.SQL('TRUE'))
        insert_versions = self._sql.SQL(
            'INSERT INTO {target} ({all_cols}) SELECT {sel} FROM {act} AS a '
            "WHERE a.{action} IN ('insert', 'change')"
        ).format(
            target=target_ident,
            all_cols=all_cols,
            sel=self._sql.SQL(', ').join(insert_parts),
            act=act_ident,
            action=action,
        )
        return (
            lock_stmt,
            check_late,
            delete_late,
            create_actions,
            close_superseded,
            insert_versions,
        )

    def build(
        self,
        target_ident: Composable,
        raw_ident: Composable,
        stg_ident: Composable,
        act_ident: Composable,
        *,
        source_sql: str | Composable,
        raw_col_types: Mapping[str, str] | None = None,
    ) -> PostgresSCD2Statements:
        source_expr: Composable = (
            self._sql.SQL(_pg_lit(source_sql.strip().rstrip(';')))
            if isinstance(source_sql, str)
            else source_sql
        )
        create_raw = self._sql.SQL(
            'CREATE TEMP TABLE {raw} ON COMMIT DROP AS '
            'SELECT * FROM ({src}) AS _airsql_src'
        ).format(raw=raw_ident, src=source_expr)
        null_bk_pred = self._sql.SQL(' OR ').join(
            self._sql.SQL('{} IS NULL').format(self._sql.Identifier(c))
            for c in self._plan.business_keys
        )
        check_null_keys = self._sql.SQL(
            'SELECT COUNT(*) FROM {raw} WHERE {pred}'
        ).format(raw=raw_ident, pred=null_bk_pred)
        check_null_eff = None
        check_open_bound = None
        if self._plan.effective_at_column is not None:
            eff_col = self._sql.Identifier(self._plan.effective_at_column)
            check_null_eff = self._sql.SQL(
                'SELECT COUNT(*) FROM {raw} WHERE {eff_col} IS NULL'
            ).format(raw=raw_ident, eff_col=eff_col)
            if self._plan.open_valid_to_iso is not None:
                check_open_bound = self._sql.SQL(
                    'SELECT COUNT(*) FROM {raw} WHERE CAST({eff_col} AS TIMESTAMPTZ) >= {open_expr}'
                ).format(raw=raw_ident, eff_col=eff_col, open_expr=self.open_expr())
        check_dups = (
            self._sql.SQL(
                'SELECT COUNT(*) FROM (SELECT 1 FROM {raw} GROUP BY {bks} '
                'HAVING COUNT(*) > 1) AS _airsql_dups'
            ).format(
                raw=raw_ident,
                bks=self._sql.SQL(', ').join(
                    self._sql.Identifier(c) for c in self._plan.business_keys
                ),
            )
            if self._plan.duplicate_key_policy == 'error'
            else None
        )
        create_stage = self.stage_stmt(raw_ident, stg_ident)

        if not self._plan.target_exists:
            col_defs, initial_insert = self.build_initial_load(
                target_ident, stg_ident, raw_col_types
            )
            return PostgresSCD2Statements(
                create_raw=create_raw,
                check_null_keys=check_null_keys,
                check_null_effective_at=check_null_eff,
                check_open_bound=check_open_bound,
                check_duplicate_keys=check_dups,
                create_stage=create_stage,
                create_target_col_defs=col_defs,
                initial_insert=initial_insert,
                lock_target=None,
                check_late_arrival=None,
                delete_late_arrival=None,
                create_actions=None,
                close_superseded=None,
                insert_versions=None,
            )

        (
            lock_stmt,
            check_late,
            delete_late,
            create_actions,
            close_superseded,
            insert_versions,
        ) = self.build_incremental(target_ident, stg_ident, act_ident)
        return PostgresSCD2Statements(
            create_raw=create_raw,
            check_null_keys=check_null_keys,
            check_null_effective_at=check_null_eff,
            check_open_bound=check_open_bound,
            check_duplicate_keys=check_dups,
            create_stage=create_stage,
            create_target_col_defs=(),
            initial_insert=None,
            lock_target=lock_stmt,
            check_late_arrival=check_late,
            delete_late_arrival=delete_late,
            create_actions=create_actions,
            close_superseded=close_superseded,
            insert_versions=insert_versions,
        )


def build_postgres_scd2_statements(
    plan: ResolvedSCD2Plan,
    target_ident: Composable,
    raw_ident: Composable,
    stg_ident: Composable,
    act_ident: Composable,
    *,
    source_sql: str | Composable,
    raw_col_types: Mapping[str, str] | None = None,
) -> PostgresSCD2Statements:
    """Build parameterized PostgreSQL statements for a resolved SCD2 plan."""
    return _PostgresSCD2Builder(plan).build(
        target_ident,
        raw_ident,
        stg_ident,
        act_ident,
        source_sql=source_sql,
        raw_col_types=raw_col_types,
    )


def _bq_ident(name: str, *, field_name: str = 'identifier') -> str:
    validate_scd2_identifier(name, field_name=field_name)
    if '`' in name:
        raise SCD2ValidationError(f'{field_name} must not contain backticks')
    return f'`{name}`'


def _bq_table_id(table_id: str) -> str:
    if not isinstance(table_id, str) or not _BQ_TABLE_ID_RE.fullmatch(table_id):
        raise SCD2ValidationError(f'Invalid BigQuery target_table_id {table_id!r}')
    return f'`{table_id}`'


def _bq_open_expr(plan: ResolvedSCD2Plan) -> str:
    if plan.open_valid_to_iso is not None:
        return f"TIMESTAMP('{plan.open_valid_to_iso}')"
    return 'CAST(NULL AS TIMESTAMP)'


def _bq_eff_expr(plan: ResolvedSCD2Plan, alias: str) -> str:
    if plan.effective_at_iso is not None:
        return f"TIMESTAMP('{plan.effective_at_iso}')"
    if plan.effective_at_column is None:
        raise SCD2ValidationError('SCD2 plan has neither effective_at nor column')
    return f'CAST({alias}.{_bq_ident(plan.effective_at_column, field_name="effective_at_column")} AS TIMESTAMP)'


def _bq_current_preds(plan: ResolvedSCD2Plan, alias: str) -> tuple[str, str]:
    if plan.is_current_column is not None:
        col = _bq_ident(plan.is_current_column, field_name='is_current_column')
        return f'{alias}.{col} IS TRUE', f'{alias}.{col} IS NOT TRUE'
    vt = _bq_ident(plan.valid_to_column, field_name='valid_to_column')
    if plan.open_valid_to_iso is None:
        return f'{alias}.{vt} IS NULL', f'{alias}.{vt} IS NOT NULL'
    open_expr = _bq_open_expr(plan)
    return (
        f'{alias}.{vt} IS NOT DISTINCT FROM {open_expr}',
        f'{alias}.{vt} IS DISTINCT FROM {open_expr}',
    )


def _bq_bk_eq(plan: ResolvedSCD2Plan, left: str, right: str) -> str:
    return ' AND '.join(
        f'{left}.{_bq_ident(c, field_name="business_keys")} = '
        f'{right}.{_bq_ident(c, field_name="business_keys")}'
        for c in plan.business_keys
    )


def _bq_changed_pred(plan: ResolvedSCD2Plan, src: str, tgt: str) -> str:
    return ' OR '.join(
        f'{src}.{_bq_ident(c, field_name="tracked_columns")} IS DISTINCT FROM '
        f'{tgt}.{_bq_ident(c, field_name="tracked_columns")}'
        for c in plan.tracked_columns
    )


def _bq_common_preamble(plan: ResolvedSCD2Plan, source_sql: str) -> list[str]:
    clean_src = source_sql.strip().rstrip(';')
    if not clean_src:
        raise SCD2ValidationError('source_sql must not be empty')
    stmts = [
        f'CREATE TEMP TABLE _airsql_scd2_raw AS SELECT * FROM ({clean_src}) AS _airsql_src;'  # noqa: S608
    ]
    null_bk = ' OR '.join(
        f'{_bq_ident(c, field_name="business_keys")} IS NULL'
        for c in plan.business_keys
    )
    stmts.append(
        f'IF (SELECT COUNT(*) FROM _airsql_scd2_raw WHERE {null_bk}) > 0 THEN '  # noqa: S608
        "RAISE USING MESSAGE = 'AIRSQL_SCD2_VALIDATION_ERROR: SCD2 business key columns contain NULL values'; "
        'END IF;'
    )
    if plan.effective_at_column is not None:
        eff_col = _bq_ident(plan.effective_at_column, field_name='effective_at_column')
        stmts.append(
            f'IF (SELECT COUNT(*) FROM _airsql_scd2_raw WHERE {eff_col} IS NULL) > 0 THEN '  # noqa: S608
            "RAISE USING MESSAGE = 'AIRSQL_SCD2_VALIDATION_ERROR: SCD2 effective_at_column contains NULL values'; "
            'END IF;'
        )
        if plan.open_valid_to_iso is not None:
            open_expr = _bq_open_expr(plan)
            stmts.append(
                f'IF (SELECT COUNT(*) FROM _airsql_scd2_raw WHERE CAST({eff_col} AS TIMESTAMP) >= {open_expr}) > 0 THEN '  # noqa: S608
                "RAISE USING MESSAGE = 'AIRSQL_SCD2_VALIDATION_ERROR: SCD2 effective_at_column must be earlier than open_valid_to'; "
                'END IF;'
            )
    if plan.duplicate_key_policy == 'error':
        bk_cols = ', '.join(
            _bq_ident(c, field_name='business_keys') for c in plan.business_keys
        )
        stmts.append(
            'IF (SELECT COUNT(*) FROM (SELECT 1 FROM _airsql_scd2_raw '  # noqa: S608
            f'GROUP BY {bk_cols} HAVING COUNT(*) > 1)) > 0 THEN '
            "RAISE USING MESSAGE = 'AIRSQL_SCD2_DUPLICATE_KEY_ERROR: SCD2 source contains duplicate business keys'; "
            'END IF;'
        )
    r_data = ', '.join(f'r.{_bq_ident(c)}' for c in plan.data_columns)
    eff_expr = _bq_eff_expr(plan, 'r')
    if plan.duplicate_key_policy == 'deduplicate_latest':
        order_cols = (
            plan.deduplicate_order_by
            if plan.deduplicate_order_by is not None
            else (
                (plan.effective_at_column,)
                if plan.effective_at_column is not None
                else ()
            )
        )
        if not order_cols:
            raise SCD2ValidationError(
                "duplicate_key_policy='deduplicate_latest' requires effective_at_column or deduplicate_order_by"
            )
        data_list = ', '.join(_bq_ident(c) for c in plan.data_columns)
        part_by = ', '.join(
            f'r.{_bq_ident(c, field_name="business_keys")}' for c in plan.business_keys
        )
        order_by = ', '.join(f'r.{_bq_ident(c)} DESC NULLS LAST' for c in order_cols)
        stmts.append(
            'CREATE TEMP TABLE _airsql_scd2_stage AS '  # noqa: S608
            f'SELECT {data_list}, {_EFF_AT_COL} FROM ('
            f'SELECT {r_data}, {eff_expr} AS {_EFF_AT_COL}, '
            f'ROW_NUMBER() OVER (PARTITION BY {part_by} ORDER BY {order_by}) AS {_RN_COL} '
            f'FROM _airsql_scd2_raw AS r) WHERE {_RN_COL} = 1;'
        )
    else:
        stmts.append(
            'CREATE TEMP TABLE _airsql_scd2_stage AS '  # noqa: S608
            f'SELECT {r_data}, {eff_expr} AS {_EFF_AT_COL} FROM _airsql_scd2_raw AS r;'
        )
    return stmts


def _bq_table_options(
    plan: ResolvedSCD2Plan,
    partition_by: str | None,
    partition_type: str | None,
    cluster_by: Sequence[str] | None,
) -> str:
    clauses: list[str] = []
    if partition_by is not None and partition_by in plan.all_target_columns:
        p_col = _bq_ident(partition_by, field_name='partition_by')
        pt = (partition_type or 'DAY').upper()
        if pt == 'DAY':
            clauses.append(f'PARTITION BY DATE({p_col})')
        elif pt in _BQ_PARTITION_TRUNC_TYPES:
            clauses.append(f'PARTITION BY TIMESTAMP_TRUNC({p_col}, {pt})')
    if cluster_by:
        c_cols = ', '.join(_bq_ident(c, field_name='cluster_by') for c in cluster_by)
        clauses.append(f'CLUSTER BY {c_cols}')
    return (' ' + ' '.join(clauses)) if clauses else ''


def _bq_build_merge_stmt(plan: ResolvedSCD2Plan, tid: str) -> str:
    data_list = ', '.join(_bq_ident(c) for c in plan.data_columns)
    src_data = ', '.join(f'source.{_bq_ident(c)}' for c in plan.data_columns)
    all_target = ', '.join(_bq_ident(c) for c in plan.all_target_columns)
    vt = _bq_ident(plan.valid_to_column, field_name='valid_to_column')
    open_expr = _bq_open_expr(plan)
    is_curr, _ = _bq_current_preds(plan, 'target')
    bk_eq = _bq_bk_eq(plan, 'target', 'source')

    update_sets = [f'{vt} = source.{_EFF_AT_COL}']
    insert_vals = [src_data, f'source.{_EFF_AT_COL}', open_expr]
    if plan.is_current_column is not None:
        ic = _bq_ident(plan.is_current_column, field_name='is_current_column')
        update_sets.append(f'{ic} = FALSE')
        insert_vals.append('TRUE')

    return (
        f'MERGE {tid} AS target\n'  # noqa: S608
        'USING (\n'
        f"  SELECT {data_list}, {_EFF_AT_COL}, 'close' AS {_OP_COL}\n"
        '  FROM _airsql_scd2_actions\n'
        f"  WHERE {_ACTION_COL} = 'change'\n"
        '  UNION ALL\n'
        f"  SELECT {data_list}, {_EFF_AT_COL}, 'insert' AS {_OP_COL}\n"
        '  FROM _airsql_scd2_actions\n'
        f"  WHERE {_ACTION_COL} IN ('insert', 'change')\n"
        ') AS source\n'
        f"ON {bk_eq} AND {is_curr} AND source.{_OP_COL} = 'close'\n"
        f'WHEN MATCHED THEN UPDATE SET {", ".join(update_sets)}\n'
        f"WHEN NOT MATCHED AND source.{_OP_COL} = 'insert' THEN "
        f'INSERT ({all_target}) VALUES ({", ".join(insert_vals)});'
    )


def build_bigquery_scd2_script(
    plan: ResolvedSCD2Plan,
    target_table_id: str,
    source_sql: str,
    *,
    partition_by: str | None = None,
    partition_type: str | None = None,
    cluster_by: Sequence[str] | None = None,
) -> str:
    """Build a BigQuery SQL script implementing a resolved SCD2 plan."""
    tid = _bq_table_id(target_table_id)
    stmts = _bq_common_preamble(plan, source_sql)
    open_expr = _bq_open_expr(plan)
    vf = _bq_ident(plan.valid_from_column, field_name='valid_from_column')
    vt = _bq_ident(plan.valid_to_column, field_name='valid_to_column')

    if not plan.target_exists:
        data_list = ', '.join(_bq_ident(c) for c in plan.data_columns)
        sel_parts = [data_list, f'{_EFF_AT_COL} AS {vf}', f'{open_expr} AS {vt}']
        if plan.is_current_column is not None:
            ic = _bq_ident(plan.is_current_column, field_name='is_current_column')
            sel_parts.append(f'TRUE AS {ic}')
        opts = _bq_table_options(plan, partition_by, partition_type, cluster_by)
        stmts.append(
            f'CREATE TABLE {tid}{opts} AS '  # noqa: S608
            f'SELECT {", ".join(sel_parts)} FROM _airsql_scd2_stage;'
        )
        return '\n'.join(stmts)

    is_curr, is_closed = _bq_current_preds(plan, 't')
    bk_eq_ts = _bq_bk_eq(plan, 't', 's')
    changed_st = _bq_changed_pred(plan, 's', 't')
    late_where = (
        f'EXISTS (SELECT 1 FROM {tid} AS t WHERE {bk_eq_ts} AND {is_curr} AND '  # noqa: S608
        f'(s.{_EFF_AT_COL} < t.{vf} OR (s.{_EFF_AT_COL} = t.{vf} AND ({changed_st})))) '
        f'OR EXISTS (SELECT 1 FROM {tid} AS t WHERE {bk_eq_ts} AND {is_closed} AND '
        f'(s.{_EFF_AT_COL} < t.{vf} OR (t.{vt} IS NOT NULL AND t.{vt} IS DISTINCT FROM {open_expr} '
        f'AND s.{_EFF_AT_COL} < t.{vt})))'
    )
    if plan.late_arrival_policy == 'error':
        stmts.append(
            f'IF (SELECT COUNT(*) FROM _airsql_scd2_stage AS s WHERE {late_where}) > 0 THEN '  # noqa: S608
            "RAISE USING MESSAGE = 'AIRSQL_SCD2_LATE_ARRIVAL_ERROR: SCD2 source contains late-arriving rows'; "
            'END IF;'
        )
    else:
        stmts.append(
            f'DELETE FROM _airsql_scd2_stage AS s WHERE {late_where};'  # noqa: S608
        )

    s_data = ', '.join(f's.{_bq_ident(c)}' for c in plan.data_columns)
    stmts.append(
        'CREATE TEMP TABLE _airsql_scd2_actions AS '  # noqa: S608
        f'SELECT {s_data}, s.{_EFF_AT_COL}, '
        f"CASE WHEN t.{vf} IS NULL THEN 'insert' "
        f"WHEN ({changed_st}) THEN 'change' ELSE 'unchanged' END AS {_ACTION_COL} "
        f'FROM _airsql_scd2_stage AS s LEFT JOIN {tid} AS t '
        f'ON {bk_eq_ts} AND {is_curr};'
    )
    stmts.append(_bq_build_merge_stmt(plan, tid))
    body = '\n'.join(f'  {line}' for stmt in stmts for line in stmt.splitlines())
    return (
        'BEGIN\n'
        '  BEGIN TRANSACTION;\n'
        f'{body}\n'
        '  COMMIT TRANSACTION;\n'
        'EXCEPTION WHEN ERROR THEN\n'
        '  ROLLBACK TRANSACTION;\n'
        '  RAISE;\n'
        'END;'
    )


def translate_bigquery_scd2_error(exc: Exception) -> SCD2Error | None:
    """Translate a BigQuery SCD2 RAISE marker error into a typed SCD2Error."""
    text = str(exc)
    for marker, err_cls in _BQ_ERROR_MARKERS:
        if marker in text:
            _, _, detail = text.partition(marker)
            return err_cls(detail.strip() or marker.rstrip(':'))
    return None


__all__ = [
    'PostgresSCD2Statements',
    'ResolvedSCD2Plan',
    'SCD2DuplicateKeyError',
    'SCD2Error',
    'SCD2LateArrivalError',
    'SCD2ValidationError',
    'build_bigquery_scd2_script',
    'build_postgres_scd2_statements',
    'normalize_scd2_timestamp',
    'resolve_scd2_columns',
    'translate_bigquery_scd2_error',
    'validate_scd2_identifier',
]
