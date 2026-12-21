"""Tests for optional Trino catalog federation and hardened local DuckDB (#64, #87)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal

import pytest
from airflow.sdk.bases.hook import BaseHook

from airsql import Table, modes
from airsql.backends.duckdb import (
    DUCKDB_OS_HEADROOM_MIN_MIB,
    DuckDBBackend,
    DuckDBExecutionPolicy,
    LocalFileSource,
    SpillDirectoryGuard,
    _estimate_value_bytes,
    measure_directory_usage,
    validate_approved_local_path,
    validate_duckdb_os_headroom,
)
from airsql.backends.trino import (
    TrinoBackend,
    format_trino_table_ref,
    quote_trino_identifier,
    validate_trino_write_mode,
)
from airsql.planner.capabilities import (
    CapabilityState,
    ConnectorCapabilities,
    EngineKind,
    RelationKind,
    describe_connection,
)
from airsql.planner.cross_engine import (
    CrossEnginePlanRequest,
    PlacementKind,
    plan_cross_engine_sql,
)
from airsql.planner.cross_engine_exec import execute_cross_engine_materialization
from airsql.planner.local_duckdb import (
    LocalDuckDBRejectionCode,
    execute_local_duckdb_query,
    plan_local_duckdb_source,
    validate_duckdb_write_target,
)
from airsql.planner.policies import BoundedLocalPolicy, MovementMode, PlannerPolicy
from airsql.planner.trino_catalog import (
    TrinoCatalogMapping,
    TrinoCatalogPlan,
    TrinoCatalogRejection,
    TrinoCatalogRejectionCode,
    build_trino_qualified_table,
    plan_trino_catalog_source,
    rewrite_sql_with_trino_catalogs,
    validate_trino_write_target,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

# ---------------------------------------------------------------------------
# Subprocess helpers & fake database clients
# ---------------------------------------------------------------------------


def _run_python(
    code: str, *, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, '-c', code],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        env=env,
    )


class _FakeTrinoCursor:
    def __init__(
        self,
        *,
        description: list[tuple[str, ...]] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
        rowcount: int = 0,
        error_by_prefix: dict[str, Exception] | None = None,
    ) -> None:
        self.description = description
        self._rows = list(rows or [])
        self._idx = 0
        self.rowcount = rowcount
        self.executed: list[tuple[str, Any]] = []
        self.executemany_calls: list[tuple[str, list[tuple[Any, ...]]]] = []
        self.closed = False
        self._error_by_prefix = error_by_prefix or {}

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))
        for prefix, exc in self._error_by_prefix.items():
            if sql.startswith(prefix):
                raise exc

    def executemany(self, sql: str, seq_of_params: list[tuple[Any, ...]]) -> None:
        self.executemany_calls.append((sql, list(seq_of_params)))
        self.rowcount = len(seq_of_params)

    def fetchall(self) -> list[tuple[Any, ...]]:
        remaining = self._rows[self._idx :]
        self._idx = len(self._rows)
        return remaining

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def close(self) -> None:
        self.closed = True


class _FakeTrinoConn:
    def __init__(self, cursors: list[_FakeTrinoCursor]) -> None:
        self._cursors = list(cursors)
        self.cursor_idx = 0
        self.closed = False

    def cursor(self) -> _FakeTrinoCursor:
        if self.cursor_idx >= len(self._cursors):
            cur = _FakeTrinoCursor()
            self._cursors.append(cur)
        else:
            cur = self._cursors[self.cursor_idx]
        self.cursor_idx += 1
        return cur

    def close(self) -> None:
        self.closed = True


class _FakeTrinoHook:
    def __init__(
        self,
        cursors: Sequence[_FakeTrinoCursor],
        captured_kwargs: dict[str, Any] | None = None,
    ) -> None:
        self._cursors = list(cursors)
        self._cursor_idx = 0
        self.captured_kwargs = captured_kwargs if captured_kwargs is not None else {}

    def __call__(self, **kwargs: Any) -> _FakeTrinoHook:
        self.captured_kwargs.update(kwargs)
        return self

    def next_cursor(self) -> _FakeTrinoCursor:
        if self._cursor_idx >= len(self._cursors):
            cur = _FakeTrinoCursor()
            self._cursors.append(cur)
        else:
            cur = self._cursors[self._cursor_idx]
        self._cursor_idx += 1
        return cur

    def get_conn(self) -> _FakeTrinoConn:
        return _FakeTrinoConn([self.next_cursor()])


class _FakeDuckCursor:
    def __init__(
        self,
        *,
        description: list[tuple[str, ...]] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self.description = description
        self._rows = list(rows or [])
        self._idx = 0

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        chunk = self._rows[self._idx : self._idx + size]
        self._idx += len(chunk)
        return chunk

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.fetchmany(len(self._rows) + 1)

    def fetchone(self) -> tuple[Any, ...] | None:
        chunk = self.fetchmany(1)
        return chunk[0] if chunk else None


class _FakeDuckRelation:
    def __init__(self, table: Any) -> None:
        self._table = table

    def to_arrow_reader(self, batch_size: int = 1024) -> Any:
        return self._table.to_batches(max_chunksize=batch_size)


class _FakeDuckConnection:
    def __init__(
        self,
        *,
        query_cursor: _FakeDuckCursor | None = None,
        relation: Any = None,
        fail_on_query: Exception | None = None,
    ) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.closed = False
        self._query_cursor = query_cursor or _FakeDuckCursor(
            description=[('id',)], rows=[(1,)]
        )
        self._relation = relation
        self._fail_on_query = fail_on_query

    def execute(self, sql: str, params: Any = None) -> _FakeDuckCursor:
        self.executed.append((sql, params))
        if sql.startswith(('SET ', 'CREATE VIEW ')):
            return _FakeDuckCursor()
        if self._fail_on_query is not None:
            raise self._fail_on_query
        return self._query_cursor

    def sql(self, sql: str, params: Any = None) -> Any:
        self.executed.append((sql, params))
        if self._fail_on_query is not None:
            raise self._fail_on_query
        return self._relation

    def close(self) -> None:
        self.closed = True


def _make_trino_caps(
    conn_id: str = 'trino_main',
    *,
    provider_available: CapabilityState = CapabilityState.SUPPORTED,
    read_only: bool = False,
) -> Any:
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=EngineKind.TRINO,
            provider_available=provider_available,
            read_only=read_only,
        ),
        check_provider=False,
    )


def _make_pg_caps(conn_id: str = 'pg_main') -> Any:
    return describe_connection(
        ConnectorCapabilities(conn_id=conn_id, engine=EngineKind.POSTGRES),
        check_provider=False,
    )


def _make_duckdb_caps(
    conn_id: str = 'duckdb_local',
    *,
    engine: EngineKind = EngineKind.DUCKDB,
    provider_available: CapabilityState = CapabilityState.SUPPORTED,
    relation_kind: RelationKind = RelationKind.LOCAL_FILE,
) -> Any:
    return describe_connection(
        ConnectorCapabilities(
            conn_id=conn_id,
            engine=engine,
            provider_available=provider_available,
            relation_kind=relation_kind,
        ),
        check_provider=False,
    )


# ---------------------------------------------------------------------------
# 1. Zero eager imports (subprocess proof)
# ---------------------------------------------------------------------------


def test_zero_eager_imports_in_fresh_subprocess() -> None:
    # airflow.providers.trino itself may be present due to Airflow 3 provider
    # discovery when installed, while hooks and client modules remain lazy.
    script = (
        'import sys; '
        'import airsql, airsql.backends, airsql.backends.trino, airsql.backends.duckdb; '
        'import airsql.planner, airsql.planner.trino_catalog, airsql.planner.local_duckdb; '
        'forbidden = ('
        "    'trino', 'airflow.providers.trino.hooks', 'airflow.providers.trino.hooks.trino', "
        "    'duckdb', 'pyarrow', 'pandas', 'sqlglot'"
        '); '
        'loaded = [m for m in forbidden if m in sys.modules]; '
        "assert not loaded, f'eagerly imported: {loaded}'; "
        "sys.stdout.write('ZERO_EAGER_OK')"
    )
    proc = _run_python(script)
    assert proc.returncode == 0, proc.stderr
    assert 'ZERO_EAGER_OK' in proc.stdout


# ---------------------------------------------------------------------------
# 2. MissingExtraError guidance (subprocess with sys.meta_path blocker)
# ---------------------------------------------------------------------------


def test_missing_extra_error_for_trino_via_meta_path_blocker() -> None:
    script = (
        'import sys\n'
        'from types import SimpleNamespace\n'
        'from airflow.sdk.bases.hook import BaseHook\n'
        'class _Block:\n'
        '    def find_spec(self, fullname, path, target=None):\n'
        "        if fullname == 'trino' or fullname.startswith(('trino.', 'airflow.providers.trino')):\n"
        "            raise ModuleNotFoundError(f'blocked {fullname}', name=fullname)\n"
        '        return None\n'
        'sys.meta_path.insert(0, _Block())\n'
        "BaseHook.get_connection = classmethod(lambda cls, conn_id: SimpleNamespace(conn_type='trino'))\n"
        'from airsql._extras import MissingExtraError\n'
        'from airsql.backends import resolve_backend\n'
        'from airsql.backends.trino import TrinoBackend\n'
        'checks = (\n'
        "    ('resolve_backend', lambda: resolve_backend('trino_conn')),\n"
        "    ('TrinoBackend.read_records', lambda: TrinoBackend('trino_conn').read_records('SELECT 1')),\n"
        ')\n'
        'for label, fn in checks:\n'
        '    try:\n'
        '        fn()\n'
        '    except MissingExtraError as exc:\n'
        "        assert exc.extra == 'trino', (label, exc.extra)\n"
        "        assert 'airsql[trino]' in str(exc), (label, str(exc))\n"
        '    else:\n'
        "        raise AssertionError(f'{label} did not raise MissingExtraError')\n"
        "sys.stdout.write('TRINO_MISSING_EXTRA_OK')\n"
    )
    proc = _run_python(script)
    assert proc.returncode == 0, proc.stderr
    assert 'TRINO_MISSING_EXTRA_OK' in proc.stdout


def test_missing_extra_error_for_duckdb_via_meta_path_blocker(tmp_path: Path) -> None:
    approved = tmp_path / 'approved'
    approved.mkdir()
    sample_csv = approved / 'orders.csv'
    sample_csv.write_text('id\n1\n', encoding='utf-8')
    script = '\n'.join([
        'import sys',
        'from pathlib import Path',
        'from types import SimpleNamespace',
        'from airflow.sdk.bases.hook import BaseHook',
        'class _Block:',
        '    def find_spec(self, fullname, path, target=None):',
        "        if fullname == 'duckdb' or fullname.startswith('duckdb.'):",
        "            raise ModuleNotFoundError(f'blocked {fullname}', name=fullname)",
        '        return None',
        'sys.meta_path.insert(0, _Block())',
        "BaseHook.get_connection = classmethod(lambda cls, conn_id: SimpleNamespace(conn_type='duckdb'))",
        'from airsql._extras import MissingExtraError',
        'from airsql.backends import resolve_backend',
        'from airsql.backends.duckdb import DuckDBBackend, DuckDBExecutionPolicy, LocalFileSource',
        'from airsql.planner.local_duckdb import execute_local_duckdb_query',
        'from airsql.planner.policies import BoundedLocalPolicy, PlannerPolicy',
        f'approved = Path({str(approved)!r})',
        f'csv_path = str(Path({str(sample_csv)!r}))',
        'policy = DuckDBExecutionPolicy(allowed_directories=(approved,), available_os_memory_mb=1024)',
        'pp = PlannerPolicy(bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10))',
        'src = LocalFileSource(name="orders", paths=(csv_path,), file_format="csv")',
        'query = "SELECT " + "* FROM orders"',
        'checks = (',
        "    ('resolve_backend', lambda: resolve_backend('duck_conn', duckdb_policy=policy)),",
        "    ('DuckDBBackend.read_records', lambda: DuckDBBackend('duck_conn', policy=policy).read_records('SELECT 1')),",
        "    ('execute_local_duckdb_query', lambda: execute_local_duckdb_query(",
        "        sql=query, file_sources={'orders': src},",
        '        duckdb_policy=policy, planner_policy=pp, estimated_rows=1)),',
        ')',
        'for label, fn in checks:',
        '    try:',
        '        fn()',
        '    except MissingExtraError as exc:',
        "        assert exc.extra == 'duckdb', (label, exc.extra)",
        "        assert 'airsql[duckdb]' in str(exc), (label, str(exc))",
        '    else:',
        "        raise AssertionError(f'{label} did not raise MissingExtraError')",
        "sys.stdout.write('DUCKDB_MISSING_EXTRA_OK')",
    ])
    proc = _run_python(script)
    assert proc.returncode == 0, proc.stderr
    assert 'DUCKDB_MISSING_EXTRA_OK' in proc.stdout


# ---------------------------------------------------------------------------
# 3. Table contract & canonical Asset URI (PR #123)
# ---------------------------------------------------------------------------


def test_table_contract_and_canonical_asset_uri_without_io(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(cls: Any, conn_id: str) -> Any:
        raise AssertionError(f'Unexpected I/O for {conn_id}')

    monkeypatch.setattr(BaseHook, 'get_connection', classmethod(_boom))

    trino_tbl = Table(
        conn_id='trino_prod', table_name='pg_cat.public.orders', db_type='trino'
    )
    duck_tbl = Table(conn_id='duck_local', table_name='main.orders', db_type='duckdb')

    assert trino_tbl.resolve_dialect() == 'trino'
    assert trino_tbl.is_trino is True
    assert trino_tbl.is_duckdb is False
    assert (
        trino_tbl.get_asset_uri() == 'airsql://database/trino_prod/pg_cat.public.orders'
    )
    assert (
        trino_tbl.as_asset().uri == 'airsql://database/trino_prod/pg_cat.public.orders'
    )

    assert duck_tbl.resolve_dialect() == 'duckdb'
    assert duck_tbl.is_duckdb is True
    assert duck_tbl.is_trino is False
    assert duck_tbl.get_asset_uri() == 'airsql://database/duck_local/main.orders'
    assert duck_tbl.as_asset().uri == 'airsql://database/duck_local/main.orders'


@pytest.mark.parametrize(
    ('name', 'expected'),
    [
        ('orders', (None, None, 'orders')),
        ('public.orders', (None, 'public', 'orders')),
        ('pg_cat.public.orders', ('pg_cat', 'public', 'orders')),
    ],
)
def test_split_trino_name_valid(
    name: str, expected: tuple[str | None, str | None, str]
) -> None:
    tbl = Table(conn_id='trino_conn', table_name=name, db_type='trino')
    assert tbl.split_trino_name() == expected


@pytest.mark.parametrize('bad_name', ['', ' ', '.orders', 'a..b', 'a.b.c.d'])
def test_split_trino_name_invalid(bad_name: str) -> None:
    tbl = Table(conn_id='trino_conn', table_name=bad_name, db_type='trino')
    with pytest.raises(ValueError, match='Invalid Trino table name'):
        tbl.split_trino_name()


# ---------------------------------------------------------------------------
# 4. Trino catalog federation, explain(), rewriting, execution & write modes
# ---------------------------------------------------------------------------


def test_trino_federated_join_plan_rewrite_and_explain() -> None:
    pg_orders = Table(conn_id='pg_prod', table_name='public.orders', db_type='postgres')
    bq_customers = Table(
        conn_id='bq_prod', table_name='analytics.customers', db_type='bigquery'
    )
    sql = 'SELECT o.id, c.email FROM orders o JOIN customers c ON o.customer_id = c.id'
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql=sql,
            sources={'orders': pg_orders, 'customers': bq_customers},
            execution_engine=ConnectorCapabilities(
                conn_id='trino_main',
                engine=EngineKind.TRINO,
                provider_available=CapabilityState.SUPPORTED,
            ),
            planner_policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
            trino_catalogs={
                'orders': TrinoCatalogMapping(
                    source_conn_id='pg_prod',
                    trino_conn_id='trino_main',
                    catalog='pg_cat',
                ),
                'customers': TrinoCatalogMapping(
                    source_conn_id='bq_prod',
                    trino_conn_id='trino_main',
                    catalog='bq_cat',
                ),
            },
        )
    )
    assert plan.is_allowed is True
    assert all(
        b.placement is PlacementKind.FEDERATED_READ and b.movement_required is False
        for b in plan.source_bindings
        if b.used
    )
    explanation = plan.explain()
    assert 'trino' in explanation
    assert 'trino_catalog_plan' in explanation
    assert plan.executable_sql is not None
    assert '"pg_cat"."public"."orders"' in plan.executable_sql
    assert '"bq_cat"."analytics"."customers"' in plan.executable_sql
    payload = plan.to_dict()
    assert payload['execution_engine'] == 'trino'


def test_trino_catalog_plan_redacts_secrets() -> None:
    redaction_marker = 'super-secret-token-xyz'
    plan = TrinoCatalogPlan(
        binding_name='orders',
        is_allowed=False,
        trino_conn_id='trino_main',
        rejections=(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.UNAPPROVED_CATALOG_MAPPING,
                message=f'Authorization: Bearer {redaction_marker}',
                remediation=f'password={redaction_marker}',
            ),
        ),
        warnings=(f'token={redaction_marker}',),
    )
    assert redaction_marker not in plan.explain()
    assert redaction_marker not in str(plan.to_dict())
    assert '[REDACTED]' in plan.explain()


def test_trino_catalog_rejections() -> None:
    pg_tbl = Table(conn_id='pg_main', table_name='public.orders', db_type='postgres')
    pg_caps = _make_pg_caps('pg_main')
    trino_caps = _make_trino_caps('trino_main')
    approved_map = TrinoCatalogMapping(
        source_conn_id='pg_main',
        trino_conn_id='trino_main',
        catalog='pg_cat',
        approved=True,
    )
    unapproved_map = TrinoCatalogMapping(
        source_conn_id='pg_main',
        trino_conn_id='trino_main',
        catalog='pg_cat',
        approved=False,
    )

    missing = plan_trino_catalog_source(
        binding_name='orders',
        source_table=pg_tbl,
        source_caps=pg_caps,
        target_caps=trino_caps,
        mapping=None,
        policy=PlannerPolicy(),
    )
    assert (
        missing.rejections[0].code is TrinoCatalogRejectionCode.MISSING_CATALOG_MAPPING
    )

    unapproved = plan_trino_catalog_source(
        binding_name='orders',
        source_table=pg_tbl,
        source_caps=pg_caps,
        target_caps=trino_caps,
        mapping=unapproved_map,
        policy=PlannerPolicy(),
    )
    assert (
        unapproved.rejections[0].code
        is TrinoCatalogRejectionCode.UNAPPROVED_CATALOG_MAPPING
    )

    denied = plan_trino_catalog_source(
        binding_name='orders',
        source_table=pg_tbl,
        source_caps=pg_caps,
        target_caps=trino_caps,
        mapping=approved_map,
        policy=PlannerPolicy(movement=MovementMode.DENY),
    )
    assert any(
        r.code is TrinoCatalogRejectionCode.MOVEMENT_DENIED for r in denied.rejections
    )

    fed_off = plan_trino_catalog_source(
        binding_name='orders',
        source_table=pg_tbl,
        source_caps=pg_caps,
        target_caps=trino_caps,
        mapping=approved_map,
        policy=PlannerPolicy(allow_federation=False),
    )
    assert any(
        r.code is TrinoCatalogRejectionCode.FEDERATION_DISABLED
        for r in fed_off.rejections
    )

    no_extra = plan_trino_catalog_source(
        binding_name='orders',
        source_table=pg_tbl,
        source_caps=pg_caps,
        target_caps=_make_trino_caps(provider_available=CapabilityState.UNSUPPORTED),
        mapping=approved_map,
        policy=PlannerPolicy(),
    )
    assert any(
        r.code is TrinoCatalogRejectionCode.MISSING_TRINO_EXTRA
        for r in no_extra.rejections
    )


def test_trino_invalid_identifiers_and_control_chars_rejected() -> None:
    for bad in ('', '  ', 'bad\x00ident', 'bad\nident', 'bad\x7fident'):
        with pytest.raises(ValueError, match=r'Trino identifier|must not be empty'):
            quote_trino_identifier(bad)
    with pytest.raises(ValueError, match='must not contain dots'):
        TrinoCatalogMapping(
            source_conn_id='pg_main', trino_conn_id='trino_main', catalog='a.b'
        )
    with pytest.raises(ValueError, match='Control characters'):
        build_trino_qualified_table('pg_cat', 'pub\x00lic', 'orders')


def test_trino_rewrite_sql_with_catalogs_errors_on_rejected_plan() -> None:
    bad_plan = TrinoCatalogPlan(
        binding_name='orders',
        is_allowed=False,
        trino_conn_id='trino_main',
        rejections=(
            TrinoCatalogRejection(
                code=TrinoCatalogRejectionCode.MISSING_CATALOG_MAPPING,
                message='missing',
            ),
        ),
    )
    with pytest.raises(ValueError, match='rejected'):
        rewrite_sql_with_trino_catalogs(
            'SELECT * FROM orders', {'orders': bad_plan}, execution_dialect='postgres'
        )


def test_trino_backend_reads_and_ddl(monkeypatch: pytest.MonkeyPatch) -> None:
    pd = pytest.importorskip('pandas')
    cursors = [
        _FakeTrinoCursor(description=[('id',), ('name',)], rows=[(1, 'a'), (2, 'b')]),
        _FakeTrinoCursor(description=[('id',), ('name',)], rows=[(1, 'a')]),
        _FakeTrinoCursor(description=[('total',)], rows=[(42,)]),
        _FakeTrinoCursor(description=[('id',), ('val',)], rows=[(1, 9.5)]),
        _FakeTrinoCursor(rowcount=0),
        _FakeTrinoCursor(description=[('Column',), ('Type',)], rows=[('id', 'bigint')]),
        _FakeTrinoCursor(rowcount=0),
    ]
    captured: dict[str, Any] = {}
    hook = _FakeTrinoHook(cursors, captured)
    monkeypatch.setattr('airsql.backends.trino.require_attr', lambda *a, **kw: hook)

    backend = TrinoBackend('trino_prod', catalog='hive', schema='analytics')
    assert backend.read_records('SELECT id, name FROM t;') == [
        {'id': 1, 'name': 'a'},
        {'id': 2, 'name': 'b'},
    ]
    assert captured == {
        'trino_conn_id': 'trino_prod',
        'catalog': 'hive',
        'schema': 'analytics',
    }
    assert backend.read_records('SELECT id, name FROM t', as_dict=False) == [(1, 'a')]
    assert backend.read_scalar('SELECT COUNT(*) AS total FROM t') == 42
    df = backend.read_dataframe('SELECT id, val FROM t')
    assert isinstance(df, pd.DataFrame)
    assert df.to_dict(orient='records') == [{'id': 1, 'val': 9.5}]

    ddl_dry = backend.execute_ddl('CREATE TABLE t (id INT)', dry_run=True)
    assert ddl_dry.dry_run is True
    ddl_real = backend.execute_ddl('CREATE TABLE t (id INT)', dry_run=False)
    assert ddl_real.dry_run is False
    assert cursors[4].executed == [('CREATE TABLE t (id INT)', None)]

    target = Table(conn_id='trino_prod', table_name='orders', db_type='trino')
    assert backend.get_table_schema(target) == {'id': 'bigint'}
    backend.drop_table(target)
    assert cursors[6].executed == [
        ('DROP TABLE IF EXISTS "hive"."analytics"."orders"', None)
    ]


@pytest.mark.parametrize(
    ('mode', 'exists', 'expected_sql_prefix'),
    [
        (modes.Append(), True, 'INSERT INTO "hive"."analytics"."orders" SELECT 1'),
        (
            modes.Replace(truncate=False),
            False,
            'DROP TABLE IF EXISTS "hive"."analytics"."orders"',
        ),
        (
            modes.Replace(truncate=True),
            True,
            'TRUNCATE TABLE "hive"."analytics"."orders"',
        ),
        (
            modes.FailIfExists(),
            False,
            'CREATE TABLE "hive"."analytics"."orders" AS SELECT 1',
        ),
        (
            modes.DeleteInsert(where="dt = '2026-01-01'"),
            True,
            'DELETE FROM "hive"."analytics"."orders" WHERE dt = \'2026-01-01\'',
        ),
        (modes.ExecuteDDL(), False, 'SELECT 1'),
    ],
)
def test_trino_backend_execute_sql_to_table_modes(
    monkeypatch: pytest.MonkeyPatch,
    mode: modes.WriteMode,
    exists: bool,
    expected_sql_prefix: str,
) -> None:
    all_executed: list[str] = []

    class _TrackingCursor(_FakeTrinoCursor):
        def execute(self, sql: str, params: Any = None) -> None:
            all_executed.append(sql)
            super().execute(sql, params)

    cursors = [
        _TrackingCursor(
            description=[('x',)],
            rows=[(1,)] if exists else [],
            rowcount=3,
        )
        for _ in range(4)
    ]
    hook = _FakeTrinoHook(cursors)
    monkeypatch.setattr('airsql.backends.trino.require_attr', lambda *a, **kw: hook)
    backend = TrinoBackend('trino_prod', catalog='hive', schema='analytics')
    target = Table(conn_id='trino_prod', table_name='orders', db_type='trino')

    summary = backend.execute_sql_to_table('SELECT 1', target, mode)
    assert summary.dry_run is False
    assert any(sql.startswith(expected_sql_prefix) for sql in all_executed), (
        all_executed
    )


def test_trino_backend_dry_run_and_write_dataframe_and_table_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pd = pytest.importorskip('pandas')
    executed: list[str] = []

    class _RecCursor(_FakeTrinoCursor):
        def execute(self, sql: str, params: Any = None) -> None:
            executed.append(sql)
            super().execute(sql, params)

    # 1: dry_run EXPLAIN, 2: table_exists(False), 3: create table, 4: insert batch
    # 5: table_exists(False via error)
    missing_err = RuntimeError('TABLE_NOT_FOUND: missing table')
    cursors = [
        _RecCursor(),
        _RecCursor(description=[('one',)], rows=[]),
        _RecCursor(),
        _RecCursor(),
        _RecCursor(error_by_prefix={'SELECT 1': missing_err}),
    ]
    hook = _FakeTrinoHook(cursors)
    monkeypatch.setattr('airsql.backends.trino.require_attr', lambda *a, **kw: hook)
    backend = TrinoBackend('trino_prod', catalog='hive', schema='analytics')
    target = Table(conn_id='trino_prod', table_name='orders', db_type='trino')

    dry = backend.execute_sql_to_table('SELECT 1', target, modes.Append(), dry_run=True)
    assert dry.dry_run is True
    assert executed[0] == 'EXPLAIN (TYPE VALIDATE) SELECT 1'

    df = pd.DataFrame({'id': [1, 2], 'amount': [10.0, float('nan')]})
    created: list[bool] = []
    summary = backend.write_dataframe(
        df, target, modes.Append(), on_table_created=lambda: created.append(True)
    )
    assert summary.rows_loaded == 2
    assert created == [True]
    assert 'CREATE TABLE "hive"."analytics"."orders"' in executed[2]
    assert len(cursors[3].executemany_calls) == 1
    assert cursors[3].executemany_calls[0][1] == [(1, 10.0), (2, None)]

    assert backend.table_exists(target) is False


def test_trino_backend_fail_if_exists_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    cursors = [_FakeTrinoCursor(description=[('one',)], rows=[(1,)])]
    hook = _FakeTrinoHook(cursors)
    monkeypatch.setattr('airsql.backends.trino.require_attr', lambda *a, **kw: hook)
    backend = TrinoBackend('trino_prod', catalog='hive', schema='analytics')
    target = Table(conn_id='trino_prod', table_name='orders', db_type='trino')

    with pytest.raises(ValueError, match='already exists'):
        backend.execute_sql_to_table('SELECT 1', target, modes.FailIfExists())


def test_trino_write_mode_and_where_rejections_before_dry_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _no_hook(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError('Hook must not be invoked on validation failure')

    monkeypatch.setattr('airsql.backends.trino.require_attr', _no_hook)
    backend = TrinoBackend('trino_prod', catalog='hive', schema='analytics')
    target = Table(conn_id='trino_prod', table_name='orders', db_type='trino')

    for bad_mode in (
        modes.Replace(reader_safe=True),
        modes.Merge(conflict_columns=('id',)),
    ):
        with pytest.raises(ValueError, match='not supported'):
            validate_trino_write_mode(bad_mode)
        with pytest.raises(ValueError, match='not supported'):
            backend.execute_sql_to_table('SELECT 1', target, bad_mode, dry_run=True)

    ro_plan = validate_trino_write_target(
        _make_trino_caps(read_only=True), modes.Append()
    )
    assert ro_plan.is_allowed is False
    assert ro_plan.rejections[0].code is TrinoCatalogRejectionCode.READ_ONLY_TARGET

    for bad_where in (
        '',
        'id = 1; DROP TABLE users',
        'id = 1;',
        'id = 1\x00',
        'id = (1 + 2',
        "name = 'unterminated",
    ):
        with pytest.raises(
            ValueError,
            match=r'DeleteInsert\.where|Semicolons|Control|Unbalanced|Unclosed',
        ):
            backend.execute_sql_to_table(
                'SELECT 1',
                target,
                modes.DeleteInsert(where=bad_where),
                dry_run=True,
            )


def test_trino_format_table_ref() -> None:
    assert (
        format_trino_table_ref(
            Table(conn_id='t', table_name='c.s.tbl', db_type='trino')
        )
        == '"c"."s"."tbl"'
    )


def test_execute_cross_engine_materialization_trino_zero_staging() -> None:
    pg_orders = Table(conn_id='pg_prod', table_name='public.orders', db_type='postgres')
    bq_customers = Table(
        conn_id='bq_prod', table_name='analytics.customers', db_type='bigquery'
    )
    dst = Table(conn_id='trino_main', table_name='mart.summary', db_type='trino')
    recorded: list[tuple[str, str]] = []

    class _FakeExecBackend:
        dialect = 'trino'

        def execute_sql_to_table(
            self,
            sql: str,
            target: Table,
            mode: modes.WriteMode,
            **kwargs: Any,
        ) -> modes.OperationSummary:
            recorded.append((sql, target.table_name))
            return modes.OperationSummary(
                operation_type='append',
                rows_extracted=2,
                rows_loaded=2,
                format_used='sql',
            )

        def get_table_schema(self, target: Table) -> dict[str, str]:
            return {'id': 'BIGINT'}

        def table_exists(self, table: Table) -> bool:
            return True

    fake_trino = _FakeExecBackend()
    result = execute_cross_engine_materialization(
        sql='SELECT o.id, c.name FROM orders o JOIN customers c ON o.cid = c.id',
        sources={'orders': pg_orders, 'customers': bq_customers},
        destination=dst,
        execution_engine=ConnectorCapabilities(
            conn_id='trino_main',
            engine=EngineKind.TRINO,
            provider_available=CapabilityState.SUPPORTED,
        ),
        mode=modes.Append(),
        planner_policy=PlannerPolicy(movement=MovementMode.FEDERATED_ONLY),
        trino_catalogs={
            'orders': TrinoCatalogMapping(
                source_conn_id='pg_prod',
                trino_conn_id='trino_main',
                catalog='pg_cat',
            ),
            'customers': TrinoCatalogMapping(
                source_conn_id='bq_prod',
                trino_conn_id='trino_main',
                catalog='bq_cat',
            ),
        },
        durable=False,
        backend_resolver=lambda conn_id: fake_trino,
    )
    assert result.staged_sources == ()
    assert set(result.federated_sources) == {'orders', 'customers'}
    assert len(recorded) == 1
    assert '"pg_cat"."public"."orders"' in recorded[0][0]
    assert '"bq_cat"."analytics"."customers"' in recorded[0][0]


# ---------------------------------------------------------------------------
# 5. Bounded local DuckDB unit tests (no live duckdb required)
# ---------------------------------------------------------------------------


def test_validate_approved_local_path_security(tmp_path: Path) -> None:
    approved = tmp_path / 'approved'
    approved.mkdir()
    ok_file = approved / 'data.parquet'
    ok_file.write_bytes(b'PAR1')
    outside_file = tmp_path / 'outside.parquet'
    outside_file.write_bytes(b'PAR1')
    link = approved / 'escape.parquet'
    link.symlink_to(outside_file)

    assert validate_approved_local_path(ok_file, (approved,)) == ok_file.resolve()

    with pytest.raises(PermissionError, match='outside allowed_directories'):
        validate_approved_local_path(outside_file, (approved,))
    with pytest.raises(PermissionError, match='outside allowed_directories'):
        validate_approved_local_path(link, (approved,))
    with pytest.raises(PermissionError, match='No allowed_directories'):
        validate_approved_local_path(ok_file, ())

    for uri in (
        'gs://bucket/a.parquet',
        's3://bucket/a.parquet',
        'abfs://container@acct/a.parquet',
        'https://example.com/a.parquet',
        'http://example.com/a.parquet',
        'file:///etc/passwd',
    ):
        with pytest.raises(PermissionError, match='URI scheme rejected'):
            validate_approved_local_path(uri, (approved,))

    for bad in (
        f'{approved}/*.parquet',
        f'{approved}/data?.parquet',
        f'{approved}/[ab].parquet',
        f'{approved}/data\x00.parquet',
    ):
        with pytest.raises(PermissionError):
            validate_approved_local_path(bad, (approved,))


@pytest.mark.parametrize(
    ('conn_id', 'db_type'),
    [('pg_prod', 'postgres'), ('bq_prod', 'bigquery')],
)
def test_duckdb_hard_rejects_implicit_local_downloads(
    tmp_path: Path,
    conn_id: str,
    db_type: Literal['postgres', 'bigquery'],
) -> None:
    remote_tbl = Table(conn_id=conn_id, table_name='public.orders', db_type=db_type)
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql='SELECT id FROM orders',
            sources={'orders': remote_tbl},
            execution_engine='duckdb',
            planner_policy=PlannerPolicy(
                movement=MovementMode.ALLOW,
                bounded_local=BoundedLocalPolicy(enabled=True, max_rows=1000),
            ),
            duckdb_policy=DuckDBExecutionPolicy(
                allowed_directories=(tmp_path,),
                available_os_memory_mb=1024,
            ),
        )
    )
    assert plan.is_allowed is False
    assert 'implicit_local_download_forbidden' in plan.explain()


def test_bounded_local_policy_enforcement(tmp_path: Path) -> None:
    approved = tmp_path / 'approved'
    approved.mkdir()
    csv_file = approved / 'orders.csv'
    csv_file.write_text('id\n1\n', encoding='utf-8')
    src = LocalFileSource(name='orders', paths=(str(csv_file),), file_format='csv')
    duck_policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,), available_os_memory_mb=1024
    )
    src_caps = _make_duckdb_caps('local:orders')
    tgt_caps = _make_duckdb_caps('duckdb_local')

    disabled = plan_local_duckdb_source(
        binding_name='orders',
        source_caps=src_caps,
        target_caps=tgt_caps,
        file_source=src,
        duckdb_policy=duck_policy,
        planner_policy=PlannerPolicy(bounded_local=BoundedLocalPolicy(enabled=False)),
    )
    assert any(
        r.code is LocalDuckDBRejectionCode.LOCAL_EXECUTION_DISABLED
        for r in disabled.rejections
    )

    unbounded = plan_local_duckdb_source(
        binding_name='orders',
        source_caps=src_caps,
        target_caps=tgt_caps,
        file_source=src,
        duckdb_policy=duck_policy,
        planner_policy=PlannerPolicy(bounded_local=BoundedLocalPolicy(enabled=True)),
    )
    assert any(
        r.code is LocalDuckDBRejectionCode.LOCAL_EXECUTION_UNBOUNDED
        for r in unbounded.rejections
    )

    exceeded = plan_local_duckdb_source(
        binding_name='orders',
        source_caps=src_caps,
        target_caps=tgt_caps,
        file_source=src,
        duckdb_policy=duck_policy,
        planner_policy=PlannerPolicy(
            bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10)
        ),
        estimated_rows=50,
    )
    assert any(
        r.code is LocalDuckDBRejectionCode.LOCAL_EXECUTION_LIMIT_EXCEEDED
        for r in exceeded.rejections
    )


def test_duckdb_os_memory_headroom_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    approved = tmp_path / 'approved'
    approved.mkdir()
    csv_file = approved / 'orders.csv'
    csv_file.write_text('id\n1\n', encoding='utf-8')
    src = LocalFileSource(name='orders', paths=(str(csv_file),), file_format='csv')

    low_policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=256,
        available_os_memory_mb=256 + DUCKDB_OS_HEADROOM_MIN_MIB - 1,
    )
    low_plan = plan_local_duckdb_source(
        binding_name='orders',
        source_caps=_make_duckdb_caps('local:orders'),
        target_caps=_make_duckdb_caps('duckdb_local'),
        file_source=src,
        duckdb_policy=low_policy,
        planner_policy=PlannerPolicy(
            bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10)
        ),
        estimated_rows=1,
    )
    assert any(
        r.code is LocalDuckDBRejectionCode.INSUFFICIENT_OS_MEMORY_HEADROOM
        for r in low_plan.rejections
    )

    unknown_policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=256,
        available_os_memory_mb=None,
    )
    unknown_plan = plan_local_duckdb_source(
        binding_name='orders',
        source_caps=_make_duckdb_caps('local:orders'),
        target_caps=_make_duckdb_caps('duckdb_local'),
        file_source=src,
        duckdb_policy=unknown_policy,
        planner_policy=PlannerPolicy(
            bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10)
        ),
        estimated_rows=1,
    )
    assert unknown_plan.is_allowed is True
    assert any('available_os_memory_mb' in w for w in unknown_plan.warnings)

    monkeypatch.setattr(
        'airsql.backends.duckdb.detect_available_os_memory_mb', lambda: None
    )
    with pytest.raises(ValueError, match='Cannot determine available OS memory'):
        validate_duckdb_os_headroom(unknown_policy, detect_os_memory=True)

    monkeypatch.setattr(
        'airsql.backends.duckdb.detect_available_os_memory_mb', lambda: 100
    )
    with pytest.raises(ValueError, match='Insufficient OS memory'):
        validate_duckdb_os_headroom(unknown_policy, detect_os_memory=True)


def test_mocked_duckdb_lockdown_order_and_spill_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    approved = tmp_path / 'approved'
    approved.mkdir()
    spill_parent = tmp_path / 'spill'
    captured: dict[str, Any] = {}
    con_ok = _FakeDuckConnection(
        query_cursor=_FakeDuckCursor(description=[('id',)], rows=[(1,)])
    )
    con_fail = _FakeDuckConnection(fail_on_query=RuntimeError('query boom'))
    con_queue = [con_ok, con_fail]

    def _connect(path: str, config: dict[str, Any]) -> _FakeDuckConnection:
        captured.setdefault('calls', []).append((path, config))
        return con_queue.pop(0)

    fake_duckdb = SimpleNamespace(connect=_connect)
    monkeypatch.setattr('airsql.backends.duckdb._load_duckdb', lambda: fake_duckdb)

    policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=128,
        max_spill_mb=256,
        threads=2,
        spill_parent_dir=spill_parent,
        available_os_memory_mb=1024,
    )
    backend = DuckDBBackend('duckdb_local', policy=policy)
    assert backend.read_records('SELECT 1 AS id') == [{'id': 1}]

    path, cfg = captured['calls'][0]
    assert path == ':memory:'
    assert cfg['allow_community_extensions'] is False
    assert cfg['autoinstall_known_extensions'] is False
    assert cfg['autoload_known_extensions'] is False
    assert cfg['memory_limit'] == '128MB'
    assert cfg['max_temp_directory_size'] == '256MB'
    assert cfg['threads'] == 2
    assert Path(str(cfg['temp_directory'])).parent == spill_parent

    lockdown_sqls = [sql for sql, _ in con_ok.executed[:3]]
    assert lockdown_sqls == [
        'SET allowed_directories = ?',
        'SET enable_external_access = false',
        'SET lock_configuration = true',
    ]
    assert con_ok.closed is True
    assert backend.last_spill_stats is not None
    assert backend.last_spill_stats['residual_spill_files'] == 0
    assert backend.last_spill_stats['residual_spill_bytes'] == 0
    assert measure_directory_usage(spill_parent) == (0, 0)

    with pytest.raises(RuntimeError, match='query boom'):
        backend.read_records('SELECT boom')
    assert con_fail.closed is True
    assert backend.last_spill_stats['residual_spill_files'] == 0
    assert backend.last_spill_stats['residual_spill_bytes'] == 0
    assert measure_directory_usage(spill_parent) == (0, 0)

    def _fail_inside_guard() -> None:
        with SpillDirectoryGuard(spill_parent) as guard:
            (guard.spill_dir / 'temp.bin').write_bytes(b'abc')
            raise RuntimeError('guard boom')

    with pytest.raises(RuntimeError, match='guard boom'):
        _fail_inside_guard()
    assert measure_directory_usage(spill_parent) == (0, 0)


def test_mocked_duckdb_bounded_fetch_and_cyclic_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip('pandas')
    pa = pytest.importorskip('pyarrow')

    nested_list: list[Any] = [{'k': 'v' * 40}]
    nested_list.append(nested_list)  # cycle must terminate safely
    nested_dict: dict[str, Any] = {'payload': 'x' * 50}
    nested_dict['self'] = nested_dict
    assert _estimate_value_bytes(nested_list) > 40
    assert _estimate_value_bytes(nested_dict) > 50

    policy_rows = DuckDBExecutionPolicy(
        allowed_directories=(tmp_path,),
        available_os_memory_mb=1024,
        max_rows=1,
    )
    two_rows_table = pa.table({'id': [1, 2]})

    def _make_fake_duck(con: _FakeDuckConnection) -> SimpleNamespace:
        return SimpleNamespace(connect=lambda path, config: con)

    backend_rows = DuckDBBackend('duck', policy=policy_rows)

    for method_name in ('read_records', 'read_scalar', 'read_dataframe'):
        con = _FakeDuckConnection(
            query_cursor=_FakeDuckCursor(description=[('id',)], rows=[(1,), (2,)])
        )
        monkeypatch.setattr(
            'airsql.backends.duckdb._load_duckdb', lambda con=con: _make_fake_duck(con)
        )
        with pytest.raises(ValueError, match='max_rows'):
            getattr(backend_rows, method_name)('SELECT id FROM t')

    con_arrow = _FakeDuckConnection(relation=_FakeDuckRelation(two_rows_table))
    monkeypatch.setattr(
        'airsql.backends.duckdb._load_duckdb', lambda: _make_fake_duck(con_arrow)
    )
    with pytest.raises(ValueError, match='max_rows'):
        backend_rows.read_arrow('SELECT id FROM t')

    policy_bytes = DuckDBExecutionPolicy(
        allowed_directories=(tmp_path,),
        available_os_memory_mb=1024,
        max_rows=None,
        max_bytes=64,
    )
    backend_bytes = DuckDBBackend('duck', policy=policy_bytes)
    con_nested = _FakeDuckConnection(
        query_cursor=_FakeDuckCursor(
            description=[('data',)], rows=[({'a': ['z' * 80]},)]
        )
    )
    monkeypatch.setattr(
        'airsql.backends.duckdb._load_duckdb', lambda: _make_fake_duck(con_nested)
    )
    with pytest.raises(ValueError, match='max_bytes'):
        backend_bytes.read_records('SELECT data FROM t')


def test_duckdb_write_modes_fail_closed(tmp_path: Path) -> None:
    pd = pytest.importorskip('pandas')
    target = Table(conn_id='duckdb_local', table_name='main.out', db_type='duckdb')
    write_plan = validate_duckdb_write_target(
        _make_duckdb_caps('duckdb_local'), modes.Append()
    )
    assert write_plan.is_allowed is False
    assert (
        write_plan.rejections[0].code is LocalDuckDBRejectionCode.UNSUPPORTED_WRITE_MODE
    )

    csv_file = tmp_path / 'orders.csv'
    csv_file.write_text('id\n1\n', encoding='utf-8')
    src_tbl = Table(conn_id='duckdb_local', table_name='orders', db_type='duckdb')
    plan = plan_cross_engine_sql(
        CrossEnginePlanRequest(
            sql='SELECT id FROM orders',
            sources={'orders': src_tbl},
            destination=target,
            write_mode=modes.Append(),
            execution_engine='duckdb',
            planner_policy=PlannerPolicy(
                bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10)
            ),
            local_file_sources={
                'orders': LocalFileSource(
                    name='orders', paths=(str(csv_file),), file_format='csv'
                )
            },
            duckdb_policy=DuckDBExecutionPolicy(
                allowed_directories=(tmp_path,), available_os_memory_mb=1024
            ),
        )
    )
    assert plan.is_allowed is False

    backend = DuckDBBackend(
        'duckdb_local',
        policy=DuckDBExecutionPolicy(
            allowed_directories=(tmp_path,), available_os_memory_mb=1024
        ),
    )
    with pytest.raises(ValueError, match='read-only'):
        backend.execute_sql_to_table('SELECT 1', target, modes.Append())
    with pytest.raises(ValueError, match='read-only'):
        backend.write_dataframe(pd.DataFrame({'a': [1]}), target, modes.Append())
    with pytest.raises(ValueError, match='read-only'):
        backend.execute_ddl('CREATE TABLE t (a INT)')
    with pytest.raises(ValueError, match='read-only'):
        backend.drop_table(target)


# ---------------------------------------------------------------------------
# 6. Live DuckDB tests (skipped automatically if duckdb is not installed)
# ---------------------------------------------------------------------------


def _write_parquet_fixtures(
    approved_dir: Path,
) -> tuple[LocalFileSource, LocalFileSource]:
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')

    orders_path = approved_dir / 'orders.parquet'
    customers_path = approved_dir / 'customers.parquet'
    pq.write_table(
        pa.table({
            'order_id': [1, 2, 3, 4],
            'customer_id': [10, 20, 10, 30],
            'amount': [100, 50, 25, 200],
        }),
        orders_path,
    )
    pq.write_table(
        pa.table({
            'customer_id': [10, 20, 30],
            'tier': ['gold', 'silver', 'gold'],
        }),
        customers_path,
    )
    return (
        LocalFileSource(
            name='orders', paths=(str(orders_path),), file_format='parquet'
        ),
        LocalFileSource(
            name='customers', paths=(str(customers_path),), file_format='parquet'
        ),
    )


def test_live_duckdb_equivalent_fixture_results_and_spill_cleanup(
    tmp_path: Path,
) -> None:
    pytest.importorskip('duckdb')
    approved = tmp_path / 'approved'
    approved.mkdir()
    spill_parent = tmp_path / 'spill'
    orders_src, customers_src = _write_parquet_fixtures(approved)
    policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=128,
        max_spill_mb=128,
        threads=2,
        spill_parent_dir=spill_parent,
        available_os_memory_mb=1024,
        max_rows=10,
    )
    planner_policy = PlannerPolicy(
        bounded_local=BoundedLocalPolicy(enabled=True, max_rows=10)
    )
    result = execute_local_duckdb_query(
        sql=(
            'SELECT c.tier, COUNT(*) AS order_count, SUM(o.amount) AS total_amount '
            'FROM orders o '
            'JOIN customers c ON o.customer_id = c.customer_id '
            'GROUP BY c.tier '
            'ORDER BY c.tier'
        ),
        file_sources={'orders': orders_src, 'customers': customers_src},
        duckdb_policy=policy,
        planner_policy=planner_policy,
        estimated_rows=4,
    )
    expected = (
        {'tier': 'gold', 'order_count': 3, 'total_amount': 325},
        {'tier': 'silver', 'order_count': 1, 'total_amount': 50},
    )
    assert result.rows == expected
    assert result.row_count == 2
    assert result.residual_spill_files == 0
    assert result.residual_spill_bytes == 0
    assert measure_directory_usage(spill_parent) == (0, 0)

    with pytest.raises(Exception, match='no_such_column'):
        execute_local_duckdb_query(
            sql='SELECT no_such_column FROM orders',
            file_sources={'orders': orders_src},
            duckdb_policy=policy,
            planner_policy=planner_policy,
            estimated_rows=4,
        )
    assert measure_directory_usage(spill_parent) == (0, 0)


def test_live_duckdb_six_security_probes(tmp_path: Path) -> None:
    duckdb = pytest.importorskip('duckdb')
    pa = pytest.importorskip('pyarrow')
    pq = pytest.importorskip('pyarrow.parquet')

    approved = tmp_path / 'approved'
    approved.mkdir()
    spill_parent = tmp_path / 'spill'
    orders_src, _ = _write_parquet_fixtures(approved)
    outside = tmp_path / 'outside.parquet'
    pq.write_table(pa.table({'secret': [1]}), outside)
    quoted_outside = str(outside).replace("'", "''")

    policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=128,
        max_spill_mb=128,
        threads=2,
        spill_parent_dir=spill_parent,
        available_os_memory_mb=1024,
    )
    backend = DuckDBBackend('duckdb_local', policy=policy, file_sources=(orders_src,))
    with backend._execution_session() as con:
        # 1. Approved Parquet read succeeds.
        assert con.execute('SELECT COUNT(*) FROM orders').fetchone() == (4,)
        # 2. Outside-root Parquet blocked.
        with pytest.raises(duckdb.PermissionException):
            con.execute(
                f"SELECT * FROM read_parquet(['{quoted_outside}'])"  # noqa: S608
            ).fetchall()
        # 3. https:// blocked.
        with pytest.raises(duckdb.PermissionException):
            con.execute(
                "SELECT * FROM read_parquet(['https://example.com/a.parquet'])"
            ).fetchall()
        # 4. s3:// blocked.
        with pytest.raises(duckdb.PermissionException):
            con.execute(
                "SELECT * FROM read_parquet(['s3://bucket/a.parquet'])"
            ).fetchall()
        # 5. INSTALL httpfs blocked.
        with pytest.raises(duckdb.PermissionException):
            con.execute('INSTALL httpfs')
        # 6. SET enable_external_access = true blocked.
        with pytest.raises(duckdb.InvalidInputException, match='locked'):
            con.execute('SET enable_external_access = true')

    assert backend.last_spill_stats is not None
    assert backend.last_spill_stats['residual_spill_files'] == 0
    assert backend.last_spill_stats['residual_spill_bytes'] == 0
    assert measure_directory_usage(spill_parent) == (0, 0)


def test_live_duckdb_bounded_limits_arrow_and_nested_types(tmp_path: Path) -> None:
    pytest.importorskip('duckdb')
    pa = pytest.importorskip('pyarrow')

    approved = tmp_path / 'approved'
    approved.mkdir()
    spill_parent = tmp_path / 'spill'
    orders_src, _ = _write_parquet_fixtures(approved)

    rows_policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=128,
        max_spill_mb=128,
        spill_parent_dir=spill_parent,
        available_os_memory_mb=1024,
        max_rows=2,
    )
    backend_rows = DuckDBBackend(
        'duckdb_local', policy=rows_policy, file_sources=(orders_src,)
    )
    tbl = backend_rows.read_arrow('SELECT order_id FROM orders LIMIT 2')
    assert isinstance(tbl, pa.Table)
    assert tbl.num_rows == 2
    assert backend_rows.last_spill_stats is not None
    assert backend_rows.last_spill_stats['residual_spill_files'] == 0
    assert backend_rows.last_spill_stats['residual_spill_bytes'] == 0

    with pytest.raises(ValueError, match='max_rows'):
        backend_rows.read_arrow('SELECT order_id FROM orders')
    assert measure_directory_usage(spill_parent) == (0, 0)

    bytes_policy = DuckDBExecutionPolicy(
        allowed_directories=(approved,),
        memory_limit_mb=128,
        max_spill_mb=128,
        spill_parent_dir=spill_parent,
        available_os_memory_mb=1024,
        max_rows=None,
        max_bytes=100,
    )
    backend_bytes = DuckDBBackend('duckdb_local', policy=bytes_policy)
    with pytest.raises(ValueError, match='max_bytes'):
        backend_bytes.read_records(
            "SELECT {'payload': [repeat('x', 80), repeat('y', 80)]} AS nested"
        )
    assert backend_bytes.last_spill_stats is not None
    assert backend_bytes.last_spill_stats['residual_spill_files'] == 0
    assert backend_bytes.last_spill_stats['residual_spill_bytes'] == 0
    assert measure_directory_usage(spill_parent) == (0, 0)
