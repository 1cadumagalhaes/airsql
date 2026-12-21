"""Tests for immutable logical SQL definitions and operator wiring."""

from __future__ import annotations

import hashlib
import json
from dataclasses import FrozenInstanceError
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from airflow.sdk.bases.hook import BaseHook

from airsql import modes
from airsql.bundles import ActiveBundle, PairedBundleArtifact
from airsql.definition import (
    _MODE_TYPES,
    CallableSQL,
    ExecutionPolicy,
    SQLFileSource,
    SQLTransformationDefinition,
    StaticSQL,
    StaticSQLInspection,
    TableInput,
    _resolve_write_mode,
    collect_table_inputs,
    extract_parameter_names,
    get_sql_definition,
    inspect_static,
    materialize_callable_sql,
    resolve_file_artifact,
    resolve_file_sql,
)
from airsql.file import File
from airsql.operators import (
    BaseSQLOperator,
    SQLAppendOperator,
    SQLCheckOperator,
    SQLDataFrameOperator,
    SQLMergeOperator,
    SQLRecordsOperator,
    SQLScalarOperator,
    SQLToTableOperator,
)
from airsql.table import Table

if TYPE_CHECKING:
    from pathlib import Path


def _tbl(
    name: str = 'public.tbl',
    *,
    conn_id: str = 'postgres_conn',
    location: str | None = None,
    db_type: str | None = 'postgres',
) -> Table:
    return Table(
        conn_id=conn_id,
        table_name=name,
        location=location,
        db_type=cast('Any', db_type),
    )


class TestDefinitionModels:
    """Verify immutability, static inspection, serialization, and locations."""

    def test_definition_models_are_immutable(self) -> None:
        table = _tbl()
        definition = SQLTransformationDefinition(
            operation='write', provider=StaticSQL(sql='SELECT 1')
        )
        cases: list[tuple[object, str, object]] = [
            (definition, 'operation', 'records'),
            (ExecutionPolicy(), 'dry_run', True),
            (TableInput(table=table), 'name', 'renamed'),
            (StaticSQL(sql='SELECT 1'), 'sql', 'SELECT 2'),
            (SQLFileSource(file_path='q.sql'), 'file_path', 'r.sql'),
            (
                SQLFileSource(
                    file_path='q.sql',
                    manifest_path='manifest.json',
                    require_manifest_version=True,
                    prefer_compiled=True,
                ),
                'manifest_path',
                'other.json',
            ),
            (
                SQLFileSource(
                    file_path='q.sql',
                    manifest_path='manifest.json',
                    require_manifest_version=True,
                    prefer_compiled=True,
                ),
                'require_manifest_version',
                False,
            ),
            (
                SQLFileSource(
                    file_path='q.sql',
                    manifest_path='manifest.json',
                    require_manifest_version=True,
                    prefer_compiled=True,
                ),
                'prefer_compiled',
                False,
            ),
            (CallableSQL(callable_name='fn'), 'callable_name', 'other'),
        ]
        for model, attr, value in cases:
            with pytest.raises(FrozenInstanceError):
                setattr(model, attr, value)
        assert not hasattr(SQLFileSource(file_path='q.sql'), 'file_variables')

    def test_inspect_static_static_sql_with_and_without_templates(self) -> None:
        plain = SQLTransformationDefinition(
            operation='write', provider=StaticSQL(sql='SELECT 1')
        )
        plain_inspection = plain.inspect_static()
        assert plain_inspection == StaticSQLInspection(
            operation='write',
            provider_kind='static',
            sql_status='static',
            sql='SELECT 1',
            has_templates=False,
        )
        assert plain_inspection.is_resolved is True
        assert plain_inspection.unresolved_reason is None
        assert json.loads(json.dumps(plain_inspection.to_dict()))['is_resolved'] is True

        with_jinja = SQLTransformationDefinition(
            operation='records',
            provider=StaticSQL(sql="SELECT '{{ ds }}' AS ds"),
        )
        assert with_jinja.inspect_static().has_templates is True
        with_stmt = SQLTransformationDefinition(
            operation='scalar',
            provider=StaticSQL(sql='SELECT 1 {% if cond %}WHERE x{% endif %}'),
        )
        assert with_stmt.inspect_static().has_templates is True

    def test_inspect_static_file_and_callable_are_unresolved(self) -> None:
        file_def = SQLTransformationDefinition(
            operation='write',
            provider=SQLFileSource(file_path='sql/orders.sql'),
        )
        file_inspection = file_def.inspect_static()
        assert file_inspection.provider_kind == 'file'
        assert file_inspection.sql_status == 'file'
        assert file_inspection.sql is None
        assert file_inspection.sql_file == 'sql/orders.sql'
        assert file_inspection.callable_name is None
        assert file_inspection.has_templates is None
        assert file_inspection.is_resolved is False
        assert (
            file_inspection.unresolved_reason
            == "SQL file 'sql/orders.sql' is loaded at runtime"
        )
        assert json.loads(json.dumps(file_inspection.to_dict()))['sql_status'] == 'file'

        def sample_callable() -> str:
            return 'SELECT 1'

        callable_provider = CallableSQL.from_callable(sample_callable)
        assert callable_provider.callable_name == 'sample_callable'
        assert callable_provider.module == __name__
        assert callable_provider.qualname == sample_callable.__qualname__

        callable_def = SQLTransformationDefinition(
            operation='dataframe',
            provider=CallableSQL(callable_name='raw_name', qualname='mod.fn'),
        )
        callable_inspection = callable_def.inspect_static()
        assert callable_inspection.provider_kind == 'callable'
        assert callable_inspection.sql_status == 'unresolved'
        assert callable_inspection.sql is None
        assert callable_inspection.callable_name == 'mod.fn'
        assert callable_inspection.is_resolved is False
        assert (
            callable_inspection.unresolved_reason
            == "Dynamic SQL callable 'mod.fn' is evaluated only at runtime"
        )

        fallback_def = SQLTransformationDefinition(
            operation='scalar',
            provider=CallableSQL(callable_name='only_name'),
        )
        assert fallback_def.inspect_static().callable_name == 'only_name'

    def test_to_dict_is_json_safe_and_never_touches_connections(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def boom(*args: object, **kwargs: object) -> object:
            raise AssertionError('definition serialization must not touch connections')

        monkeypatch.setattr(BaseHook, 'get_connection', boom)
        monkeypatch.setattr(Table, 'resolve_dialect', boom)
        monkeypatch.setattr(Table, 'as_asset', boom)

        src = _tbl('public.src', location='EU')
        dst = _tbl('public.dst', location='US')
        definition = SQLTransformationDefinition(
            operation='write',
            provider=SQLFileSource(
                file_path='q.sql',
                base_path='/dags',
                caller_dir='/host/secret-dir',
                search_dirs=('/search/host',),
                append_sql_suffix=True,
            ),
            source_conn='postgres_conn',
            inputs=(TableInput(table=src, name='source_table'),),
            output=dst,
            write_mode=modes.Merge(
                ('id',), ('name',), pre_truncate=True, update_where='t.x = 1'
            ),
            policy=ExecutionPolicy(
                dry_run=True,
                location='EU',
                lock_timeout=3000,
                statement_timeout='5s',
                job_timeout_ms=1000,
                priority='BATCH',
                maximum_bytes_billed=123,
            ),
            timestamp_column='updated_at',
            as_dict=False,
            parameter_names=('alpha', 'zeta'),
        )
        payload = definition.to_dict()
        text = json.dumps(payload)
        assert payload['operation'] == 'write'
        assert payload['provider'] == {
            'kind': 'file',
            'file_path': 'q.sql',
            'base_path': '/dags',
        }
        assert payload['inputs'] == [
            {'name': 'source_table', 'table': payload['inputs'][0]['table']}
        ]
        assert payload['inputs'][0]['table']['conn_id'] == 'postgres_conn'
        assert payload['inputs'][0]['table']['location'] == 'EU'
        assert payload['output']['table_name'] == 'public.dst'
        assert payload['write_mode'] == {
            'type': 'Merge',
            'conflict_columns': ['id'],
            'update_columns': ['name'],
            'pre_truncate': True,
            'update_where': 't.x = 1',
        }
        assert payload['policy'] == {
            'dry_run': True,
            'location': 'EU',
            'lock_timeout': 3000,
            'statement_timeout': '5s',
            'job_timeout_ms': 1000,
            'priority': 'BATCH',
            'maximum_bytes_billed': 123,
        }
        assert payload['timestamp_column'] == 'updated_at'
        assert payload['as_dict'] is False
        assert payload['parameter_names'] == ['alpha', 'zeta']
        assert 'caller_dir' not in text
        assert '/host/secret-dir' not in text
        assert '/search/host' not in text
        assert definition.input_tables == (src,)
        assert definition.effective_location() == 'EU'
        assert inspect_static(definition).sql_status == 'file'
        collected = collect_table_inputs(src, {'nested': {'ref': dst}})
        assert [item.table for item in collected] == [src, dst]

    def test_to_dict_provider_shapes(self) -> None:
        static = SQLTransformationDefinition(
            operation='write', provider=StaticSQL(sql='SELECT 1')
        ).to_dict()
        assert static['provider'] == {'kind': 'static', 'sql': 'SELECT 1'}
        assert static['output'] is None
        assert static['write_mode'] is None

        callable_def = SQLTransformationDefinition(
            operation='records',
            provider=CallableSQL(
                callable_name='fn', module='my.mod', qualname='my.mod.fn'
            ),
        ).to_dict()
        assert callable_def['provider'] == {
            'kind': 'callable',
            'callable_name': 'my.mod.fn',
            'module': 'my.mod',
        }

    def test_to_dict_manifest_path_omitted_when_none_and_included_when_set(
        self,
    ) -> None:
        without_manifest = SQLTransformationDefinition(
            operation='write',
            provider=SQLFileSource(file_path='q.sql', base_path='/dags'),
        ).to_dict()
        assert without_manifest['provider'] == {
            'kind': 'file',
            'file_path': 'q.sql',
            'base_path': '/dags',
        }
        assert 'manifest_path' not in without_manifest['provider']

        with_manifest = SQLTransformationDefinition(
            operation='write',
            provider=SQLFileSource(
                file_path='q.sql',
                base_path='/dags',
                manifest_path='manifests/prod.json',
                require_manifest_version=True,
                prefer_compiled=True,
            ),
        ).to_dict()
        assert with_manifest['provider'] == {
            'kind': 'file',
            'file_path': 'q.sql',
            'base_path': '/dags',
            'manifest_path': 'manifests/prod.json',
        }

    def test_effective_location_precedence_and_conflicts(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        t_eu = _tbl('public.a', location='EU')
        t_eu_dup = _tbl('public.b', location='EU')
        t_us = _tbl('public.c', location='US')
        out = _tbl('public.out', location='asia-east1')

        policy_wins = SQLTransformationDefinition(
            operation='ddl',
            provider=StaticSQL(sql='CREATE TABLE x (id INT)'),
            inputs=(TableInput(table=t_eu),),
            output=out,
            policy=ExecutionPolicy(location='us-central1'),
        )
        assert policy_wins.effective_location() == 'us-central1'

        ddl_output = SQLTransformationDefinition(
            operation='ddl',
            provider=StaticSQL(sql='CREATE TABLE x (id INT)'),
            inputs=(TableInput(table=t_eu),),
            output=out,
        )
        assert ddl_output.effective_location() == 'asia-east1'

        inherited = SQLTransformationDefinition(
            operation='write',
            provider=StaticSQL(sql='SELECT 1'),
            inputs=(TableInput(table=t_eu), TableInput(table=t_eu_dup)),
        )
        assert inherited.effective_location() == 'EU'

        conflict = SQLTransformationDefinition(
            operation='write',
            provider=StaticSQL(sql='SELECT 1'),
            inputs=(TableInput(table=t_eu), TableInput(table=t_us)),
        )
        with caplog.at_level('WARNING'):
            assert conflict.effective_location() is None
        assert 'Conflicting source_table locations' in caplog.text

        empty = SQLTransformationDefinition(
            operation='records', provider=StaticSQL(sql='SELECT 1')
        )
        assert empty.effective_location() is None

    def test_input_tables_deduplicates_by_pure_model_fields(self) -> None:
        first = Table(
            conn_id='postgres_conn',
            table_name='public.t',
            db_type='postgres',
            schema_fields=[{'name': 'a'}],
        )
        duplicate = Table(
            conn_id='postgres_conn',
            table_name='public.t',
            db_type='postgres',
            schema_fields=[{'name': 'b'}],
        )
        other = _tbl('public.other')
        definition = SQLTransformationDefinition(
            operation='write',
            provider=StaticSQL(sql='SELECT 1'),
            inputs=(
                TableInput(table=first, name='a'),
                TableInput(table=duplicate, name='b'),
                TableInput(table=other),
            ),
        )
        assert definition.input_tables == (first, other)

    def test_extract_parameter_names_sorted_without_values(self) -> None:
        assert extract_parameter_names(None) == ()
        assert extract_parameter_names(
            {'zeta': 'secret-z', 'alpha': 'secret-a'},
            {'beta': 'secret-b', 'alpha': 'secret-c'},
        ) == ('alpha', 'beta', 'zeta')
        assert extract_parameter_names(None, ['positional']) == ()
        assert extract_parameter_names({'api_key': 'super-secret'}) == ('api_key',)


class TestSharedHelpers:
    """Verify collect, resolve, materialize, and callable helpers."""

    def test_collect_table_inputs_dedup_exclusion_and_xcom_skip(self) -> None:
        t1 = _tbl('public.t1')
        t2 = _tbl('public.t2')
        out = _tbl('public.out')
        resolved: list[object] = []

        class Bomb:
            def resolve(self, context: object) -> object:
                resolved.append(context)
                raise AssertionError('resolve must not be called')

        bomb = Bomb()
        inputs = collect_table_inputs(
            t1,
            {
                'ref': t2,
                'output_table': out,
                'nested': [t1, out, bomb],
                'xcom': bomb,
            },
            bomb,
        )
        assert [(item.name, item.table) for item in inputs] == [
            ('source_table', t1),
            ('ref', t2),
            (None, out),
        ]
        assert resolved == []

        sequence = collect_table_inputs([t1, t2, t1], {'alias': t1})
        assert sequence == (
            TableInput(table=t1, name='alias'),
            TableInput(table=t2),
        )

    def test_resolve_file_sql_renders_path_suffix_and_base_dir(
        self, tmp_path: Path
    ) -> None:
        target = tmp_path / 'q_prod.sql'
        target.write_text('SELECT 42 AS answer', encoding='utf-8')

        rendered_path = resolve_file_sql(
            SQLFileSource(
                file_path='q_{{ env }}',
                search_dirs=(str(tmp_path),),
                append_sql_suffix=True,
            ),
            render_fn=lambda value: value.replace('{{ env }}', 'prod'),
        )
        assert rendered_path == 'SELECT 42 AS answer'

        by_base = resolve_file_sql(
            SQLFileSource(
                file_path='q_prod', base_path=str(tmp_path), append_sql_suffix=True
            )
        )
        assert by_base == 'SELECT 42 AS answer'

    def test_materialize_callable_sql_single_call_str_file_and_invalid(
        self, tmp_path: Path
    ) -> None:
        calls: list[str] = []

        def make_str(prefix: str) -> str:
            calls.append(prefix)
            return f'{prefix} SELECT 1'

        sql, variables = materialize_callable_sql(make_str, ('raw',), {})
        assert sql == 'raw SELECT 1'
        assert variables == {}
        assert calls == ['raw']

        sql_file = tmp_path / 'callable.sql'
        sql_file.write_text("SELECT '{{ who }}'", encoding='utf-8')

        def make_file() -> File:
            calls.append('file')
            return File('callable.sql', variables={'who': 'world'}, base_path=tmp_path)

        sql, variables = materialize_callable_sql(make_file, (), {})
        assert sql == "SELECT '{{ who }}'"
        assert variables == {'who': 'world'}
        assert calls == ['raw', 'file']

        def make_invalid() -> None:
            calls.append('invalid')

        with pytest.raises(ValueError, match='must return a SQL string or airsql'):
            materialize_callable_sql(make_invalid, (), {})
        assert calls == ['raw', 'file', 'invalid']

    def test_resolve_file_sql_and_artifact_render_manifest_and_forward_bundle(
        self, tmp_path: Path
    ) -> None:
        bundle_root = tmp_path / 'bundle'
        (bundle_root / 'sql').mkdir(parents=True)
        (bundle_root / 'compiled').mkdir(parents=True)
        (bundle_root / 'manifests').mkdir(parents=True)
        raw_bytes = b"SELECT 'raw'"
        compiled_bytes = b"SELECT 'compiled'"
        (bundle_root / 'sql' / 'orders.sql').write_bytes(raw_bytes)
        (bundle_root / 'compiled' / 'orders.sql').write_bytes(compiled_bytes)
        manifest = {
            'bundle_name': 'core',
            'bundle_version': 'v1',
            'artifacts': {
                'sql/orders.sql': {
                    'sha256': hashlib.sha256(raw_bytes).hexdigest(),
                    'compiled_path': 'compiled/orders.sql',
                    'compiled_sha256': hashlib.sha256(compiled_bytes).hexdigest(),
                }
            },
        }
        (bundle_root / 'manifests' / 'prod.json').write_text(
            json.dumps(manifest), encoding='utf-8'
        )
        active = ActiveBundle(
            name='core',
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )

        compiled_source = SQLFileSource(
            file_path='sql/orders.sql',
            manifest_path='manifests/{{ env }}.json',
            require_manifest_version=True,
            prefer_compiled=True,
        )
        sql_text, resolved_bundle, paired = resolve_file_artifact(
            compiled_source,
            render_fn=lambda value: value.replace('{{ env }}', 'prod'),
            context={'bundle': active},
        )
        assert sql_text == "SELECT 'compiled'"
        assert resolved_bundle == active
        assert isinstance(paired, PairedBundleArtifact)
        assert paired.manifest is not None
        assert paired.manifest.relative_path == 'manifests/prod.json'

        raw_source = SQLFileSource(
            file_path='sql/orders.sql',
            manifest_path='manifests/{{ env }}.json',
            prefer_compiled=False,
        )
        assert (
            resolve_file_sql(
                raw_source,
                render_fn=lambda value: value.replace('{{ env }}', 'prod'),
                bundle=active,
            )
            == "SELECT 'raw'"
        )

        unmanifested = SQLFileSource(file_path='sql/orders.sql')
        plain_sql, plain_bundle, plain_paired = resolve_file_artifact(
            unmanifested, context={'bundle': active}
        )
        assert plain_sql == "SELECT 'raw'"
        assert plain_bundle == active
        assert plain_paired is None

    def test_materialize_callable_sql_forwards_context_and_bundle(
        self, tmp_path: Path
    ) -> None:
        bundles: dict[str, ActiveBundle] = {}
        for label, version in (('a', 'v1'), ('b', 'v2')):
            root = tmp_path / f'bundle_{label}'
            (root / 'sql').mkdir(parents=True)
            (root / 'compiled').mkdir(parents=True)
            raw_bytes = f"SELECT 'raw_{label}'".encode()
            compiled_bytes = f"SELECT 'compiled_{label}'".encode()
            (root / 'sql' / 'dyn.sql').write_bytes(raw_bytes)
            (root / 'compiled' / 'dyn.sql').write_bytes(compiled_bytes)
            manifest = {
                'bundle_name': 'core',
                'bundle_version': version,
                'artifacts': {
                    'sql/dyn.sql': {
                        'sha256': hashlib.sha256(raw_bytes).hexdigest(),
                        'compiled_path': 'compiled/dyn.sql',
                        'compiled_sha256': hashlib.sha256(compiled_bytes).hexdigest(),
                    }
                },
            }
            (root / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
            bundles[label] = ActiveBundle(
                name='core',
                root=root,
                version=version,
                supports_versioning=True,
            )

        def build_file() -> File:
            return File(
                'sql/dyn.sql',
                variables={'tag': 'x'},
                manifest_path='manifest.json',
                prefer_compiled=True,
            )

        sql_a, vars_a = materialize_callable_sql(
            build_file, (), {}, context={'bundle': bundles['a']}
        )
        assert sql_a == "SELECT 'compiled_a'"
        assert vars_a == {'tag': 'x'}

        sql_b, vars_b = materialize_callable_sql(
            build_file, (), {}, bundle=bundles['b']
        )
        assert sql_b == "SELECT 'compiled_b'"
        assert vars_b == {'tag': 'x'}


class TestGetSQLDefinition:
    """Verify definition lookup for operators, XComArg, and decorator stubs."""

    def test_get_sql_definition_supports_definition_operator_and_xcom_stub(
        self,
    ) -> None:
        op = SQLDataFrameOperator(
            task_id='df_definition', sql='SELECT 1', source_conn='postgres_conn'
        )
        assert get_sql_definition(op) is op.definition
        assert get_sql_definition(op.definition) is op.definition
        assert get_sql_definition(SimpleNamespace(operator=op)) is op.definition
        assert get_sql_definition(SimpleNamespace(definition=op.definition)) is (
            op.definition
        )
        inspection = inspect_static(op)
        assert inspection.operation == 'dataframe'
        assert inspection.sql_status == 'static'
        assert inspection.sql == 'SELECT 1'
        assert inspection.is_resolved is True
        assert inspect_static(op.definition) == inspection

    def test_get_sql_definition_reconstructs_mapped_operator_statically(
        self,
    ) -> None:
        src = _tbl('public.src')
        src2 = _tbl('public.src2')
        dst = _tbl('public.dst')
        expanded = _tbl('public.expanded')
        called: list[tuple[object, object]] = []

        def python_callable(*args: object, **kwargs: object) -> str:
            called.append((args, kwargs))
            raise AssertionError('python_callable must not be invoked')

        def unmap() -> None:
            raise AssertionError('unmap must not be called')

        stub = SimpleNamespace(
            operator_class=SQLAppendOperator,
            partial_kwargs={
                'source_conn': 'postgres_conn',
                'source_table': src,
                'output_table': dst,
                'sql_file': 'orders_{{ env }}',
                'sql_search_dirs': ['/dags'],
                'template_vars': {'tbl': src2},
                'query_params': {'b': 'secret-b', 'a': 'secret-a'},
                'location': 'EU',
                'dry_run_flag': True,
            },
            python_callable=python_callable,
            op_kwargs_expand_input=SimpleNamespace(value={'expanded': expanded}),
            unmap=unmap,
        )
        definition = get_sql_definition(stub)
        assert called == []
        assert definition.operation == 'write'
        assert definition.provider == SQLFileSource(
            file_path='orders_{{ env }}',
            search_dirs=('/dags',),
            append_sql_suffix=True,
        )
        assert definition.source_conn == 'postgres_conn'
        assert definition.output == dst
        assert definition.write_mode == modes.Append()
        assert definition.policy.dry_run is True
        assert definition.policy.location == 'EU'
        assert definition.parameter_names == ('a', 'b')
        assert definition.inputs == (
            TableInput(table=src, name='source_table'),
            TableInput(table=src2, name='tbl'),
            TableInput(table=expanded, name='expanded'),
        )
        inspection = inspect_static(stub)
        assert inspection.provider_kind == 'file'
        assert inspection.sql_status == 'file'
        assert inspection.is_resolved is False

    def test_get_sql_definition_reconstructs_task_decorator_statically(self) -> None:
        src = _tbl('public.src')
        dst = _tbl('public.dst')
        called: list[object] = []

        def dynamic_sql() -> str:
            called.append('called')
            raise AssertionError('function must not be invoked')

        stub = SimpleNamespace(
            _airflow_is_task_decorator=True,
            operator_class=SQLToTableOperator,
            function=dynamic_sql,
            kwargs={
                'task_id': 'dynamic_task',
                'source_conn': 'postgres_conn',
                'source_table': src,
                'output_table': dst,
                'mode': modes.Replace(truncate=True),
                'template_vars': {'tbl': src},
                'query_params': {'limit': 10},
            },
        )
        definition = get_sql_definition(stub)
        assert called == []
        assert definition.operation == 'write'
        assert isinstance(definition.provider, CallableSQL)
        assert definition.provider.callable_name == 'dynamic_sql'
        assert definition.provider.module == __name__
        assert definition.provider.qualname == dynamic_sql.__qualname__
        assert definition.output == dst
        assert definition.write_mode == modes.Replace(truncate=True)
        assert definition.parameter_names == ('limit',)
        assert definition.input_tables == (src,)
        inspection = inspect_static(stub)
        assert inspection.provider_kind == 'callable'
        assert inspection.sql_status == 'unresolved'
        assert inspection.callable_name == dynamic_sql.__qualname__
        assert inspection.is_resolved is False
        assert (
            inspection.unresolved_reason
            == f"Dynamic SQL callable '{dynamic_sql.__qualname__}' "
            'is evaluated only at runtime'
        )

    def test_get_sql_definition_reconstructs_ddl_task_decorator(self) -> None:
        out = _tbl('public.ddl_out', location='EU')

        def ddl_sql() -> str:
            raise AssertionError('function must not be invoked')

        stub = SimpleNamespace(
            _airflow_is_task_decorator=True,
            operator_class=SQLToTableOperator,
            function=ddl_sql,
            kwargs={
                'source_conn': 'postgres_conn',
                'mode': modes.ExecuteDDL(),
                'ddl_output_table': out,
            },
        )
        definition = get_sql_definition(stub)
        assert definition.operation == 'ddl'
        assert definition.output == out
        assert definition.effective_location() == 'EU'

    def test_get_sql_definition_falls_back_to_conn_id_for_source_conn(self) -> None:
        def check_sql() -> str:
            raise AssertionError('function must not be invoked')

        stub = SimpleNamespace(
            _airflow_is_task_decorator=True,
            operator_class=SQLCheckOperator,
            function=check_sql,
            kwargs={'task_id': 'conn_id_check', 'conn_id': 'postgres_conn'},
        )
        definition = get_sql_definition(stub)
        assert definition.operation == 'check'
        assert definition.source_conn == 'postgres_conn'

    @pytest.mark.parametrize(
        'target',
        [object(), SimpleNamespace(), SimpleNamespace(operator=None)],
    )
    def test_get_sql_definition_rejects_invalid_targets(self, target: object) -> None:
        with pytest.raises(TypeError, match='Unsupported SQL definition target'):
            get_sql_definition(target)

    def test_get_sql_definition_and_resolve_write_mode_support_scd2(self) -> None:
        assert modes.SCD2 in _MODE_TYPES
        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            effective_at='2026-01-01T00:00:00Z',
        )
        assert _resolve_write_mode(SQLToTableOperator, {'mode': mode}) == mode

        def scd2_sql() -> str:
            raise AssertionError('function must not be invoked')

        stub = SimpleNamespace(
            _airflow_is_task_decorator=True,
            operator_class=SQLToTableOperator,
            function=scd2_sql,
            kwargs={
                'task_id': 'scd2_task',
                'source_conn': 'postgres_conn',
                'output_table': _tbl('public.dst'),
                'mode': mode,
            },
        )
        definition = get_sql_definition(stub)
        assert definition.operation == 'write'
        assert definition.write_mode == mode


class TestOperatorDefinitionWiring:
    """Verify direct operators expose definitions and lazy SQL sources."""

    def test_mutual_exclusivity_of_sql_and_sql_file(self) -> None:
        dst = _tbl('public.dst')
        with pytest.raises(
            ValueError, match='Provide either sql or sql_file, not both'
        ):
            SQLAppendOperator(
                task_id='both_append',
                sql='SELECT 1',
                sql_file='q.sql',
                output_table=dst,
                source_conn='postgres_conn',
            )
        with pytest.raises(ValueError, match='Either sql or sql_file must be provided'):
            SQLAppendOperator(
                task_id='neither_append',
                output_table=dst,
                source_conn='postgres_conn',
            )
        with pytest.raises(
            ValueError, match='Provide either sql or sql_file, not both'
        ):
            SQLCheckOperator(
                task_id='both_check',
                sql='SELECT 1',
                sql_file='q.sql',
                source_conn='postgres_conn',
            )
        with pytest.raises(ValueError, match='Either sql or sql_file must be provided'):
            SQLCheckOperator(task_id='neither_check', source_conn='postgres_conn')

    def test_operator_to_dict_excludes_runtime_kwargs_and_secrets(self) -> None:
        dst = _tbl('public.dst')
        src = _tbl('public.src')
        op = SQLAppendOperator(
            task_id='task_marker_xyz',
            sql='SELECT 1',
            output_table=dst,
            source_conn='postgres_conn',
            source_table=src,
            query_params={'api_key': 'super-secret', 'zeta': 'other-secret'},
            template_vars={'token': 'tok-123'},
            retries=3,
            pool='default_pool',
            params={'runtime_param': 'runtime-secret'},
            map_index_template='{{ task_id }}',
        )
        payload = op.definition.to_dict()
        serialized = json.dumps(payload)
        for forbidden in (
            'task_id',
            'retries',
            'pool',
            'map_index_template',
            'runtime-secret',
            'super-secret',
            'other-secret',
            'tok-123',
            'query_params',
            'template_vars',
        ):
            assert forbidden not in serialized
        assert payload['parameter_names'] == ['api_key', 'zeta']
        assert set(payload) == {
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
        }

    def test_direct_operators_sql_file_is_lazy_at_init_and_renders(
        self, tmp_path: Path
    ) -> None:
        dst = _tbl('public.dst')
        paths = {
            'append': tmp_path / 'append.sql',
            'merge': tmp_path / 'merge.sql',
            'dataframe': tmp_path / 'dataframe.sql',
            'records': tmp_path / 'records.sql',
            'scalar': tmp_path / 'scalar.sql',
            'check': tmp_path / 'check.sql',
        }
        ops = [
            SQLAppendOperator(
                task_id='lazy_append',
                sql_file=str(paths['append']),
                output_table=dst,
                source_conn='postgres_conn',
            ),
            SQLMergeOperator(
                task_id='lazy_merge',
                sql_file=str(paths['merge']),
                output_table=dst,
                conflict_columns=['id'],
                source_conn='postgres_conn',
            ),
            SQLDataFrameOperator(
                task_id='lazy_df',
                sql_file=str(paths['dataframe']),
                source_conn='postgres_conn',
            ),
            SQLRecordsOperator(
                task_id='lazy_records',
                sql_file=str(paths['records']),
                source_conn='postgres_conn',
            ),
            SQLScalarOperator(
                task_id='lazy_scalar',
                sql_file=str(paths['scalar']),
                source_conn='postgres_conn',
            ),
            SQLCheckOperator(
                task_id='lazy_check',
                sql_file=str(paths['check']),
                source_conn='postgres_conn',
            ),
        ]
        assert not any(path.exists() for path in paths.values())
        for op in ops:
            assert isinstance(op.definition.provider, SQLFileSource)
            inspection = op.inspect_static()
            assert inspection.provider_kind == 'file'
            assert inspection.sql_status == 'file'
            assert inspection.is_resolved is False

        for path in paths.values():
            path.write_text("SELECT '{{ ds }}' AS ds", encoding='utf-8')

        for op in ops:
            op.render_template_fields({'ds': '2026-01-15'})
            assert op.sql == "SELECT '2026-01-15' AS ds"

    def test_direct_operator_sql_file_renders_lazily_on_execute(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sql_path = tmp_path / 'scalar_exec.sql'
        sql_path.write_text("SELECT '{{ ds }}' AS ds", encoding='utf-8')
        seen_sql: list[str] = []

        class FakeBackend:
            def read_scalar(self, sql: str, params: object = None) -> int:
                _ = params
                seen_sql.append(sql)
                return 7

        monkeypatch.setattr(
            'airsql.operators.resolve_backend',
            lambda conn_id: FakeBackend(),
        )
        op = SQLScalarOperator(
            task_id='lazy_execute_scalar',
            sql_file=str(sql_path),
            source_conn='postgres_conn',
        )
        assert op.execute(cast('Any', {'ds': '2026-01-15'})) == 7
        assert seen_sql == ["SELECT '2026-01-15' AS ds"]

    def test_direct_operators_file_object_is_lazy_and_template_vars_win(
        self, tmp_path: Path
    ) -> None:
        sql_path = tmp_path / 'table.sql'
        sql_path.write_text("SELECT '{{ who }}' AS who", encoding='utf-8')
        file_op = SQLScalarOperator(
            task_id='file_scalar',
            sql=File('table.sql', variables={'who': 'from_file'}, base_path=tmp_path),
            source_conn='postgres_conn',
            template_vars={'who': 'from_template_vars'},
        )
        assert isinstance(file_op.definition.provider, SQLFileSource)
        assert file_op.definition.provider.file_path == 'table.sql'
        assert file_op.definition.provider.base_path == str(tmp_path)
        assert file_op.inspect_static().sql_status == 'file'
        file_op.render_template_fields({})
        assert file_op.sql == "SELECT 'from_template_vars' AS who"

        plain_file_op = SQLDataFrameOperator(
            task_id='file_df',
            sql=File('table.sql', variables={'who': 'from_file'}, base_path=tmp_path),
            source_conn='postgres_conn',
        )
        plain_file_op.render_template_fields({})
        assert plain_file_op.sql == "SELECT 'from_file' AS who"

    def test_direct_ddl_operator_with_output_table_defines_ddl_output(self) -> None:
        tbl = _tbl('public.x')
        op = SQLToTableOperator(
            task_id='direct_ddl_out',
            sql='CREATE TABLE public.x (id INT)',
            output_table=tbl,
            source_conn='postgres_conn',
            mode=modes.ExecuteDDL(),
        )
        assert op.definition.operation == 'ddl'
        assert op.definition.output == tbl
        assert op.output_table == tbl

    def test_operator_definition_matches_runtime_sql_after_rendering(
        self, tmp_path: Path
    ) -> None:
        sql_path = tmp_path / 'base.sql'
        sql_path.write_text('SELECT 1', encoding='utf-8')
        op = BaseSQLOperator(
            task_id='base_file',
            sql_file=str(sql_path),
            source_conn='postgres_conn',
        )
        op.render_template_fields({})
        assert op.sql == 'SELECT 1'
        provider = op.definition.provider
        assert isinstance(provider, SQLFileSource)
        assert provider.file_path == str(sql_path)
        assert provider.append_sql_suffix is True

    def test_operator_scd2_definition_and_json_safe_to_dict(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def boom(*args: object, **kwargs: object) -> object:
            raise AssertionError('definition serialization must not touch connections')

        monkeypatch.setattr(BaseHook, 'get_connection', boom)
        monkeypatch.setattr(Table, 'resolve_dialect', boom)

        mode = modes.SCD2(
            business_keys=('id',),
            tracked_columns=('tier',),
            effective_at='2026-01-01T00:00:00Z',
        )
        op = SQLToTableOperator(
            task_id='scd2_op',
            sql="SELECT 1 AS id, 'gold' AS tier",
            source_conn='postgres_conn',
            output_table=_tbl('public.dst'),
            mode=mode,
        )
        monkeypatch.setattr(Table, 'as_asset', boom)
        assert op.definition.write_mode == mode
        payload = op.definition.to_dict()
        encoded = json.dumps(payload)
        assert encoded
        assert payload['write_mode'] == {
            'type': 'SCD2',
            'business_keys': ['id'],
            'tracked_columns': ['tier'],
            'valid_from_column': 'valid_from',
            'valid_to_column': 'valid_to',
            'open_valid_to': None,
            'is_current_column': 'is_current',
            'effective_at': '2026-01-01T00:00:00+00:00',
            'effective_at_column': None,
            'duplicate_key_policy': 'error',
            'late_arrival_policy': 'error',
            'deduplicate_order_by': None,
        }
