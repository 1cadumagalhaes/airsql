"""Unit tests for airsql.File path resolution, single-pass Jinja rendering, and @sql.* merging."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import minijinja
import pytest
from airflow.sdk import DAG

import airsql.operators as ops_mod
from airsql.bundles import ActiveBundle, PairedBundleArtifact
from airsql.decorators import sql
from airsql.file import MINIJINJA_ENV, File, render_sql_template, resolve_sql_path
from airsql.operators import BaseSQLOperator, SQLAppendOperator
from airsql.table import Table


def _op(arg: object) -> Any:
    """Return the operator wrapped by a decorator-built ``XComArg``."""
    return cast('Any', arg).operator


class TestFileResolutionAndRendering:
    """Verify File path lookup and single-pass Jinja rendering."""

    def test_single_pass_preserves_unrendered_jinja_when_no_vars(self) -> None:
        raw = "SELECT * FROM tbl WHERE ds = '{{ ds }}' AND tag = '<tag>'"
        assert render_sql_template(raw, None) == raw
        assert render_sql_template(raw, {}) == raw

    def test_single_pass_renders_without_html_escaping(self) -> None:
        raw = "SELECT * FROM {{ table }} WHERE created > '{{ ds }}' AND name = '{{ name }}'"
        rendered = render_sql_template(
            raw, {'table': 'public.orders', 'ds': '2026-01-15', 'name': "O'Brien"}
        )
        assert (
            rendered
            == "SELECT * FROM public.orders WHERE created > '2026-01-15' AND name = 'O'Brien'"
        )

    def test_file_relative_path_and_variable_merging(self, tmp_path: Path) -> None:
        sql_file = tmp_path / 'query.sql'
        sql_file.write_text(
            "SELECT * FROM {{ schema }}.events WHERE ds = '{{ ds }}' AND env = '{{ env }}'",
            encoding='utf-8',
        )

        f = File(
            'query.sql',
            variables={'schema': 'raw', 'env': 'dev', 'ds': '2026-01-01'},
            base_path=tmp_path,
        )
        assert f.full_path == sql_file
        assert (
            f.render()
            == "SELECT * FROM raw.events WHERE ds = '2026-01-01' AND env = 'dev'"
        )
        assert (
            f.render(context={'ds': '2026-01-15', 'env': 'prod'})
            == "SELECT * FROM raw.events WHERE ds = '2026-01-15' AND env = 'prod'"
        )

    def test_resolve_sql_path_missing_raises(self, tmp_path: Path) -> None:
        with pytest.raises(FileNotFoundError, match='SQL file not found'):
            resolve_sql_path('does_not_exist.sql', base_path=tmp_path)

    def test_file_variables_merged_inside_sql_decorator(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        conn_registry: dict[str, str],
    ) -> None:
        sql_file = tmp_path / 'q.sql'
        sql_file.write_text(
            "SELECT * FROM {{ src_tbl }} WHERE region = '{{ region }}' "
            "AND ds = '{{ run_date }}'",
            encoding='utf-8',
        )
        dst = Table(conn_id='postgres_conn', table_name='public.out')
        calls: list[str] = []

        @sql.append(output_table=dst, source_conn='postgres_conn', region='latam')
        def load_events(run_date: str = '2026-01-10') -> File:
            calls.append('body')
            return File(
                'q.sql',
                variables={'src_tbl': 'raw.events', 'region': 'us'},
                base_path=tmp_path,
            )

        op = _op(load_events())
        # Parse-time construction never invokes the callable or reads the File.
        assert calls == []
        assert op.template_vars == {'region': 'latam'}
        assert (
            op.sql
            != "SELECT * FROM raw.events WHERE region = 'latam' AND ds = '2026-01-10'"
        )

        monkeypatch.setattr(SQLAppendOperator, 'execute', lambda self, ctx: 'stub')
        op.render_template_fields({})
        assert calls == []
        assert op.execute({}) == 'stub'
        assert calls == ['body']
        # File.variables merge first, then decorator vars, then bound call args.
        assert (
            op.sql
            == "SELECT * FROM raw.events WHERE region = 'latam' AND ds = '2026-01-10'"
        )

    def test_minijinja_normalizes_table_path_dates_and_containers(
        self, tmp_path: Path
    ) -> None:
        src = Table(conn_id='postgres_conn', table_name='public.orders')
        sql_path = tmp_path / 'sub' / 'q.sql'
        raw = (
            'SELECT {{ table }} AS tbl, '
            "'{{ path }}' AS p, "
            "'{{ run_date }}' AS d, "
            "'{{ run_dt }}' AS dt, "
            '{{ flags[1] }} AS flag, '
            '{{ tags | sort | join(",") }} AS tags, '
            '{{ pair.0 }}-{{ pair.1 }} AS pair'
        )
        rendered = render_sql_template(
            raw,
            {
                'table': src,
                'path': sql_path,
                'run_date': date(2026, 1, 15),
                'run_dt': datetime(2026, 1, 15, 8, 30, tzinfo=UTC),
                'flags': {1: True},
                'tags': {'b', 'a'},
                'pair': ('x', 2),
            },
        )
        assert f"'{sql_path}'" in rendered
        assert 'SELECT public.orders AS tbl' in rendered
        assert "'2026-01-15' AS d" in rendered
        assert "'2026-01-15 08:30:00+00:00' AS dt" in rendered
        assert 'True AS flag' in rendered
        assert 'a,b AS tags' in rendered
        assert 'x-2 AS pair' in rendered

    def test_minijinja_control_flow_filters_and_no_html_escaping(self) -> None:
        raw = (
            '{% if include_where %}'
            'SELECT \'{{ label | default("anon") }}\' AS lbl, '
            "'{{ tag }}' AS t, "
            '\'{{ ds | replace("-", "") }}\' AS ymd '
            'FROM tbl WHERE id IN ('
            '{% for item in items %}{{ item }}{% if not loop.last %}, {% endif %}{% endfor %}'
            ')'
            '{% endif %}'
        )
        rendered = render_sql_template(
            raw,
            {
                'include_where': True,
                'tag': "<tag> & O'Brien",
                'ds': '2026-01-15',
                'items': [10, 20, 30],
            },
        )
        assert (
            rendered
            == "SELECT 'anon' AS lbl, '<tag> & O'Brien' AS t, '20260115' AS ymd FROM tbl WHERE id IN (10, 20, 30)"
        )

    def test_operator_minijinja_and_dag_env_and_no_jinja2_references(self) -> None:
        dst = Table(conn_id='postgres_conn', table_name='public.dst')
        standalone = SQLAppendOperator(
            task_id='standalone_op',
            sql=(
                "SELECT '{{ task.entidade }}' AS ent, "
                '\'{{ ds | replace("-", "") }}\' AS ds_nodash, '
                "'{{ params.name }}' AS name, "
                "'{{ params.tag }}' AS tag"
            ),
            output_table=dst,
            source_conn='postgres_conn',
            entidade='orders',
        )
        standalone.render_template_fields({
            'task': standalone,
            'ds': '2026-01-15',
            'params': {'name': "O'Brien", 'tag': '<tag>'},
        })
        assert (
            standalone.sql
            == "SELECT 'orders' AS ent, '20260115' AS ds_nodash, 'O'Brien' AS name, '<tag>' AS tag"
        )

        with DAG(
            dag_id='dag_custom_filter',
            schedule=None,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            user_defined_filters={'shout': str.upper},
        ):
            dag_op = SQLAppendOperator(
                task_id='dag_op',
                sql="SELECT '{{ name | shout }}' AS name",
                output_table=dst,
                source_conn='postgres_conn',
            )
        dag_op.render_template_fields({'name': 'airsql'})
        assert dag_op.sql == "SELECT 'AIRSQL' AS name"

        custom_env = SimpleNamespace(
            from_string=lambda s: SimpleNamespace(render=lambda ctx: f'{s}:{ctx["v"]}')
        )
        explicit_op = SQLAppendOperator(
            task_id='explicit_env_op',
            sql='Q',
            output_table=dst,
            source_conn='postgres_conn',
        )
        explicit_op.render_template_fields({'v': 'ok'}, jinja_env=custom_env)
        assert explicit_op.sql == 'Q:ok'

        root = Path(__file__).resolve().parents[1]
        for rel_path in ('src/airsql/file.py', 'src/airsql/operators.py'):
            source = (root / rel_path).read_text(encoding='utf-8')
            assert 'jinja2' not in source

    def test_native_table_str_and_attributes_in_file_and_base_operator(
        self, tmp_path: Path
    ) -> None:
        tbl = Table(conn_id='postgres_conn', table_name='public.orders')
        sql_file = tmp_path / 'table_attrs.sql'
        sql_file.write_text(
            "SELECT * FROM {{ tbl }} WHERE meta = '{{ tbl.conn_id }}:{{ tbl.table_name }}'",
            encoding='utf-8',
        )

        f = File('table_attrs.sql', variables={'tbl': tbl}, base_path=tmp_path)
        assert (
            f.render()
            == "SELECT * FROM public.orders WHERE meta = 'postgres_conn:public.orders'"
        )

        bq_tbl = Table(conn_id='bigquery_conn', table_name='ds.events', project='p1')
        op = BaseSQLOperator(
            task_id='base_tbl_render',
            sql="SELECT * FROM {{ tbl }} WHERE meta = '{{ tbl.conn_id }}:{{ tbl.table_name }}'",
            source_conn='bigquery_conn',
            template_vars={'tbl': bq_tbl},
        )
        op.render_template_fields({})
        assert (
            op.sql
            == "SELECT * FROM `p1.ds.events` WHERE meta = 'bigquery_conn:ds.events'"
        )

    def test_strict_shared_minijinja_rejects_undefined_and_preserves_empty_passthrough(
        self,
    ) -> None:
        assert not hasattr(ops_mod, '_MINIJINJA_ENV')
        assert MINIJINJA_ENV.undefined_behavior == 'strict'

        # Empty variables/context preserves Airflow-templated strings untouched
        raw = "SELECT * FROM tbl WHERE ds = '{{ ds }}'"
        assert render_sql_template(raw, None) == raw
        assert render_sql_template(raw, {}) == raw

        standalone = BaseSQLOperator(
            task_id='empty_ctx', sql=raw, source_conn='postgres_conn'
        )
        standalone.render_template_fields({})
        assert standalone.sql == raw

        # Non-empty variables raise TemplateError on undefined variable
        with pytest.raises(minijinja.TemplateError, match='missing_var'):
            render_sql_template('SELECT {{ missing_var }}', {'present': 1})

        bad_op = BaseSQLOperator(
            task_id='bad_var',
            sql='SELECT {{ typo_var }}',
            source_conn='postgres_conn',
        )
        with pytest.raises(minijinja.TemplateError, match='typo_var'):
            bad_op.render_template_fields({'ds': '2026-01-15'})

    def test_file_manifest_is_lazy_and_switches_bundles_without_stale_cache(
        self, tmp_path: Path
    ) -> None:
        sql_file = File(
            'sql/query.sql',
            variables={'env': 'dev'},
            manifest_path='manifest.json',
            require_manifest_version=True,
            prefer_compiled=True,
        )
        assert sql_file.manifest_path == Path('manifest.json')
        assert sql_file.require_manifest_version is True
        assert sql_file.prefer_compiled is True
        assert sql_file._content is None
        assert sql_file._last_bundle_artifact is None

        bundles: dict[str, ActiveBundle] = {}
        for label, version in (('a', 'v1'), ('b', 'v2')):
            root = tmp_path / f'bundle_{label}'
            (root / 'sql').mkdir(parents=True)
            (root / 'compiled').mkdir(parents=True)
            raw_bytes = f"SELECT 'raw_{label}_{{{{ env }}}}'".encode()
            compiled_bytes = f"SELECT 'compiled_{label}_{{{{ env }}}}'".encode()
            (root / 'sql' / 'query.sql').write_bytes(raw_bytes)
            (root / 'compiled' / 'query.sql').write_bytes(compiled_bytes)
            manifest = {
                'bundle_name': 'analytics',
                'bundle_version': version,
                'artifacts': {
                    'sql/query.sql': {
                        'sha256': hashlib.sha256(raw_bytes).hexdigest(),
                        'compiled_path': 'compiled/query.sql',
                        'compiled_sha256': hashlib.sha256(compiled_bytes).hexdigest(),
                    }
                },
            }
            (root / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
            bundles[label] = ActiveBundle(
                name='analytics',
                root=root,
                version=version,
                supports_versioning=True,
            )

        assert (
            sql_file.read_content(bundle=bundles['a'])
            == "SELECT 'compiled_a_{{ env }}'"
        )
        assert isinstance(sql_file._last_bundle_artifact, PairedBundleArtifact)
        assert sql_file._last_bundle_artifact.bundle == bundles['a']
        assert sql_file._content is None
        assert (
            sql_file.render(context={'bundle': bundles['a'], 'env': 'prod'})
            == "SELECT 'compiled_a_prod'"
        )

        # Switching to bundle B must resolve bundle B's files rather than stale A data.
        assert (
            sql_file.read_content(context={'bundle': bundles['b']})
            == "SELECT 'compiled_b_{{ env }}'"
        )
        assert sql_file._last_bundle_artifact is not None
        assert sql_file._last_bundle_artifact.bundle == bundles['b']
        assert (
            sql_file.render(context={'bundle': bundles['b']})
            == "SELECT 'compiled_b_dev'"
        )

        raw_pref = File(
            'sql/query.sql',
            manifest_path='manifest.json',
            require_manifest_version=True,
            prefer_compiled=False,
        )
        assert raw_pref.read_content(bundle=bundles['a']) == "SELECT 'raw_a_{{ env }}'"

        # Unbundled File instances continue caching _content.
        plain_dir = tmp_path / 'plain'
        plain_dir.mkdir()
        plain_path = plain_dir / 'cached.sql'
        plain_path.write_text('SELECT 1', encoding='utf-8')
        plain_file = File('cached.sql', base_path=plain_dir)
        assert plain_file.read_content() == 'SELECT 1'
        assert plain_file._content == 'SELECT 1'
        plain_path.write_text('SELECT 2', encoding='utf-8')
        assert plain_file.read_content() == 'SELECT 1'

    def test_resolve_sql_path_preserves_explicit_absolute_and_base_path_with_bundle(
        self, tmp_path: Path
    ) -> None:
        bundle_root = tmp_path / 'bundle_root'
        bundle_root.mkdir()
        external_dir = tmp_path / 'external'
        external_dir.mkdir()
        abs_sql = external_dir / 'abs_query.sql'
        abs_sql.write_text('SELECT 1', encoding='utf-8')
        base_sql = external_dir / 'base_query.sql'
        base_sql.write_text('SELECT 2', encoding='utf-8')

        active = ActiveBundle(
            name='analytics',
            root=bundle_root,
            version='v1',
            supports_versioning=True,
        )
        assert resolve_sql_path(abs_sql, context={'bundle': active}) == abs_sql
        assert (
            resolve_sql_path('base_query.sql', base_path=external_dir, bundle=active)
            == base_sql.resolve()
        )
