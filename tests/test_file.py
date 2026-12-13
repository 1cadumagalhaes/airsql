"""Unit tests for airsql.File path resolution, single-pass Jinja rendering, and @sql.* merging."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from airsql.decorators import sql
from airsql.file import File, render_sql_template, resolve_sql_path
from airsql.table import Table

if TYPE_CHECKING:
    from pathlib import Path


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
        self, tmp_path: Path, conn_registry: dict[str, str]
    ) -> None:
        sql_file = tmp_path / 'q.sql'
        sql_file.write_text(
            "SELECT * FROM {{ src_tbl }} WHERE region = '{{ region }}' AND ds = '{{ ds }}'",
            encoding='utf-8',
        )
        dst = Table(conn_id='postgres_conn', table_name='public.out')

        @sql.append(output_table=dst, source_conn='postgres_conn', region='latam')
        def load_events(ds: str = '2026-01-10') -> File:
            return File(
                'q.sql',
                variables={'src_tbl': 'raw.events', 'region': 'us'},
                base_path=tmp_path,
            )

        op = load_events()
        assert op.template_vars['src_tbl'] == 'raw.events'
        assert op.template_vars['region'] == 'latam'
        assert op.template_vars['ds'] == '2026-01-10'

        op.render_template_fields({'ds': '2026-01-10'})
        assert (
            op.sql
            == "SELECT * FROM raw.events WHERE region = 'latam' AND ds = '2026-01-10'"
        )
