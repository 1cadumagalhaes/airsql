"""Unit tests for schema contracts, type parsers, and Table schema metadata."""

from __future__ import annotations

import datetime
import decimal
import json
import subprocess
import sys
from typing import Any, cast

import pandas as pd
import pyarrow as pa
import pytest
from google.cloud import bigquery as bq
from pydantic import ValidationError

from airsql import modes
from airsql.backends.bigquery import (
    BigQueryBackend,
    BigQuerySubmitOptions,
    _target_fingerprint,
)
from airsql.schema import (
    CanonicalType,
    ChangeKind,
    ColumnSpec,
    Dialect,
    SchemaChange,
    SchemaContract,
    SchemaContractError,
    SchemaDiff,
    SchemaSpec,
    column_spec_to_bigquery_field,
    column_spec_to_postgres_ddl,
    evaluate_schema_contract,
    parse_bigquery_type,
    parse_postgres_type,
    schema_from_arrow,
    schema_from_bigquery_fields,
    schema_from_dataframe,
    schema_from_postgres_columns,
)
from airsql.table import Table
from tests.conftest import FakeBigQueryHook, FakeBQClient, FakeBQJob


def _col(
    name: str,
    canonical: CanonicalType,
    *,
    raw: str | None = None,
    nullable: bool | None = True,
    has_default: bool = False,
    default_expression: str | None = None,
    precision: int | None = None,
    scale: int | None = None,
    max_length: int | None = None,
    element_type: CanonicalType | None = None,
    untyped_text: bool = False,
    ordinal: int = 0,
) -> ColumnSpec:
    return ColumnSpec(
        name=name,
        raw_type=raw or canonical.value,
        canonical_type=canonical,
        nullable=nullable,
        has_default=has_default,
        default_expression=default_expression,
        precision=precision,
        scale=scale,
        max_length=max_length,
        element_type=element_type,
        untyped_text=untyped_text,
        ordinal=ordinal,
    )


def _spec(*columns: ColumnSpec, dialect: Dialect | None = None) -> SchemaSpec:
    return SchemaSpec(columns=columns, dialect=dialect)


def _no_type_diff(
    source_col: ColumnSpec,
    target_col: ColumnSpec,
    contract: SchemaContract | None = None,
) -> SchemaDiff:
    return evaluate_schema_contract(
        _spec(source_col),
        _spec(target_col),
        contract or SchemaContract.compatible(),
    )


def _no_type_diff_of_specs(source: SchemaSpec, target: SchemaSpec) -> SchemaDiff:
    return evaluate_schema_contract(source, target, SchemaContract.compatible())


class TestModuleIsolation:
    def test_import_schema_without_optional_heavy_modules(self) -> None:
        script = """
import sys

class _BlockHeavy:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'pandas', 'pyarrow'} or fullname.startswith(
            'google.cloud.bigquery'
        ):
            raise ModuleNotFoundError(fullname)
        return None

sys.meta_path.insert(0, _BlockHeavy())
for name in list(sys.modules):
    if name == 'airsql' or name.startswith('airsql.'):
        del sys.modules[name]
import airsql.schema
heavy = [
    name
    for name in sys.modules
    if name.split('.')[0] in {'pandas', 'pyarrow'}
    or name.startswith('google.cloud.bigquery')
]
assert not heavy, heavy
"""
        result = subprocess.run(  # noqa: S603
            [sys.executable, '-c', script],
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )
        assert result.returncode == 0, result.stderr


class TestSchemaContractModel:
    def test_compatible_defaults(self) -> None:
        contract = SchemaContract.compatible()
        assert contract.new_columns == 'ignore'
        assert contract.missing_columns == 'allow_defaulted'
        assert contract.changed_columns == 'safe_cast'
        assert contract.nullability == 'allow_widening'
        assert contract.precision == 'allow_widening'
        assert contract.allow_column_reordering is True
        assert contract.type_overrides == {}
        assert contract.safe_casts == ()

    def test_strict_preset_and_override(self) -> None:
        strict = SchemaContract.strict()
        assert strict.new_columns == 'fail'
        assert strict.missing_columns == 'allow_defaulted'
        assert strict.changed_columns == 'fail'
        assert strict.nullability == 'strict'
        assert strict.precision == 'strict'
        custom = SchemaContract.strict(missing_columns='fail')
        assert custom.missing_columns == 'fail'
        assert custom.new_columns == 'fail'

    def test_evolve_preset(self) -> None:
        evolve = SchemaContract.evolve()
        assert evolve.new_columns == 'evolve'
        assert evolve.changed_columns == 'safe_cast'
        assert evolve.missing_columns == 'allow_defaulted'
        custom = SchemaContract.evolve(changed_columns='fail')
        assert custom.new_columns == 'evolve'
        assert custom.changed_columns == 'fail'

    def test_extra_forbidden_and_frozen(self) -> None:
        with pytest.raises(ValidationError):
            cast('Any', SchemaContract)(unknown_option=True)
        contract = SchemaContract.compatible()
        with pytest.raises(ValidationError):
            cast('Any', contract).new_columns = 'fail'

    def test_safe_casts_coerces_lists_and_to_dict_is_json_safe(self) -> None:
        contract = SchemaContract(
            type_overrides={'id': 'BIGINT'},
            safe_casts=[('INT32', 'INT64')],  # type: ignore[arg-type]
        )
        assert contract.safe_casts == (('INT32', 'INT64'),)
        data = contract.to_dict()
        assert data['type_overrides'] == {'id': 'BIGINT'}
        assert data['safe_casts'] == [['INT32', 'INT64']]
        assert json.loads(json.dumps(data)) == data
        assert SchemaContract(**data) == contract


class TestTableSchemaContractAndTempSchema:
    def test_schema_contract_field_roundtrip_and_json(self) -> None:
        contract = SchemaContract.strict()
        table = Table(
            conn_id='pg',
            table_name='public.orders',
            schema_contract=contract,
        )
        assert table.schema_contract == contract
        dumped = table.model_dump(mode='json')
        assert dumped['schema_contract']['new_columns'] == 'fail'
        schema = table.model_json_schema()
        assert 'schema_contract' in schema['properties']
        assert (
            table.model_copy(update={'schema_contract': None}).schema_contract is None
        )

    def test_schema_contract_rejects_invalid_contract_data(self) -> None:
        with pytest.raises(ValidationError):
            Table(
                conn_id='pg',
                table_name='public.orders',
                schema_contract={'new_columns': 'invalid'},  # type: ignore[arg-type]
            )

    def test_temp_schema_validator_accepts_valid_values(self) -> None:
        assert Table(conn_id='pg', table_name='public.t').temp_schema is None
        table = Table(
            conn_id='pg',
            table_name='public.t',
            temporary=True,
            temp_schema='scratch',
        )
        assert table.temp_schema == 'scratch'

    @pytest.mark.parametrize(
        'bad_schema', ['', '   ', ' tmp ', 'tmp ', ' tmp', '.', 'a.b', 'bad.schema']
    )
    def test_temp_schema_validator_rejects_empty_and_dots(
        self, bad_schema: str
    ) -> None:
        with pytest.raises(ValidationError):
            Table(
                conn_id='pg',
                table_name='public.t',
                temporary=True,
                temp_schema=bad_schema,
            )

    def test_str_regular_bigquery_and_temp_modes(self) -> None:
        regular = Table(conn_id='pg', table_name='analytics.orders')
        assert str(regular) == 'analytics.orders'

        bq_table = Table(
            conn_id='bq',
            table_name='ds.orders',
            project='my-proj',
            temporary=True,
            temp_schema='scratch',
        )
        assert str(bq_table) == '`my-proj.ds.orders`'

        schema_temp = Table(
            conn_id='pg',
            table_name='public.stage_orders',
            temporary=True,
            temp_schema='scratch',
            temporary_mode='schema',
        )
        assert str(schema_temp) == 'scratch.stage_orders'

        session_temp = Table(
            conn_id='pg',
            table_name='public.stage_orders',
            temporary=True,
            temp_schema='scratch',
            temporary_mode='session',
        )
        assert str(session_temp) == 'stage_orders'

        temp_without_schema = Table(
            conn_id='pg',
            table_name='public.stage_orders',
            temporary=True,
        )
        assert str(temp_without_schema) == 'public.stage_orders'


class TestParsePostgresType:
    @pytest.mark.parametrize(
        ('type_str', 'expected'),
        [
            ('bool', CanonicalType.BOOLEAN),
            ('boolean', CanonicalType.BOOLEAN),
            ('int2', CanonicalType.INT16),
            ('smallint', CanonicalType.INT16),
            ('smallserial', CanonicalType.INT16),
            ('int4', CanonicalType.INT32),
            ('integer', CanonicalType.INT32),
            ('int', CanonicalType.INT32),
            ('serial', CanonicalType.INT32),
            ('int8', CanonicalType.INT64),
            ('bigint', CanonicalType.INT64),
            ('bigserial', CanonicalType.INT64),
            ('float4', CanonicalType.FLOAT32),
            ('real', CanonicalType.FLOAT32),
            ('float8', CanonicalType.FLOAT64),
            ('double precision', CanonicalType.FLOAT64),
            ('bytea', CanonicalType.BYTES),
            ('json', CanonicalType.JSON),
            ('jsonb', CanonicalType.JSON),
            ('uuid', CanonicalType.STRING),
            ('text', CanonicalType.STRING),
            ('inet', CanonicalType.STRING),
            ('cidr', CanonicalType.STRING),
            ('macaddr', CanonicalType.STRING),
            ('date', CanonicalType.DATE),
            ('record', CanonicalType.STRUCT),
            ('custom_domain', CanonicalType.UNKNOWN),
            ('', CanonicalType.UNKNOWN),
        ],
    )
    def test_scalar_aliases(self, type_str: str, expected: CanonicalType) -> None:
        assert parse_postgres_type(type_str)[0] is expected

    @pytest.mark.parametrize(
        ('type_str', 'max_length'),
        [
            ('character varying(50)', 50),
            ('varchar(20)', 20),
            ('varchar', None),
            ('character(5)', 5),
            ('char(5)', 5),
            ('bpchar(10)', 10),
        ],
    )
    def test_string_length_types(self, type_str: str, max_length: int | None) -> None:
        assert parse_postgres_type(type_str) == (
            CanonicalType.STRING,
            None,
            None,
            max_length,
            None,
        )

    @pytest.mark.parametrize(
        ('type_str', 'precision', 'scale'),
        [
            ('numeric(10,2)', 10, 2),
            ('decimal(12, 4)', 12, 4),
            ('numeric(10)', 10, 0),
            ('numeric', None, None),
            ('decimal', None, None),
        ],
    )
    def test_numeric_types(
        self, type_str: str, precision: int | None, scale: int | None
    ) -> None:
        assert parse_postgres_type(type_str) == (
            CanonicalType.DECIMAL,
            precision,
            scale,
            None,
            None,
        )

    @pytest.mark.parametrize(
        ('type_str', 'expected'),
        [
            ('timestamp', CanonicalType.TIMESTAMP),
            ('timestamp without time zone', CanonicalType.TIMESTAMP),
            ('timestamp(3) without time zone', CanonicalType.TIMESTAMP),
            ('timestamp(6)', CanonicalType.TIMESTAMP),
            ('timestamptz', CanonicalType.TIMESTAMPTZ),
            ('timestamp with time zone', CanonicalType.TIMESTAMPTZ),
            ('timestamp(3) with time zone', CanonicalType.TIMESTAMPTZ),
            ('time', CanonicalType.TIME),
            ('time without time zone', CanonicalType.TIME),
            ('time(3) without time zone', CanonicalType.TIME),
            ('timetz', CanonicalType.TIMETZ),
            ('time with time zone', CanonicalType.TIMETZ),
            ('time(3) with time zone', CanonicalType.TIMETZ),
        ],
    )
    def test_timestamp_and_time_types(
        self, type_str: str, expected: CanonicalType
    ) -> None:
        assert parse_postgres_type(type_str) == (expected, None, None, None, None)

    @pytest.mark.parametrize(
        ('type_str', 'element'),
        [
            ('integer[]', CanonicalType.INT32),
            ('bigint[]', CanonicalType.INT64),
            ('text[]', CanonicalType.STRING),
            ('numeric(10,2)[]', CanonicalType.DECIMAL),
            ('varchar(20)[]', CanonicalType.STRING),
            ('timestamp with time zone[]', CanonicalType.TIMESTAMPTZ),
            ('_int4', CanonicalType.INT32),
            ('_text', CanonicalType.STRING),
            ('_numeric', CanonicalType.DECIMAL),
        ],
    )
    def test_array_types(self, type_str: str, element: CanonicalType) -> None:
        assert parse_postgres_type(type_str) == (
            CanonicalType.ARRAY,
            None,
            None,
            None,
            element,
        )


class TestParseBigqueryType:
    @pytest.mark.parametrize(
        ('type_str', 'expected'),
        [
            ('INT64', CanonicalType.INT64),
            ('INTEGER', CanonicalType.INT64),
            ('FLOAT64', CanonicalType.FLOAT64),
            ('FLOAT', CanonicalType.FLOAT64),
            ('BOOL', CanonicalType.BOOLEAN),
            ('BOOLEAN', CanonicalType.BOOLEAN),
            ('DATETIME', CanonicalType.TIMESTAMP),
            ('TIMESTAMP', CanonicalType.TIMESTAMPTZ),
            ('DATE', CanonicalType.DATE),
            ('TIME', CanonicalType.TIME),
            ('JSON', CanonicalType.JSON),
            ('RECORD', CanonicalType.STRUCT),
            ('STRUCT', CanonicalType.STRUCT),
            ('STRUCT<a INT64>', CanonicalType.STRUCT),
            ('GEOGRAPHY', CanonicalType.UNKNOWN),
            ('', CanonicalType.UNKNOWN),
        ],
    )
    def test_simple_types(self, type_str: str, expected: CanonicalType) -> None:
        assert parse_bigquery_type(type_str)[0] is expected

    def test_numeric_defaults_and_bounds(self) -> None:
        assert parse_bigquery_type('NUMERIC') == (
            CanonicalType.DECIMAL,
            38,
            9,
            None,
            None,
        )
        assert parse_bigquery_type('NUMERIC(10,2)') == (
            CanonicalType.DECIMAL,
            10,
            2,
            None,
            None,
        )
        assert parse_bigquery_type('BIGNUMERIC') == (
            CanonicalType.BIGDECIMAL,
            76,
            38,
            None,
            None,
        )
        assert parse_bigquery_type('BIGNUMERIC(20,4)') == (
            CanonicalType.BIGDECIMAL,
            20,
            4,
            None,
            None,
        )
        assert parse_bigquery_type('NUMERIC', precision=12, scale=3) == (
            CanonicalType.DECIMAL,
            12,
            3,
            None,
            None,
        )
        assert parse_bigquery_type('DECIMAL') == (
            CanonicalType.DECIMAL,
            38,
            9,
            None,
            None,
        )
        assert parse_bigquery_type('DECIMAL(12,3)') == (
            CanonicalType.DECIMAL,
            12,
            3,
            None,
            None,
        )

    def test_string_and_bytes_lengths(self) -> None:
        assert parse_bigquery_type('STRING(100)') == (
            CanonicalType.STRING,
            None,
            None,
            100,
            None,
        )
        assert parse_bigquery_type('BYTES(50)') == (
            CanonicalType.BYTES,
            None,
            None,
            50,
            None,
        )
        assert parse_bigquery_type('STRING', max_length=10)[3] == 10

    def test_arrays_via_syntax_and_mode(self) -> None:
        assert parse_bigquery_type('ARRAY<INT64>') == (
            CanonicalType.ARRAY,
            None,
            None,
            None,
            CanonicalType.INT64,
        )
        assert parse_bigquery_type('ARRAY<STRING>') == (
            CanonicalType.ARRAY,
            None,
            None,
            None,
            CanonicalType.STRING,
        )
        assert parse_bigquery_type('INT64', mode='REPEATED') == (
            CanonicalType.ARRAY,
            None,
            None,
            None,
            CanonicalType.INT64,
        )
        nested = parse_bigquery_type('ARRAY<NUMERIC(10,2)>')
        assert nested[0] is CanonicalType.ARRAY
        assert nested[4] is CanonicalType.DECIMAL


class TestSchemaExtractors:
    def test_schema_from_postgres_columns_rich_rows(self) -> None:
        rows = [
            (
                'id',
                'integer',
                'NO',
                True,
                "nextval('orders_id_seq'::regclass)",
            ),
            ('name', 'character varying(50)', 'YES', False, None),
            ('amount', 'numeric(10,2)', True, False, None),
            ('tags', 'text[]', 'YES', False, None),
        ]
        spec = schema_from_postgres_columns(rows)
        assert spec.dialect == 'postgres'
        assert spec.names == ('id', 'name', 'amount', 'tags')
        id_col, name_col, amount_col, tags_col = spec.columns
        assert id_col.canonical_type is CanonicalType.INT32
        assert id_col.nullable is False
        assert id_col.has_default is True
        assert id_col.default_expression == "nextval('orders_id_seq'::regclass)"
        assert id_col.ordinal == 0
        assert name_col.nullable is True
        assert name_col.max_length == 50
        assert amount_col.precision == 10
        assert amount_col.scale == 2
        assert amount_col.nullable is True
        assert tags_col.canonical_type is CanonicalType.ARRAY
        assert tags_col.element_type is CanonicalType.STRING
        assert tags_col.ordinal == 3
        assert spec.by_name['amount'] is amount_col

    def test_schema_from_postgres_columns_legacy_two_tuples(self) -> None:
        spec = schema_from_postgres_columns([('a', 'int4'), ('b', 'text')])
        assert [c.canonical_type for c in spec.columns] == [
            CanonicalType.INT32,
            CanonicalType.STRING,
        ]
        for col in spec.columns:
            assert col.nullable is True
            assert col.has_default is False
            assert col.default_expression is None
        assert [c.ordinal for c in spec.columns] == [0, 1]

    def test_schema_from_bigquery_fields_objects(self) -> None:
        fields = [
            bq.SchemaField('id', 'INTEGER', mode='REQUIRED'),
            bq.SchemaField('name', 'STRING', max_length=100),
            bq.SchemaField('amount', 'NUMERIC', precision=10, scale=2),
            bq.SchemaField('tags', 'STRING', mode='REPEATED'),
            bq.SchemaField('ts', 'TIMESTAMP'),
        ]
        spec = schema_from_bigquery_fields(fields)
        assert spec.dialect == 'bigquery'
        id_col, name_col, amount_col, tags_col, ts_col = spec.columns
        assert id_col.canonical_type is CanonicalType.INT64
        assert id_col.nullable is False
        assert id_col.raw_type == 'INTEGER'
        assert name_col.max_length == 100
        assert name_col.nullable is True
        assert amount_col.canonical_type is CanonicalType.DECIMAL
        assert amount_col.precision == 10
        assert amount_col.scale == 2
        assert tags_col.canonical_type is CanonicalType.ARRAY
        assert tags_col.element_type is CanonicalType.STRING
        assert tags_col.nullable is False
        assert ts_col.canonical_type is CanonicalType.TIMESTAMPTZ
        assert [c.ordinal for c in spec.columns] == [0, 1, 2, 3, 4]

    def test_schema_from_bigquery_fields_dict_repr_and_from_query(self) -> None:
        fields = [
            {
                'name': 'amount',
                'type': 'NUMERIC',
                'mode': 'NULLABLE',
                'precision': '10',
                'scale': '2',
                'defaultValueExpression': '0',
            },
            {
                'name': 'label',
                'field_type': 'STRING',
                'mode': 'NULLABLE',
                'maxLength': '20',
            },
            {'name': 'id', 'type': 'INTEGER', 'mode': 'REQUIRED'},
            {'name': 'tags', 'type': 'STRING', 'mode': 'REPEATED'},
        ]
        spec = schema_from_bigquery_fields(fields, from_query=True)
        amount, label, id_col, tags = spec.columns
        assert amount.canonical_type is CanonicalType.DECIMAL
        assert amount.precision == 10
        assert amount.scale == 2
        assert amount.nullable is None
        assert amount.has_default is True
        assert amount.default_expression == '0'
        assert label.max_length == 20
        assert label.nullable is None
        assert id_col.nullable is False
        assert tags.canonical_type is CanonicalType.ARRAY
        assert tags.nullable is False

        parsed = schema_from_bigquery_fields(fields)
        assert parsed.by_name['amount'].nullable is True
        assert parsed.by_name['label'].nullable is True

    def test_schema_from_dataframe_pandas_and_nullable_dtypes(self) -> None:
        df = pd.DataFrame({
            'i64': pd.Series([1, 2], dtype='int64'),
            'i32': pd.Series([1, 2], dtype='int32'),
            'f32': pd.Series([1.5, 2.5], dtype='float32'),
            'f64': pd.Series([1.5, None], dtype='float64'),
            'flag': pd.Series([True, False], dtype='bool'),
            'nullable_i16': pd.Series([1, pd.NA], dtype='Int16'),
            'nullable_i32': pd.Series([1, 2], dtype='Int32'),
            'nullable_i64': pd.Series([1, 2], dtype='Int64'),
            'nullable_f32': pd.Series([1.0, 2.0], dtype='Float32'),
            'nullable_bool': pd.Series([True, None], dtype='boolean'),
            'nullable_str': pd.Series(['a', None], dtype='string'),
        })
        spec = schema_from_dataframe(df)
        assert spec.dialect is None
        by_name = spec.by_name
        assert by_name['i64'].canonical_type is CanonicalType.INT64
        assert by_name['i64'].nullable is False
        assert by_name['i32'].canonical_type is CanonicalType.INT32
        assert by_name['f32'].canonical_type is CanonicalType.FLOAT32
        assert by_name['f64'].canonical_type is CanonicalType.FLOAT64
        assert by_name['f64'].nullable is True
        assert by_name['flag'].canonical_type is CanonicalType.BOOLEAN
        assert by_name['nullable_i16'].canonical_type is CanonicalType.INT16
        assert by_name['nullable_i16'].nullable is True
        assert by_name['nullable_i32'].canonical_type is CanonicalType.INT32
        assert by_name['nullable_i64'].canonical_type is CanonicalType.INT64
        assert by_name['nullable_f32'].canonical_type is CanonicalType.FLOAT32
        assert by_name['nullable_bool'].canonical_type is CanonicalType.BOOLEAN
        assert by_name['nullable_bool'].nullable is True
        assert by_name['nullable_str'].canonical_type is CanonicalType.STRING
        assert by_name['nullable_str'].nullable is True

    def test_schema_from_dataframe_object_inference(self) -> None:
        decimals = [
            decimal.Decimal('123.45'),
            decimal.Decimal('1.2'),
            decimal.Decimal('NaN'),
            decimal.Decimal('Infinity'),
            None,
        ]
        df = pd.DataFrame({
            'dec': pd.Series(decimals, dtype='object'),
            'ts_naive': pd.Series([datetime.datetime(2024, 1, 1), None]),  # noqa: DTZ001
            'ts_tz': pd.Series([
                datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC),
                None,
            ]),
            'd': pd.Series([datetime.date(2024, 1, 1), None], dtype='object'),
            't': pd.Series([datetime.time(1, 2), None], dtype='object'),
            'raw': pd.Series([b'x', None], dtype='object'),
            'obj': pd.Series([{'a': 1}, None], dtype='object'),
            'arr': pd.Series([[1, 2], None], dtype='object'),
            'b': pd.Series([True, None], dtype='object'),
            'i': pd.Series([1, None], dtype='object'),
            'f': pd.Series([1.5, None], dtype='object'),
            's': pd.Series(['x', None], dtype='object'),
            'nothing': pd.Series([None, None], dtype='object'),
        })
        by_name = schema_from_dataframe(df).by_name
        assert by_name['dec'].canonical_type is CanonicalType.DECIMAL
        assert by_name['dec'].precision == 5
        assert by_name['dec'].scale == 2
        assert by_name['ts_naive'].canonical_type is CanonicalType.TIMESTAMP
        assert by_name['ts_tz'].canonical_type is CanonicalType.TIMESTAMPTZ
        assert by_name['d'].canonical_type is CanonicalType.DATE
        assert by_name['t'].canonical_type is CanonicalType.TIME
        assert by_name['raw'].canonical_type is CanonicalType.BYTES
        assert by_name['obj'].canonical_type is CanonicalType.JSON
        assert by_name['arr'].canonical_type is CanonicalType.JSON
        assert by_name['b'].canonical_type is CanonicalType.BOOLEAN
        assert by_name['i'].canonical_type is CanonicalType.INT64
        assert by_name['f'].canonical_type is CanonicalType.FLOAT64
        assert by_name['s'].canonical_type is CanonicalType.STRING
        assert by_name['nothing'].canonical_type is CanonicalType.NULL
        assert by_name['nothing'].nullable is True

    def test_schema_from_dataframe_decimal_non_finite_guard(self) -> None:
        df = pd.DataFrame({
            'inf': pd.Series([decimal.Decimal('Infinity')], dtype='object')
        })
        col = schema_from_dataframe(df).by_name['inf']
        assert col.canonical_type is CanonicalType.DECIMAL
        assert col.precision is None
        assert col.scale is None

        nan_df = pd.DataFrame({
            'nan': pd.Series([decimal.Decimal('NaN')], dtype='object')
        })
        assert schema_from_dataframe(nan_df).by_name['nan'].canonical_type is (
            CanonicalType.NULL
        )

        mixed_df = pd.DataFrame({
            'amt': pd.Series(
                [decimal.Decimal(123456), decimal.Decimal('0.1234')],
                dtype='object',
            )
        })
        mixed_col = schema_from_dataframe(mixed_df).by_name['amt']
        assert mixed_col.canonical_type is CanonicalType.DECIMAL
        assert mixed_col.precision == 10
        assert mixed_col.scale == 4

    def test_schema_from_dataframe_arrow_dtypes(self) -> None:
        df = pd.DataFrame({
            'dec': pd.Series(
                [decimal.Decimal('1.23')],
                dtype=pd.ArrowDtype(pa.decimal128(10, 2)),
            ),
            'bigdec': pd.Series(
                [decimal.Decimal('1.23')],
                dtype=pd.ArrowDtype(pa.decimal256(50, 10)),
            ),
            'ts_tz': pd.Series(
                [datetime.datetime(2024, 1, 1)],  # noqa: DTZ001
                dtype=pd.ArrowDtype(pa.timestamp('us', tz='UTC')),
            ),
            'ts_naive': pd.Series(
                [datetime.datetime(2024, 1, 1)],  # noqa: DTZ001
                dtype=pd.ArrowDtype(pa.timestamp('us')),
            ),
            'd': pd.Series(
                [datetime.date(2024, 1, 1)],
                dtype=pd.ArrowDtype(pa.date32()),
            ),
            't': pd.Series(
                [datetime.time(1, 2, 3)],
                dtype=pd.ArrowDtype(pa.time64('us')),
            ),
            'raw': pd.Series([b'x'], dtype=pd.ArrowDtype(pa.binary())),
            'lst': pd.Series([[1, 2]], dtype=pd.ArrowDtype(pa.list_(pa.int32()))),
            'st': pd.Series(
                [{'a': 1}],
                dtype=pd.ArrowDtype(pa.struct([('a', pa.int64())])),
            ),
            'n': pd.Series([None], dtype=pd.ArrowDtype(pa.null())),
        })
        by_name = schema_from_dataframe(df).by_name
        assert by_name['dec'].canonical_type is CanonicalType.DECIMAL
        assert by_name['dec'].precision == 10
        assert by_name['dec'].scale == 2
        assert by_name['bigdec'].canonical_type is CanonicalType.BIGDECIMAL
        assert by_name['bigdec'].precision == 50
        assert by_name['bigdec'].scale == 10
        assert by_name['ts_tz'].canonical_type is CanonicalType.TIMESTAMPTZ
        assert by_name['ts_naive'].canonical_type is CanonicalType.TIMESTAMP
        assert by_name['d'].canonical_type is CanonicalType.DATE
        assert by_name['t'].canonical_type is CanonicalType.TIME
        assert by_name['raw'].canonical_type is CanonicalType.BYTES
        assert by_name['lst'].canonical_type is CanonicalType.ARRAY
        assert by_name['lst'].element_type is CanonicalType.INT32
        assert by_name['st'].canonical_type is CanonicalType.STRUCT
        assert by_name['n'].canonical_type is CanonicalType.NULL

    def test_schema_from_dataframe_empty_nullability(self) -> None:
        df = pd.DataFrame({
            'i': pd.Series([], dtype='int64'),
            'f': pd.Series([], dtype='float64'),
            'b': pd.Series([], dtype='bool'),
            'ni': pd.Series([], dtype='Int64'),
            's': pd.Series([], dtype='object'),
        })
        by_name = schema_from_dataframe(df).by_name
        assert by_name['i'].nullable is False
        assert by_name['f'].nullable is True
        assert by_name['b'].nullable is False
        assert by_name['ni'].nullable is True
        assert by_name['s'].nullable is True

    def test_schema_from_dataframe_type_overrides(self) -> None:
        df = pd.DataFrame({'a': [1], 'b': [2], 'c': [3]})
        pg_spec = schema_from_dataframe(
            df,
            type_overrides={'a': 'numeric(10,2)', 'b': 'BIGINT'},
        )
        assert pg_spec.by_name['a'].canonical_type is CanonicalType.DECIMAL
        assert pg_spec.by_name['a'].precision == 10
        assert pg_spec.by_name['a'].scale == 2
        assert pg_spec.by_name['a'].raw_type == 'numeric(10,2)'
        assert pg_spec.by_name['b'].canonical_type is CanonicalType.INT64

        bq_spec = schema_from_dataframe(
            df,
            dialect='bigquery',
            type_overrides={'a': 'NUMERIC(8,3)'},
        )
        assert bq_spec.dialect == 'bigquery'
        assert bq_spec.by_name['a'].canonical_type is CanonicalType.DECIMAL
        assert bq_spec.by_name['a'].precision == 8
        assert bq_spec.by_name['a'].scale == 3

    def test_schema_from_arrow_types_and_overlays(self) -> None:
        schema = pa.schema([
            pa.field('id', pa.int64(), nullable=False),
            pa.field('name', pa.string(), nullable=True),
            pa.field('amount', pa.decimal128(10, 2)),
            pa.field('ts_tz', pa.timestamp('us', tz='UTC')),
            pa.field('ts_naive', pa.timestamp('us')),
            pa.field('d', pa.date32()),
            pa.field('t', pa.time32('s')),
            pa.field('raw', pa.binary()),
            pa.field('tags', pa.list_(pa.int32())),
            pa.field('payload', pa.struct([('a', pa.int64())])),
            pa.field('empty', pa.null()),
            pa.field('u64', pa.uint64()),
        ])
        spec = schema_from_arrow(schema)
        assert spec.dialect == 'postgres'
        by_name = spec.by_name
        assert by_name['id'].canonical_type is CanonicalType.INT64
        assert by_name['u64'].canonical_type is CanonicalType.DECIMAL
        assert by_name['id'].nullable is False
        assert by_name['name'].nullable is True
        assert by_name['amount'].canonical_type is CanonicalType.DECIMAL
        assert by_name['amount'].precision == 10
        assert by_name['amount'].scale == 2
        assert by_name['ts_tz'].canonical_type is CanonicalType.TIMESTAMPTZ
        assert by_name['ts_naive'].canonical_type is CanonicalType.TIMESTAMP
        assert by_name['d'].canonical_type is CanonicalType.DATE
        assert by_name['t'].canonical_type is CanonicalType.TIME
        assert by_name['raw'].canonical_type is CanonicalType.BYTES
        assert by_name['tags'].canonical_type is CanonicalType.ARRAY
        assert by_name['tags'].element_type is CanonicalType.INT32
        assert by_name['payload'].canonical_type is CanonicalType.STRUCT
        assert by_name['empty'].canonical_type is CanonicalType.NULL
        assert all(not col.untyped_text for col in spec.columns)

    def test_schema_from_arrow_source_schema_and_type_overrides(self) -> None:
        schema = pa.schema([
            pa.field('amount', pa.string()),
            pa.field('label', pa.string()),
            pa.field('untyped', pa.string()),
        ])
        spec = schema_from_arrow(
            schema,
            source_schema={'amount': 'NUMERIC', 'label': 'STRING'},
            type_overrides={'amount': 'numeric(12,4)'},
        )
        amount, label, untyped = spec.columns
        assert amount.canonical_type is CanonicalType.DECIMAL
        assert amount.precision == 12
        assert amount.scale == 4
        assert amount.raw_type == 'numeric(12,4)'
        assert amount.untyped_text is False
        assert label.canonical_type is CanonicalType.STRING
        assert label.untyped_text is False
        assert untyped.untyped_text is False

        csv_spec = schema_from_arrow(
            schema,
            source_schema={'amount': 'INT64'},
            csv_untyped=True,
        )
        csv_by_name = csv_spec.by_name
        assert csv_by_name['amount'].canonical_type is CanonicalType.INT64
        assert csv_by_name['amount'].untyped_text is False
        assert csv_by_name['label'].untyped_text is True
        assert csv_by_name['untyped'].untyped_text is True
        assert csv_by_name['label'].nullable is True


class TestDdlHelpers:
    @pytest.mark.parametrize(
        ('canonical', 'expected'),
        [
            (CanonicalType.BOOLEAN, 'BOOLEAN'),
            (CanonicalType.INT16, 'SMALLINT'),
            (CanonicalType.INT32, 'INTEGER'),
            (CanonicalType.INT64, 'BIGINT'),
            (CanonicalType.FLOAT32, 'REAL'),
            (CanonicalType.FLOAT64, 'DOUBLE PRECISION'),
            (CanonicalType.BYTES, 'BYTEA'),
            (CanonicalType.DATE, 'DATE'),
            (CanonicalType.TIME, 'TIME'),
            (CanonicalType.TIMETZ, 'TIMETZ'),
            (CanonicalType.TIMESTAMP, 'TIMESTAMP'),
            (CanonicalType.TIMESTAMPTZ, 'TIMESTAMPTZ'),
            (CanonicalType.JSON, 'JSONB'),
            (CanonicalType.STRUCT, 'JSONB'),
            (CanonicalType.NULL, 'TEXT'),
            (CanonicalType.UNKNOWN, 'TEXT'),
        ],
    )
    def test_postgres_ddl_simple_types(
        self, canonical: CanonicalType, expected: str
    ) -> None:
        col = _col('x', canonical)
        assert column_spec_to_postgres_ddl(col) == expected

    def test_postgres_ddl_numeric_string_arrays_and_overrides(self) -> None:
        assert (
            column_spec_to_postgres_ddl(
                _col('x', CanonicalType.DECIMAL, precision=10, scale=2)
            )
            == 'NUMERIC(10,2)'
        )
        assert (
            column_spec_to_postgres_ddl(_col('x', CanonicalType.DECIMAL, precision=10))
            == 'NUMERIC(10,0)'
        )
        assert (
            column_spec_to_postgres_ddl(_col('x', CanonicalType.DECIMAL)) == 'NUMERIC'
        )
        assert (
            column_spec_to_postgres_ddl(
                _col('x', CanonicalType.BIGDECIMAL, precision=20, scale=4)
            )
            == 'NUMERIC(20,4)'
        )
        assert (
            column_spec_to_postgres_ddl(_col('x', CanonicalType.STRING, max_length=50))
            == 'VARCHAR(50)'
        )
        assert column_spec_to_postgres_ddl(_col('x', CanonicalType.STRING)) == 'TEXT'
        assert (
            column_spec_to_postgres_ddl(
                _col('x', CanonicalType.ARRAY, element_type=CanonicalType.INT32)
            )
            == 'INTEGER[]'
        )
        assert (
            column_spec_to_postgres_ddl(
                _col('x', CanonicalType.INT64),
                type_overrides={'x': 'custom_domain'},
            )
            == 'custom_domain'
        )

    def test_bigquery_field_rendering(self) -> None:
        assert column_spec_to_bigquery_field(_col('x', CanonicalType.INT64)) == {
            'name': 'x',
            'type': 'INT64',
            'mode': 'NULLABLE',
        }
        assert column_spec_to_bigquery_field(
            _col('x', CanonicalType.INT16, nullable=False)
        ) == {'name': 'x', 'type': 'INT64', 'mode': 'REQUIRED'}
        assert column_spec_to_bigquery_field(_col('x', CanonicalType.DECIMAL)) == {
            'name': 'x',
            'type': 'NUMERIC',
            'mode': 'NULLABLE',
        }
        assert column_spec_to_bigquery_field(
            _col('x', CanonicalType.DECIMAL, precision=10, scale=2)
        ) == {
            'name': 'x',
            'type': 'NUMERIC',
            'mode': 'NULLABLE',
            'precision': 10,
            'scale': 2,
        }
        assert (
            column_spec_to_bigquery_field(
                _col('x', CanonicalType.BIGDECIMAL, precision=76, scale=38)
            )['type']
            == 'BIGNUMERIC'
        )
        string_field = column_spec_to_bigquery_field(
            _col('x', CanonicalType.STRING, max_length=20)
        )
        assert string_field == {
            'name': 'x',
            'type': 'STRING',
            'mode': 'NULLABLE',
            'maxLength': 20,
        }
        assert bq.SchemaField.from_api_repr(string_field).max_length == 20
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.BYTES, max_length=8))[
                'maxLength'
            ]
            == 8
        )
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.TIMESTAMP))['type']
            == 'DATETIME'
        )
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.TIMESTAMPTZ))['type']
            == 'TIMESTAMP'
        )
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.JSON))['type']
            == 'JSON'
        )
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.STRUCT))['type']
            == 'RECORD'
        )
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.NULL))['type']
            == 'STRING'
        )
        assert (
            column_spec_to_bigquery_field(_col('x', CanonicalType.UNKNOWN))['type']
            == 'STRING'
        )
        assert column_spec_to_bigquery_field(
            _col('x', CanonicalType.ARRAY, element_type=CanonicalType.INT64)
        ) == {'name': 'x', 'type': 'INT64', 'mode': 'REPEATED'}
        assert column_spec_to_bigquery_field(
            _col('x', CanonicalType.INT64),
            type_overrides={'x': 'NUMERIC(8,3)'},
        ) == {
            'name': 'x',
            'type': 'NUMERIC',
            'mode': 'NULLABLE',
            'precision': 8,
            'scale': 3,
        }
        assert column_spec_to_bigquery_field(
            _col('x', CanonicalType.INT64, nullable=False),
            for_evolution=True,
        ) == {'name': 'x', 'type': 'INT64', 'mode': 'NULLABLE'}


class TestEvaluateNewAndMissingColumns:
    def test_new_columns_ignore(self) -> None:
        source = _spec(
            _col('id', CanonicalType.INT64), _col('extra', CanonicalType.STRING)
        )
        target = _spec(_col('id', CanonicalType.INT64))
        diff = evaluate_schema_contract(source, target, SchemaContract.compatible())
        assert diff.is_compatible
        assert diff.ignored_source_columns == ('extra',)
        assert diff.columns_to_add == ()
        change = diff.changes[0]
        assert change.column == 'extra'
        assert change.kind is ChangeKind.NEW_COLUMN
        assert change.severity == 'warning'
        assert diff.has_differences

    def test_new_columns_evolve_with_target_ddl(self) -> None:
        source = _spec(
            _col('id', CanonicalType.INT64), _col('extra', CanonicalType.STRING)
        )
        target = _spec(_col('id', CanonicalType.INT64))
        diff = evaluate_schema_contract(source, target, SchemaContract.evolve())
        assert diff.is_compatible
        assert len(diff.columns_to_add) == 1
        assert diff.columns_to_add[0].name == 'extra'
        change = diff.changes[0]
        assert change.kind is ChangeKind.NEW_COLUMN
        assert change.severity == 'info'
        assert change.action == 'add_column'

    def test_new_columns_evolve_forbidden_target_ddl(self) -> None:
        source = _spec(
            _col('id', CanonicalType.INT64), _col('extra', CanonicalType.STRING)
        )
        target = _spec(_col('id', CanonicalType.INT64))
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.evolve(),
            allow_target_ddl=False,
        )
        assert not diff.is_compatible
        assert diff.columns_to_add == ()
        change = diff.changes[0]
        assert change.kind is ChangeKind.NEW_COLUMN
        assert change.severity == 'error'
        assert 'DDL' in change.message
        assert 'forbidden' in change.message

    def test_new_columns_fail(self) -> None:
        source = _spec(
            _col('id', CanonicalType.INT64), _col('extra', CanonicalType.STRING)
        )
        target = _spec(_col('id', CanonicalType.INT64))
        diff = evaluate_schema_contract(
            source, target, SchemaContract.compatible(new_columns='fail')
        )
        assert not diff.is_compatible
        change = diff.changes[0]
        assert change.kind is ChangeKind.NEW_COLUMN
        assert change.severity == 'error'

    @pytest.mark.parametrize(
        ('policy', 'severity', 'omitted'),
        [
            ('fail', 'error', ()),
            ('allow_defaulted', 'info', ('d',)),
            ('allow_nullable', 'info', ('d',)),
            ('ignore', 'info', ('d',)),
        ],
    )
    def test_missing_defaulted_column(
        self, policy: str, severity: str, omitted: tuple[str, ...]
    ) -> None:
        source = _spec(_col('id', CanonicalType.INT64))
        target = _spec(
            _col('id', CanonicalType.INT64),
            _col(
                'd',
                CanonicalType.STRING,
                has_default=True,
                default_expression="'x'",
            ),
        )
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(missing_columns=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.OMITTED_DEFAULTED_COLUMN
        assert change.severity == severity
        assert diff.omitted_defaulted_columns == omitted

    @pytest.mark.parametrize(
        ('policy', 'severity'),
        [
            ('fail', 'error'),
            ('allow_defaulted', 'error'),
            ('allow_nullable', 'warning'),
            ('ignore', 'warning'),
        ],
    )
    def test_missing_nullable_column(self, policy: str, severity: str) -> None:
        source = _spec(_col('id', CanonicalType.INT64))
        target = _spec(
            _col('id', CanonicalType.INT64),
            _col('opt', CanonicalType.STRING, nullable=True),
        )
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(missing_columns=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.MISSING_NULLABLE_COLUMN
        assert change.severity == severity
        assert diff.omitted_defaulted_columns == ()

    @pytest.mark.parametrize(
        ('policy', 'severity'),
        [
            ('fail', 'error'),
            ('allow_defaulted', 'error'),
            ('allow_nullable', 'error'),
            ('ignore', 'warning'),
        ],
    )
    def test_missing_required_column(self, policy: str, severity: str) -> None:
        source = _spec(_col('id', CanonicalType.INT64))
        target = _spec(
            _col('id', CanonicalType.INT64),
            _col('req', CanonicalType.STRING, nullable=False),
        )
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(missing_columns=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.MISSING_REQUIRED_COLUMN
        assert change.severity == severity

    def test_missing_required_with_default_is_not_required_drift(self) -> None:
        source = _spec(_col('id', CanonicalType.INT64))
        target = _spec(
            _col('id', CanonicalType.INT64),
            _col(
                'req',
                CanonicalType.STRING,
                nullable=False,
                has_default=True,
            ),
        )
        diff = evaluate_schema_contract(source, target, SchemaContract.compatible())
        change = diff.changes[0]
        assert change.kind is ChangeKind.OMITTED_DEFAULTED_COLUMN
        assert change.severity == 'info'
        assert diff.omitted_defaulted_columns == ('req',)


class TestEvaluateOrderingAndMatching:
    def test_reordering_info_by_default_and_error_when_disallowed(self) -> None:
        source = _spec(
            _col('a', CanonicalType.INT64, ordinal=0),
            _col('b', CanonicalType.STRING, ordinal=1),
        )
        target = _spec(
            _col('b', CanonicalType.STRING, ordinal=0),
            _col('a', CanonicalType.INT64, ordinal=1),
        )
        allowed = evaluate_schema_contract(source, target, SchemaContract.compatible())
        assert allowed.reordered is True
        assert allowed.matched_columns == ('a', 'b')
        assert allowed.changes[0].kind is ChangeKind.COLUMN_REORDERED
        assert allowed.changes[0].severity == 'info'
        assert allowed.is_compatible

        denied = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(allow_column_reordering=False),
        )
        assert denied.reordered is True
        assert denied.changes[0].severity == 'error'
        assert not denied.is_compatible

    def test_same_order_has_no_reorder_change(self) -> None:
        source = _spec(
            _col('a', CanonicalType.INT64, ordinal=0),
            _col('b', CanonicalType.STRING, ordinal=1),
        )
        target = _spec(
            _col('a', CanonicalType.INT64, ordinal=0),
            _col('b', CanonicalType.STRING, ordinal=1),
        )
        diff = evaluate_schema_contract(source, target, SchemaContract.compatible())
        assert diff.reordered is False
        assert diff.changes == ()
        assert diff.matched_columns == ('a', 'b')

    def test_no_matching_columns_emits_incompatible_error(self) -> None:
        source = _spec(_col('a', CanonicalType.INT64))
        target = _spec(_col('b', CanonicalType.INT64))
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(missing_columns='ignore'),
        )
        incompatible = [
            change
            for change in diff.changes
            if change.kind is ChangeKind.TYPE_INCOMPATIBLE
        ]
        assert incompatible
        assert incompatible[0].severity == 'error'
        assert 'No incoming source columns match' in incompatible[0].message
        assert diff.matched_columns == ()
        assert not diff.is_compatible


class TestEvaluateTypeCompatibility:
    def test_identical_schemas_have_no_changes(self) -> None:
        col_a = _col('a', CanonicalType.INT64, nullable=False)
        col_b = _col('b', CanonicalType.STRING, max_length=20)
        diff = _no_type_diff_of_specs(_spec(col_a, col_b), _spec(col_a, col_b))
        assert diff.changes == ()
        assert diff.is_compatible
        assert not diff.has_differences
        assert diff.errors == ()
        assert diff.warnings == ()

    @pytest.mark.parametrize(
        ('policy', 'severity', 'compatible'),
        [
            ('strict', 'error', False),
            ('allow_widening', 'info', True),
            ('ignore', 'info', True),
        ],
    )
    def test_decimal_widening_policy(
        self, policy: str, severity: str, compatible: bool
    ) -> None:
        source = _col('amount', CanonicalType.DECIMAL, precision=10, scale=2)
        target = _col('amount', CanonicalType.DECIMAL, precision=20, scale=4)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(precision=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.PRECISION_WIDENED
        assert change.severity == severity
        assert diff.is_compatible is compatible

    @pytest.mark.parametrize(
        ('policy', 'severity'),
        [
            ('strict', 'error'),
            ('allow_widening', 'error'),
            ('ignore', 'warning'),
        ],
    )
    def test_decimal_narrowing_policy(self, policy: str, severity: str) -> None:
        source = _col('amount', CanonicalType.DECIMAL, precision=20, scale=4)
        target = _col('amount', CanonicalType.DECIMAL, precision=10, scale=2)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(precision=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.PRECISION_NARROWED
        assert change.severity == severity

    def test_decimal_equal_bounds_have_no_change(self) -> None:
        source = _col('amount', CanonicalType.DECIMAL, precision=10, scale=2)
        target = _col('amount', CanonicalType.DECIMAL, precision=10, scale=2)
        assert _no_type_diff(source, target).changes == ()

    def test_decimal_unbounded_bounds(self) -> None:
        bounded = _col('amount', CanonicalType.DECIMAL, precision=10, scale=2)
        unbounded = _col('amount', CanonicalType.DECIMAL)
        widened = _no_type_diff(bounded, unbounded)
        assert widened.changes[0].kind is ChangeKind.PRECISION_WIDENED
        assert widened.is_compatible
        narrowed = _no_type_diff(unbounded, bounded)
        assert narrowed.changes[0].kind is ChangeKind.PRECISION_NARROWED
        assert not narrowed.is_compatible
        same = _no_type_diff(unbounded, unbounded)
        assert same.changes == ()

    def test_decimal_integer_digits_narrowing(self) -> None:
        source = _col('amount', CanonicalType.DECIMAL, precision=12, scale=2)
        target = _col('amount', CanonicalType.DECIMAL, precision=8, scale=4)
        diff = _no_type_diff(source, target)
        assert diff.changes[0].kind is ChangeKind.PRECISION_NARROWED
        assert diff.changes[0].severity == 'error'

    @pytest.mark.parametrize(
        ('policy', 'severity'),
        [
            ('strict', 'error'),
            ('allow_widening', 'info'),
            ('ignore', 'info'),
        ],
    )
    def test_string_length_widening_policy(self, policy: str, severity: str) -> None:
        source = _col('name', CanonicalType.STRING, max_length=10)
        target = _col('name', CanonicalType.STRING, max_length=20)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(precision=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.PRECISION_WIDENED
        assert change.severity == severity

    @pytest.mark.parametrize(
        ('policy', 'severity'),
        [
            ('strict', 'error'),
            ('allow_widening', 'error'),
            ('ignore', 'warning'),
        ],
    )
    def test_string_length_narrowing_policy(self, policy: str, severity: str) -> None:
        source = _col('name', CanonicalType.STRING, max_length=20)
        target = _col('name', CanonicalType.STRING, max_length=10)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(precision=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.PRECISION_NARROWED
        assert change.severity == severity

    def test_string_length_unbounded_and_equal(self) -> None:
        bounded = _col('name', CanonicalType.STRING, max_length=10)
        unbounded = _col('name', CanonicalType.STRING)
        assert _no_type_diff(bounded, unbounded).changes[0].kind is (
            ChangeKind.PRECISION_WIDENED
        )
        assert _no_type_diff(unbounded, bounded).changes[0].kind is (
            ChangeKind.PRECISION_NARROWED
        )
        assert _no_type_diff(unbounded, unbounded).changes == ()
        equal = _no_type_diff(
            _col('name', CanonicalType.STRING, max_length=10),
            _col('name', CanonicalType.STRING, max_length=10),
        )
        assert equal.changes == ()

    def test_bytes_length_changes_use_precision_policy(self) -> None:
        source = _col('raw', CanonicalType.BYTES, max_length=16)
        target = _col('raw', CanonicalType.BYTES, max_length=8)
        diff = _no_type_diff(source, target)
        assert diff.changes[0].kind is ChangeKind.PRECISION_NARROWED
        assert not diff.is_compatible

    @pytest.mark.parametrize(
        ('source_type', 'target_type'),
        [
            (CanonicalType.INT16, CanonicalType.INT32),
            (CanonicalType.INT16, CanonicalType.INT64),
            (CanonicalType.INT16, CanonicalType.FLOAT32),
            (CanonicalType.INT16, CanonicalType.FLOAT64),
            (CanonicalType.INT16, CanonicalType.DECIMAL),
            (CanonicalType.INT16, CanonicalType.BIGDECIMAL),
            (CanonicalType.INT32, CanonicalType.INT64),
            (CanonicalType.INT32, CanonicalType.FLOAT64),
            (CanonicalType.INT32, CanonicalType.DECIMAL),
            (CanonicalType.INT32, CanonicalType.BIGDECIMAL),
            (CanonicalType.INT64, CanonicalType.DECIMAL),
            (CanonicalType.INT64, CanonicalType.BIGDECIMAL),
            (CanonicalType.FLOAT32, CanonicalType.FLOAT64),
            (CanonicalType.DATE, CanonicalType.TIMESTAMP),
            (CanonicalType.JSON, CanonicalType.STRING),
        ],
    )
    def test_builtin_safe_casts(
        self, source_type: CanonicalType, target_type: CanonicalType
    ) -> None:
        source = _col('x', source_type)
        target = _col('x', target_type)
        diff = _no_type_diff(source, target)
        assert len(diff.changes) == 1
        change = diff.changes[0]
        assert change.kind is ChangeKind.TYPE_SAFE_CAST
        assert change.severity == 'info'
        assert change.action == 'cast'
        assert diff.cast_columns == {'x': target}
        assert diff.is_compatible

    def test_decimal_to_bigdecimal_fits_default_bq_bounds(self) -> None:
        source = _col('x', CanonicalType.DECIMAL, precision=10, scale=2)
        target = _col('x', CanonicalType.BIGDECIMAL, precision=76, scale=38)
        diff = _no_type_diff(source, target)
        assert diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
        assert diff.cast_columns == {'x': target}

    def test_decimal_to_bigdecimal_overflow(self) -> None:
        source = _col('x', CanonicalType.DECIMAL, precision=40, scale=10)
        target = _col('x', CanonicalType.BIGDECIMAL, precision=20, scale=5)
        diff = _no_type_diff(source, target)
        assert diff.changes[0].kind is ChangeKind.PRECISION_NARROWED
        assert diff.changes[0].severity == 'error'
        ignored = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(precision='ignore'),
        )
        assert ignored.is_compatible
        assert ignored.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
        assert ignored.changes[0].severity == 'info'
        assert ignored.cast_columns == {'x': target}

    @pytest.mark.parametrize(
        ('source_type', 'target_type'),
        [
            (CanonicalType.INT64, CanonicalType.INT32),
            (CanonicalType.INT32, CanonicalType.INT16),
            (CanonicalType.INT64, CanonicalType.FLOAT64),
            (CanonicalType.INT32, CanonicalType.FLOAT32),
            (CanonicalType.FLOAT64, CanonicalType.FLOAT32),
            (CanonicalType.FLOAT64, CanonicalType.INT64),
            (CanonicalType.FLOAT64, CanonicalType.DECIMAL),
            (CanonicalType.DECIMAL, CanonicalType.INT64),
            (CanonicalType.DECIMAL, CanonicalType.FLOAT64),
            (CanonicalType.BIGDECIMAL, CanonicalType.DECIMAL),
            (CanonicalType.STRING, CanonicalType.INT64),
            (CanonicalType.STRING, CanonicalType.DECIMAL),
            (CanonicalType.STRING, CanonicalType.TIMESTAMP),
            (CanonicalType.STRING, CanonicalType.BOOLEAN),
            (CanonicalType.STRING, CanonicalType.DATE),
            (CanonicalType.TIMESTAMPTZ, CanonicalType.TIMESTAMP),
            (CanonicalType.TIMESTAMP, CanonicalType.TIMESTAMPTZ),
            (CanonicalType.TIMESTAMP, CanonicalType.DATE),
            (CanonicalType.TIMESTAMPTZ, CanonicalType.DATE),
            (CanonicalType.BOOLEAN, CanonicalType.INT64),
            (CanonicalType.ARRAY, CanonicalType.STRING),
            (CanonicalType.STRUCT, CanonicalType.INT64),
            (CanonicalType.JSON, CanonicalType.STRUCT),
        ],
    )
    def test_incompatible_type_changes(
        self, source_type: CanonicalType, target_type: CanonicalType
    ) -> None:
        source = _col(
            'x',
            source_type,
            element_type=(
                CanonicalType.INT32 if source_type is CanonicalType.ARRAY else None
            ),
        )
        target = _col('x', target_type)
        diff = _no_type_diff(source, target)
        assert len(diff.changes) == 1
        assert diff.changes[0].kind is ChangeKind.TYPE_INCOMPATIBLE
        assert diff.changes[0].severity == 'error'
        assert not diff.is_compatible
        assert diff.cast_columns == {}

    @pytest.mark.parametrize(
        ('source_type', 'target_precision', 'target_scale', 'should_fit'),
        [
            (CanonicalType.INT16, 5, 0, True),
            (CanonicalType.INT16, 4, 0, False),
            (CanonicalType.INT32, 10, 0, True),
            (CanonicalType.INT32, 9, 0, False),
            (CanonicalType.INT64, 19, 0, True),
            (CanonicalType.INT64, 18, 0, False),
            (CanonicalType.INT64, 20, 1, True),
            (CanonicalType.INT64, 21, 2, True),
            (CanonicalType.INT64, 20, 2, False),
            (CanonicalType.INT64, 21, 3, False),
        ],
    )
    def test_int_to_decimal_bounds(
        self,
        source_type: CanonicalType,
        target_precision: int,
        target_scale: int,
        should_fit: bool,
    ) -> None:
        source = _col('x', source_type)
        target = _col(
            'x',
            CanonicalType.DECIMAL,
            precision=target_precision,
            scale=target_scale,
        )
        diff = _no_type_diff(source, target)
        if should_fit:
            assert diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
            assert diff.is_compatible
        else:
            assert diff.changes[0].kind is ChangeKind.PRECISION_NARROWED
            assert diff.changes[0].severity == 'error'
            assert not diff.is_compatible

    def test_int_to_decimal_unbounded_target_fits(self) -> None:
        source = _col('x', CanonicalType.INT64)
        target = _col('x', CanonicalType.DECIMAL)
        diff = _no_type_diff(source, target)
        assert diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST

    def test_int_to_decimal_overflow_with_precision_ignore(self) -> None:
        source = _col('x', CanonicalType.INT64)
        target = _col('x', CanonicalType.DECIMAL, precision=10, scale=2)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(precision='ignore'),
        )
        assert diff.is_compatible
        assert diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
        assert diff.changes[0].severity == 'info'
        assert diff.cast_columns == {'x': target}

    def test_changed_columns_fail_turns_safe_cast_into_error(self) -> None:
        source = _col('x', CanonicalType.INT32)
        target = _col('x', CanonicalType.INT64)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(changed_columns='fail'),
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.TYPE_SAFE_CAST
        assert change.severity == 'error'
        assert change.action is None
        assert diff.cast_columns == {}
        assert not diff.is_compatible

    def test_array_element_recursion(self) -> None:
        source = _col('tags', CanonicalType.ARRAY, element_type=CanonicalType.INT32)
        target = _col('tags', CanonicalType.ARRAY, element_type=CanonicalType.INT64)
        safe = _no_type_diff(source, target)
        assert safe.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
        assert safe.changes[0].severity == 'info'
        assert safe.cast_columns == {'tags': target}

        incompatible_target = _col(
            'tags', CanonicalType.ARRAY, element_type=CanonicalType.INT16
        )
        bad = _no_type_diff(source, incompatible_target)
        assert bad.changes[0].kind is ChangeKind.TYPE_INCOMPATIBLE
        assert bad.changes[0].severity == 'error'

        string_array = _col(
            'tags', CanonicalType.ARRAY, element_type=CanonicalType.STRING
        )
        bad_string = _no_type_diff(string_array, target)
        assert bad_string.changes[0].kind is ChangeKind.TYPE_INCOMPATIBLE

    def test_array_recursion_handles_precision_policy(self) -> None:
        source = _col(
            'amounts',
            CanonicalType.ARRAY,
            element_type=CanonicalType.DECIMAL,
        )
        target = _col(
            'amounts',
            CanonicalType.ARRAY,
            element_type=CanonicalType.DECIMAL,
        )
        assert _no_type_diff(source, target).changes == ()

    def test_explicit_safe_casts_raw_and_canonical_names(self) -> None:
        source = _col('x', CanonicalType.STRING, raw='text')
        target = _col('x', CanonicalType.INT64, raw='int8')
        contract = SchemaContract.compatible(safe_casts=(('STRING', 'INT64'),))
        diff = _no_type_diff(source, target, contract)
        assert diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
        assert diff.cast_columns == {'x': target}

        raw_contract = SchemaContract.compatible(safe_casts=(('text', 'int8'),))
        raw_diff = _no_type_diff(source, target, raw_contract)
        assert raw_diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST

        lower_contract = SchemaContract.compatible(safe_casts=(('string', 'int64'),))
        assert (
            _no_type_diff(source, target, lower_contract).changes[0].kind
            is ChangeKind.TYPE_SAFE_CAST
        )

    def test_explicit_safe_cast_allows_timestamp_pair(self) -> None:
        source = _col('ts', CanonicalType.TIMESTAMPTZ, raw='timestamptz')
        target = _col('ts', CanonicalType.TIMESTAMP, raw='timestamp')
        contract = SchemaContract.compatible(safe_casts=(('TIMESTAMPTZ', 'TIMESTAMP'),))
        diff = _no_type_diff(source, target, contract)
        assert diff.changes[0].kind is ChangeKind.TYPE_SAFE_CAST
        assert diff.is_compatible

    def test_null_source_type_is_compatible_with_any_target_type(self) -> None:
        source = _col('x', CanonicalType.NULL)
        target = _col('x', CanonicalType.INT64, nullable=True)
        diff = _no_type_diff(source, target)
        assert diff.changes == ()
        assert diff.is_compatible

    def test_untyped_text_source_skips_type_checks(self) -> None:
        source = _col(
            'x',
            CanonicalType.STRING,
            raw='string',
            untyped_text=True,
            nullable=False,
        )
        target = _col('x', CanonicalType.INT64, nullable=False)
        diff = _no_type_diff(source, target)
        assert diff.changes == ()
        assert diff.is_compatible


class TestEvaluateNullability:
    @pytest.mark.parametrize(
        ('source_nullable', 'policy', 'severity'),
        [
            (True, 'strict', 'error'),
            (True, 'allow_widening', 'error'),
            (True, 'ignore', 'warning'),
            (None, 'strict', 'error'),
            (None, 'allow_widening', 'warning'),
            (None, 'ignore', 'info'),
        ],
    )
    def test_nullability_narrowed(
        self, source_nullable: bool | None, policy: str, severity: str
    ) -> None:
        source = _col('x', CanonicalType.INT64, nullable=source_nullable)
        target = _col('x', CanonicalType.INT64, nullable=False)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(nullability=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.NULLABILITY_NARROWED
        assert change.severity == severity

    @pytest.mark.parametrize(
        ('policy', 'severity'),
        [
            ('strict', 'error'),
            ('allow_widening', 'info'),
            ('ignore', 'info'),
        ],
    )
    def test_nullability_widened(self, policy: str, severity: str) -> None:
        source = _col('x', CanonicalType.INT64, nullable=False)
        target = _col('x', CanonicalType.INT64, nullable=True)
        diff = _no_type_diff(
            source,
            target,
            SchemaContract.compatible(nullability=policy),  # type: ignore[arg-type]
        )
        change = diff.changes[0]
        assert change.kind is ChangeKind.NULLABILITY_WIDENED
        assert change.severity == severity

    def test_null_source_into_not_null_target(self) -> None:
        source = _col('x', CanonicalType.NULL, nullable=True)
        target = _col('x', CanonicalType.INT64, nullable=False)
        diff = _no_type_diff(source, target)
        assert [c.kind for c in diff.changes] == [ChangeKind.NULLABILITY_NARROWED]
        assert diff.changes[0].severity == 'error'

    def test_nullability_no_op_cases(self) -> None:
        both_not_null = _no_type_diff(
            _col('x', CanonicalType.INT64, nullable=False),
            _col('x', CanonicalType.INT64, nullable=False),
        )
        assert both_not_null.changes == ()
        both_nullable = _no_type_diff(
            _col('x', CanonicalType.INT64, nullable=True),
            _col('x', CanonicalType.INT64, nullable=True),
        )
        assert both_nullable.changes == ()
        unknown_target = _no_type_diff(
            _col('x', CanonicalType.INT64, nullable=True),
            _col('x', CanonicalType.INT64, nullable=None),
        )
        assert unknown_target.changes == ()
        unknown_source_to_nullable = _no_type_diff(
            _col('x', CanonicalType.INT64, nullable=None),
            _col('x', CanonicalType.INT64, nullable=True),
        )
        assert unknown_source_to_nullable.changes == ()


class TestEvaluateTypeOverridesAndReport:
    def test_type_overrides_apply_to_source_before_comparison(self) -> None:
        source = _spec(_col('id', CanonicalType.INT32, raw='varchar'))
        target = _spec(_col('id', CanonicalType.INT64, raw='bigint'))
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(type_overrides={'id': 'BIGINT'}),
        )
        assert diff.matched_columns == ('id',)
        assert diff.changes == ()

    def test_type_override_clears_untyped_text(self) -> None:
        source = _spec(
            _col(
                'id',
                CanonicalType.STRING,
                raw='string',
                untyped_text=True,
            )
        )
        target = _spec(_col('id', CanonicalType.INT64, raw='bigint'))
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(type_overrides={'id': 'BIGINT'}),
        )
        assert diff.changes == ()

    def test_type_overrides_bigquery_dialect_parsing(self) -> None:
        source = _spec(
            _col('amount', CanonicalType.STRING, raw='STRING'),
            dialect='bigquery',
        )
        target = _spec(
            _col(
                'amount',
                CanonicalType.DECIMAL,
                precision=10,
                scale=2,
                raw='NUMERIC',
            ),
            dialect='bigquery',
        )
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.compatible(type_overrides={'amount': 'NUMERIC(10,2)'}),
        )
        assert diff.changes == ()

    def test_ignored_and_extra_fields_are_tracked(self) -> None:
        source = _spec(
            _col('id', CanonicalType.INT64),
            _col('new_a', CanonicalType.INT64),
            _col('new_b', CanonicalType.STRING),
        )
        target = _spec(
            _col('id', CanonicalType.INT64),
            _col('d', CanonicalType.STRING, has_default=True),
        )
        diff = evaluate_schema_contract(
            source,
            target,
            SchemaContract.evolve(),
        )
        assert diff.ignored_source_columns == ()
        assert [c.name for c in diff.columns_to_add] == ['new_a', 'new_b']
        assert diff.omitted_defaulted_columns == ('d',)
        assert diff.matched_columns == ('id',)

    def test_diff_to_dict_and_format_report(self) -> None:
        diff = _no_type_diff(
            _col('x', CanonicalType.INT32),
            _col('x', CanonicalType.INT64),
        )
        assert diff.has_differences
        assert diff.errors == ()
        assert len(diff.warnings) == 1
        assert 'x' in diff.warnings[0]
        report = diff.format_report()
        assert 'compatible' in report
        assert '1 change(s)' in report
        assert 'type_safe_cast' in report
        assert 'info' in report
        data = diff.to_dict()
        assert data['matched_columns'] == ['x']
        assert data['columns_to_add'] == []
        assert data['ignored_source_columns'] == []
        assert data['omitted_defaulted_columns'] == []
        assert data['reordered'] is False
        assert data['changes'][0]['kind'] == 'type_safe_cast'
        assert data['changes'][0]['severity'] == 'info'
        assert set(data['cast_columns']) == {'x'}
        assert json.loads(json.dumps(data)) == data

    def test_empty_diff_report_and_properties(self) -> None:
        source = _spec(_col('x', CanonicalType.INT64))
        target = _spec(_col('x', CanonicalType.INT64))
        diff = evaluate_schema_contract(source, target, SchemaContract.compatible())
        assert diff.has_differences is False
        assert diff.errors == ()
        assert diff.warnings == ()
        assert 'no differences' in diff.format_report()

    def test_schema_diff_manual_properties(self) -> None:
        error = SchemaChange(
            column='x',
            kind=ChangeKind.TYPE_INCOMPATIBLE,
            severity='error',
            message='bad type',
        )
        warning = SchemaChange(
            column='y',
            kind=ChangeKind.NEW_COLUMN,
            severity='warning',
            message='ignored',
        )
        info = SchemaChange(
            column='',
            kind=ChangeKind.COLUMN_REORDERED,
            severity='info',
            message='reordered',
        )
        diff = SchemaDiff(
            changes=(error, warning, info),
            matched_columns=('x',),
            columns_to_add=(),
            ignored_source_columns=('y',),
            omitted_defaulted_columns=(),
            cast_columns={},
        )
        assert not diff.is_compatible
        assert diff.errors == ('x: bad type',)
        assert diff.warnings == ('y: ignored', 'reordered')
        assert diff.has_differences
        report = diff.format_report()
        assert 'incompatible' in report
        assert 'x: bad type' in report
        assert 'y: ignored' in report

    def test_schema_contract_error_exposes_diff_and_lists_errors(self) -> None:
        error_first = SchemaChange(
            column='a',
            kind=ChangeKind.TYPE_INCOMPATIBLE,
            severity='error',
            message='first error',
        )
        error_second = SchemaChange(
            column='b',
            kind=ChangeKind.MISSING_REQUIRED_COLUMN,
            severity='error',
            message='second error',
        )
        info = SchemaChange(
            column='c',
            kind=ChangeKind.NEW_COLUMN,
            severity='info',
            message='not an error',
        )
        diff = SchemaDiff(
            changes=(error_first, error_second, info),
            matched_columns=('a',),
            columns_to_add=(),
            ignored_source_columns=('c',),
            omitted_defaulted_columns=(),
            cast_columns={},
        )
        exc = SchemaContractError(diff, 'prod.orders')
        assert isinstance(exc, ValueError)
        assert exc.diff is diff
        assert exc.target == 'prod.orders'
        message = str(exc)
        assert 'prod.orders' in message
        assert 'first error' in message
        assert 'second error' in message
        assert 'not an error' not in message
        assert '\n' in message


class TestSchemaModelSerialization:
    def test_column_spec_and_schema_spec_to_dict(self) -> None:
        col = ColumnSpec(
            name='tags',
            raw_type='array',
            canonical_type=CanonicalType.ARRAY,
            nullable=False,
            precision=None,
            scale=None,
            max_length=None,
            element_type=CanonicalType.STRING,
            ordinal=2,
            untyped_text=True,
        )
        data = col.to_dict()
        assert data['name'] == 'tags'
        assert data['canonical_type'] == 'array'
        assert data['element_type'] == 'string'
        assert data['nullable'] is False
        assert data['ordinal'] == 2
        assert data['untyped_text'] is True
        spec = SchemaSpec(columns=(col,), dialect='postgres')
        assert spec.names == ('tags',)
        assert spec.by_name == {'tags': col}
        spec_data = spec.to_dict()
        assert spec_data['dialect'] == 'postgres'
        assert spec_data['columns'] == [data]
        assert json.loads(json.dumps(spec_data)) == spec_data

    def test_schema_change_to_dict(self) -> None:
        change = SchemaChange(
            column='x',
            kind=ChangeKind.TYPE_SAFE_CAST,
            severity='info',
            message='cast',
            source_type='int4',
            target_type='int8',
            action='cast',
        )
        assert change.to_dict() == {
            'column': 'x',
            'kind': 'type_safe_cast',
            'severity': 'info',
            'message': 'cast',
            'source_type': 'int4',
            'target_type': 'int8',
            'action': 'cast',
        }

    def test_python_unknown_object_type_is_unknown(self) -> None:
        class _Opaque:
            pass

        df = pd.DataFrame({'x': pd.Series([_Opaque()], dtype='object')})
        assert schema_from_dataframe(df).by_name['x'].canonical_type is (
            CanonicalType.UNKNOWN
        )


class _UpdatingBQClient(FakeBQClient):
    """FakeBQClient variant supporting schema update_table calls."""

    def __init__(self) -> None:
        super().__init__()
        self.updates: list[tuple[str, list[str], list[dict[str, Any]]]] = []

    def update_table(self, table: bq.Table, fields: list[str]) -> bq.Table:
        key = f'{table.project}.{table.dataset_id}.{table.table_id}'
        self.tables[key] = table
        self.updates.append((
            key,
            list(fields),
            [field.to_api_repr() for field in table.schema],
        ))
        return table


def _bq_backend(
    monkeypatch: pytest.MonkeyPatch,
    client: FakeBQClient | None = None,
) -> tuple[BigQueryBackend, FakeBQClient]:
    chosen = client or FakeBQClient()
    hook = FakeBigQueryHook(client=chosen)
    backend = BigQueryBackend('bigquery_conn')
    monkeypatch.setattr(backend, '_get_hook', lambda: hook)
    return backend, chosen


def _bq_target(
    name: str = 'orders',
    *,
    contract: SchemaContract | None = None,
    schema_fields: list[dict[str, Any]] | None = None,
) -> Table:
    return Table(
        conn_id='bigquery_conn',
        table_name=f'ds.{name}',
        project='test-project',
        db_type='bigquery',
        schema_contract=contract,
        schema_fields=schema_fields,
    )


def _seed_bq_table(
    client: FakeBQClient,
    table_id: str,
    fields: list[bq.SchemaField],
) -> bq.Table:
    table = bq.Table(table_id, schema=list(fields))
    client.tables[table_id] = table
    return table


def _install_query_schema(
    client: FakeBQClient,
    source_fields: list[bq.SchemaField],
    *,
    affected: int = 3,
) -> None:
    def _handler(sql: str, cfg: Any, loc: str | None) -> FakeBQJob:
        _ = (sql, loc)
        if getattr(cfg, 'dry_run', False):
            return FakeBQJob(schema=list(source_fields))
        return FakeBQJob(num_dml_affected_rows=affected)

    client.query_handler = _handler


def _actual_queries(client: FakeBQClient) -> list[tuple[str, Any]]:
    return [
        (sql, cfg)
        for sql, cfg, _ in client.queries
        if not getattr(cfg, 'dry_run', False)
    ]


def _assert_untouched(client: FakeBQClient, *, dry_runs: int = 0) -> None:
    assert len(client.queries) == dry_runs
    assert all(getattr(cfg, 'dry_run', False) for _, cfg, _ in client.queries)
    assert client.loads == []
    assert client.created_tables == []
    assert client.deleted_tables == []


class TestBigQuerySchemaContracts:
    def test_get_table_schema_spec_live_fallback_and_empty(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target = _bq_target()
        fields = [
            bq.SchemaField('id', 'INT64', mode='REQUIRED'),
            bq.SchemaField('name', 'STRING'),
        ]
        _seed_bq_table(client, 'test-project.ds.orders', fields)

        live = backend.get_table_schema_spec(target)
        assert live.dialect == 'bigquery'
        assert live.names == ('id', 'name')
        assert live.by_name['id'].nullable is False
        assert live.by_name['name'].nullable is True

        fallback_target = _bq_target(
            'declared',
            schema_fields=[
                {'name': 'id', 'type': 'INT64', 'mode': 'REQUIRED'},
            ],
        )
        missing = backend.get_table_schema_spec(fallback_target)
        assert missing.names == ('id',)
        assert missing.by_name['id'].nullable is False

        empty = backend.get_table_schema_spec(_bq_target('missing'))
        assert empty.columns == ()
        assert empty.dialect == 'bigquery'

    def test_target_fingerprint_only_includes_contract_when_set(self) -> None:
        plain = _bq_target()
        plain_fp = _target_fingerprint(plain, 'proj.ds.orders')
        assert 'schema_contract' not in plain_fp
        assert set(plain_fp) == {
            'tid',
            'location',
            'project',
            'partition_by',
            'partition_type',
            'cluster_by',
            'schema_fields',
        }

        contract = SchemaContract.strict()
        contracted = _bq_target(contract=contract)
        contracted_fp = _target_fingerprint(contracted, 'proj.ds.orders')
        assert contracted_fp['schema_contract'] == contract.to_dict()
        without_contract = dict(contracted_fp)
        without_contract.pop('schema_contract')
        assert without_contract == plain_fp

    @pytest.mark.parametrize(
        ('mode', 'expected'),
        [
            (modes.Append(), 'SELECT `value`, `name`, `id` FROM ('),
            (modes.Replace(truncate=True), 'SELECT `value`, `name`, `id` FROM ('),
            (
                modes.DeleteInsert(where='id > 0'),
                'INSERT INTO `test-project.ds.orders` (`value`, `name`, `id`) '
                'SELECT `value`, `name`, `id` FROM (',
            ),
            (
                modes.Merge(conflict_columns=('id',)),
                'USING (SELECT `value`, `name`, `id` FROM (',
            ),
        ],
    )
    def test_sql_reordered_columns_emit_projection(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mode: Any,
        expected: str,
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
            bq.SchemaField('value', 'INT64'),
        ]
        source_fields = [
            bq.SchemaField('value', 'INT64'),
            bq.SchemaField('name', 'STRING'),
            bq.SchemaField('id', 'INT64'),
        ]
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        _install_query_schema(client, source_fields)
        contract = SchemaContract.compatible()
        target = _bq_target(contract=contract)

        summary = backend.execute_sql_to_table(
            'SELECT value, name, id FROM src', target, mode
        )

        actual = _actual_queries(client)
        assert len(actual) == 1
        assert expected in actual[0][0]
        assert 'AS _src' in actual[0][0]
        assert summary.validation_errors == ()

    @pytest.mark.parametrize(
        'mode',
        [
            modes.Append(),
            modes.Replace(truncate=True),
            modes.DeleteInsert(where='id > 0'),
            modes.Merge(conflict_columns=('id',)),
        ],
    )
    def test_dataframe_reordered_extra_columns_sliced_by_name(
        self, monkeypatch: pytest.MonkeyPatch, mode: Any
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
        ]
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        contract = SchemaContract.compatible()
        target = _bq_target(contract=contract)
        df = pd.DataFrame({
            'extra': ['x', 'y'],
            'name': ['alice', 'bob'],
            'id': [1, 2],
        })

        backend.write_dataframe(df, target, mode)

        assert len(client.loads) == 1
        loaded_df = client.loads[0][0]
        assert list(loaded_df.columns) == ['name', 'id']
        if isinstance(mode, modes.DeleteInsert):
            actual = _actual_queries(client)
            assert len(actual) == 1
            assert (
                'INSERT INTO `test-project.ds.orders` (`name`, `id`) '
                'SELECT `name`, `id` FROM `test-project.ds.orders_tmp_'
            ) in actual[0][0]
        elif isinstance(mode, modes.Merge):
            actual = _actual_queries(client)
            assert len(actual) == 1
            assert 'MERGE `test-project.ds.orders` AS target' in actual[0][0]
            assert (
                'USING (SELECT `name`, `id` FROM `test-project.ds.orders_tmp_'
                in actual[0][0]
            )
            assert 'AS source' in actual[0][0]
        else:
            assert _actual_queries(client) == []

    @pytest.mark.parametrize(
        ('source_field', 'target_field', 'expect_warning'),
        [
            (
                bq.SchemaField('amount', 'NUMERIC', precision=10, scale=2),
                bq.SchemaField('amount', 'NUMERIC', precision=20, scale=4),
                'Decimal bounds changed',
            ),
            (
                bq.SchemaField('amount', 'NUMERIC', precision=10, scale=2),
                bq.SchemaField('amount', 'BIGNUMERIC', precision=40, scale=10),
                'Lossless cast from decimal to bigdecimal',
            ),
        ],
    )
    def test_numeric_precision_widening_succeeds(
        self,
        monkeypatch: pytest.MonkeyPatch,
        source_field: bq.SchemaField,
        target_field: bq.SchemaField,
        expect_warning: str,
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        _seed_bq_table(client, 'test-project.ds.orders', [target_field])
        _install_query_schema(client, [source_field], affected=1)
        target = _bq_target(contract=SchemaContract.compatible())

        summary = backend.execute_sql_to_table(
            'SELECT 1 AS amount', target, modes.Append()
        )

        assert len(_actual_queries(client)) == 1
        assert any(expect_warning in w for w in summary.validation_warnings)

    @pytest.mark.parametrize(
        ('source_field', 'target_field'),
        [
            (
                bq.SchemaField('amount', 'NUMERIC', precision=20, scale=4),
                bq.SchemaField('amount', 'NUMERIC', precision=10, scale=2),
            ),
            (
                bq.SchemaField('amount', 'INT64'),
                bq.SchemaField('amount', 'NUMERIC', precision=5, scale=0),
            ),
        ],
    )
    def test_numeric_narrowing_and_integer_overflow_rejected_untouched(
        self,
        monkeypatch: pytest.MonkeyPatch,
        source_field: bq.SchemaField,
        target_field: bq.SchemaField,
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        table = _seed_bq_table(client, 'test-project.ds.orders', [target_field])
        before = [field.to_api_repr() for field in table.schema]
        _install_query_schema(client, [source_field], affected=1)
        target = _bq_target(contract=SchemaContract.compatible())

        with pytest.raises(SchemaContractError):
            backend.execute_sql_to_table('SELECT 1 AS amount', target, modes.Append())

        _assert_untouched(client, dry_runs=1)
        assert [field.to_api_repr() for field in table.schema] == before

    def test_timestamp_vs_datetime_mismatch_and_safe_cast(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target_field = bq.SchemaField('ts', 'DATETIME')
        source_field = bq.SchemaField('ts', 'TIMESTAMP')
        _seed_bq_table(client, 'test-project.ds.orders', [target_field])
        _install_query_schema(client, [source_field], affected=1)
        target = _bq_target(contract=SchemaContract.compatible())

        with pytest.raises(SchemaContractError):
            backend.execute_sql_to_table('SELECT ts FROM src', target, modes.Append())
        _assert_untouched(client, dry_runs=1)

        authorized = SchemaContract.compatible(safe_casts=(('TIMESTAMP', 'DATETIME'),))
        summary = backend.execute_sql_to_table(
            'SELECT ts FROM src',
            _bq_target(contract=authorized),
            modes.Append(),
        )
        actual = _actual_queries(client)
        assert len(actual) == 1
        assert 'CAST(`ts` AS DATETIME) AS `ts`' in actual[0][0]
        assert summary.validation_errors == ()

    def test_required_target_rejects_nullable_source(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target_fields = [bq.SchemaField('id', 'INT64', mode='REQUIRED')]
        table = _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        before = [field.to_api_repr() for field in table.schema]
        contract = SchemaContract.compatible()
        target = _bq_target(contract=contract)

        # DataFrame containing None is nullable -> REQUIRED target rejected.
        df = pd.DataFrame({'id': pd.Series([1, None], dtype='float64')})
        with pytest.raises(SchemaContractError):
            backend.write_dataframe(df, target, modes.Append())
        assert client.queries == []
        assert client.loads == []
        assert client.created_tables == []
        assert client.deleted_tables == []

        # SQL query nullability is unknown from_query -> warning under
        # allow_widening.
        source_fields = [bq.SchemaField('id', 'INT64', mode='NULLABLE')]
        _install_query_schema(client, source_fields, affected=1)
        summary = backend.execute_sql_to_table(
            'SELECT id FROM src', target, modes.Append()
        )
        assert 'Source column nullability is unknown' in ' '.join(
            summary.validation_warnings
        )
        assert len(_actual_queries(client)) == 1

        # Strict promotes the unknown nullability to error before any write.
        strict_backend, strict_client = _bq_backend(monkeypatch)
        _seed_bq_table(strict_client, 'test-project.ds.orders', target_fields)
        _install_query_schema(strict_client, source_fields, affected=1)
        with pytest.raises(SchemaContractError):
            strict_backend.execute_sql_to_table(
                'SELECT id FROM src',
                _bq_target(contract=SchemaContract.strict()),
                modes.Append(),
            )
        _assert_untouched(strict_client, dry_runs=1)
        assert [field.to_api_repr() for field in table.schema] == before
        assert summary.validation_errors == ()

    def test_omitted_defaulted_and_missing_required_columns(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField(
                'created_at',
                'TIMESTAMP',
                default_value_expression='CURRENT_TIMESTAMP()',
            ),
        ]
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        _install_query_schema(client, [bq.SchemaField('id', 'INT64')], affected=1)
        contract = SchemaContract.compatible()
        target = _bq_target(contract=contract)

        summary = backend.execute_sql_to_table(
            'SELECT id FROM src', target, modes.Append()
        )
        actual = _actual_queries(client)
        assert len(actual) == 1
        assert actual[0][0] == 'SELECT `id` FROM (SELECT id FROM src) AS _src'
        assert 'default will be used' in ' '.join(summary.validation_warnings)

        df = pd.DataFrame({'id': [1, 2]})
        backend.write_dataframe(df, target, modes.Append())
        assert list(client.loads[-1][0].columns) == ['id']

        req_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('req', 'STRING', mode='REQUIRED'),
        ]
        req_client = FakeBQClient()
        req_backend, _ = _bq_backend(monkeypatch, req_client)
        _seed_bq_table(req_client, 'test-project.ds.orders', req_fields)
        _install_query_schema(req_client, [bq.SchemaField('id', 'INT64')], affected=1)
        with pytest.raises(SchemaContractError):
            req_backend.execute_sql_to_table(
                'SELECT id FROM src',
                _bq_target(contract=contract),
                modes.Append(),
            )
        _assert_untouched(req_client, dry_runs=1)
        req_client.queries.clear()

        with pytest.raises(SchemaContractError):
            req_backend.write_dataframe(
                pd.DataFrame({'id': [1]}),
                _bq_target(contract=contract),
                modes.Append(),
            )
        assert req_client.loads == []
        assert req_client.queries == []

    def test_new_column_policies_fail_and_ignore(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
        ]
        source_fields = [
            *target_fields,
            bq.SchemaField('extra', 'STRING'),
        ]

        fail_backend, fail_client = _bq_backend(monkeypatch)
        _seed_bq_table(fail_client, 'test-project.ds.orders', target_fields)
        _install_query_schema(fail_client, source_fields, affected=1)
        fail_contract = SchemaContract(new_columns='fail')
        with pytest.raises(SchemaContractError):
            fail_backend.execute_sql_to_table(
                'SELECT id, name, extra FROM src',
                _bq_target(contract=fail_contract),
                modes.Append(),
            )
        _assert_untouched(fail_client, dry_runs=1)

        ignore_backend, ignore_client = _bq_backend(monkeypatch)
        _seed_bq_table(ignore_client, 'test-project.ds.orders', target_fields)
        _install_query_schema(ignore_client, source_fields, affected=1)
        ignore_contract = SchemaContract.compatible()
        summary = ignore_backend.execute_sql_to_table(
            'SELECT id, name, extra FROM src',
            _bq_target(contract=ignore_contract),
            modes.Append(),
        )
        actual = _actual_queries(ignore_client)
        assert len(actual) == 1
        assert actual[0][0] == (
            'SELECT `id`, `name` FROM (SELECT id, name, extra FROM src) AS _src'
        )
        assert 'will be ignored' in ' '.join(summary.validation_warnings)

    def test_evolve_new_columns_append_sql_and_dataframe(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
        ]
        source_fields = [
            *target_fields,
            bq.SchemaField('extra', 'STRING'),
        ]
        evolve_contract = SchemaContract.evolve()

        evolve_backend, evolve_client = _bq_backend(monkeypatch)
        _seed_bq_table(evolve_client, 'test-project.ds.orders', target_fields)
        _install_query_schema(evolve_client, source_fields, affected=1)
        evolve_backend.execute_sql_to_table(
            'SELECT id, name, extra FROM src',
            _bq_target(contract=evolve_contract),
            modes.Append(),
        )
        actual = _actual_queries(evolve_client)
        assert len(actual) == 1
        assert actual[0][1].schema_update_options == [
            bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION
        ]

        df_fields = [
            {'name': 'id', 'type': 'INT64', 'mode': 'NULLABLE'},
            {'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'},
        ]
        df_backend, df_client = _bq_backend(monkeypatch)
        _seed_bq_table(df_client, 'test-project.ds.orders', target_fields)
        df_target = _bq_target(contract=evolve_contract, schema_fields=df_fields)
        df = pd.DataFrame({
            'id': [1, 2],
            'name': ['a', 'b'],
            'extra': ['x', 'y'],
        })
        df_backend.write_dataframe(df, df_target, modes.Append())
        cfg = df_client.loads[-1][2]
        assert cfg.schema_update_options == [bq.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
        schema_names = [field.name for field in cfg.schema]
        assert schema_names == ['id', 'name', 'extra']
        assert cfg.schema[2].mode == 'NULLABLE'

    def test_evolve_new_columns_merge_and_delete_insert_update_table(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
        ]
        source_fields = [
            *target_fields,
            bq.SchemaField('extra', 'STRING'),
        ]
        evolve_contract = SchemaContract.evolve()

        merge_updating = _UpdatingBQClient()
        merge_backend, merge_client = _bq_backend(monkeypatch, merge_updating)
        _seed_bq_table(merge_client, 'test-project.ds.orders', target_fields)
        _install_query_schema(merge_client, source_fields, affected=1)
        merge_backend.execute_sql_to_table(
            'SELECT id, name, extra FROM src',
            _bq_target(contract=evolve_contract),
            modes.Merge(conflict_columns=('id',)),
        )
        assert len(merge_updating.updates) == 1
        assert merge_updating.updates[0][0] == 'test-project.ds.orders'
        extra_field = merge_updating.updates[0][2][-1]
        assert extra_field['name'] == 'extra'
        assert extra_field['mode'] == 'NULLABLE'
        assert '`extra`' in _actual_queries(merge_client)[0][0]

        df_fields = [
            {'name': 'id', 'type': 'INT64', 'mode': 'NULLABLE'},
            {'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'},
        ]
        df = pd.DataFrame({
            'id': [1, 2],
            'name': ['a', 'b'],
            'extra': ['x', 'y'],
        })
        del_updating = _UpdatingBQClient()
        del_backend, del_client = _bq_backend(monkeypatch, del_updating)
        _seed_bq_table(del_client, 'test-project.ds.orders', target_fields)
        del_target = _bq_target(contract=evolve_contract, schema_fields=df_fields)
        del_backend.write_dataframe(df, del_target, modes.DeleteInsert(where='id > 0'))
        assert len(del_updating.updates) == 1
        assert del_updating.updates[0][2][-1]['name'] == 'extra'
        assert del_updating.updates[0][2][-1]['mode'] == 'NULLABLE'
        last_sql = del_client.queries[-1][0]
        assert (
            'INSERT INTO `test-project.ds.orders` (`id`, `name`, `extra`)' in last_sql
        )

    def test_dry_run_reports_validation_errors_and_warnings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
        ]
        source_fields = [
            *target_fields,
            bq.SchemaField('extra', 'STRING'),
        ]

        # SQL warning under ignore policy.
        backend, client = _bq_backend(monkeypatch)
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        _install_query_schema(client, source_fields, affected=1)
        warn_summary = backend.execute_sql_to_table(
            'SELECT id, name, extra FROM src',
            _bq_target(contract=SchemaContract.compatible()),
            modes.Append(),
            dry_run=True,
        )
        assert warn_summary.dry_run is True
        assert warn_summary.validation_errors == ()
        assert any('will be ignored' in w for w in warn_summary.validation_warnings)
        _assert_untouched(client, dry_runs=1)

        # SQL error under fail policy is reported, not raised.
        err_backend, err_client = _bq_backend(monkeypatch)
        _seed_bq_table(err_client, 'test-project.ds.orders', target_fields)
        _install_query_schema(err_client, source_fields, affected=1)
        err_summary = err_backend.execute_sql_to_table(
            'SELECT id, name, extra FROM src',
            _bq_target(contract=SchemaContract(new_columns='fail')),
            modes.Append(),
            dry_run=True,
        )
        assert err_summary.dry_run is True
        assert err_summary.validation_errors
        _assert_untouched(err_client, dry_runs=1)

        # DataFrame dry-run performs no queries, loads, or mutations.
        df_backend, df_client = _bq_backend(monkeypatch)
        _seed_bq_table(df_client, 'test-project.ds.orders', target_fields)
        df = pd.DataFrame({
            'id': [1, 2],
            'name': ['a', 'b'],
            'extra': ['x', 'y'],
        })
        df_warn = df_backend.write_dataframe(
            df,
            _bq_target(contract=SchemaContract.compatible()),
            modes.Append(),
            dry_run=True,
        )
        assert df_warn.dry_run is True
        assert df_warn.validation_errors == ()
        assert any('will be ignored' in w for w in df_warn.validation_warnings)
        assert df_client.queries == []
        assert df_client.loads == []
        assert df_client.created_tables == []
        assert df_client.deleted_tables == []

        _seed_bq_table(
            df_client,
            'test-project.ds.required',
            [bq.SchemaField('id', 'INT64', mode='REQUIRED')],
        )
        df_err = df_backend.write_dataframe(
            pd.DataFrame({'id': pd.Series([1, None], dtype='float64')}),
            _bq_target('required', contract=SchemaContract.compatible()),
            modes.Append(),
            dry_run=True,
        )
        assert df_err.validation_errors
        assert df_client.queries == []
        assert df_client.loads == []

    def test_durable_submitters_reject_incompatible_before_side_effects(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('name', 'STRING'),
        ]
        source_fields = [
            *target_fields,
            bq.SchemaField('extra', 'STRING'),
        ]

        # Durable SQL submit via target.schema_contract.
        backend, client = _bq_backend(monkeypatch)
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        _install_query_schema(client, source_fields, affected=1)
        target = _bq_target(contract=SchemaContract(new_columns='fail'))
        with pytest.raises(SchemaContractError):
            backend.submit_sql_to_table(
                'SELECT id, name, extra FROM src', target, modes.Append()
            )
        _assert_untouched(client, dry_runs=1)

        # Durable DataFrame submit via explicit options contract.
        df_backend, df_client = _bq_backend(monkeypatch)
        _seed_bq_table(df_client, 'test-project.ds.orders', target_fields)
        df = pd.DataFrame({
            'id': [1, 2],
            'name': ['a', 'b'],
            'extra': ['x', 'y'],
        })
        with pytest.raises(SchemaContractError):
            df_backend.submit_load_dataframe(
                df,
                _bq_target('orders'),
                modes.Append(),
                options=BigQuerySubmitOptions(schema_contract=SchemaContract.strict()),
            )
        assert df_client.queries == []
        assert df_client.loads == []
        assert df_client.created_tables == []
        assert df_client.deleted_tables == []

    def test_staged_dataframe_dml_contract_named_projection_with_cast(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        target_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('amount', 'NUMERIC', precision=38, scale=9),
        ]
        stage_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('amount', 'INT64'),
        ]
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        _seed_bq_table(client, 'test-project.ds.orders_tmp_abc', stage_fields)
        contract = SchemaContract.compatible()
        target = _bq_target(contract=contract)

        backend.submit_staged_dataframe_dml(
            stage_table_id='test-project.ds.orders_tmp_abc',
            stage_columns=('id', 'amount'),
            target=target,
            mode=modes.DeleteInsert(where='id > 0'),
            rows_input=2,
            options=BigQuerySubmitOptions(schema_contract=contract),
        )

        actual = _actual_queries(client)
        assert len(actual) == 1
        sql = actual[0][0]
        assert (
            'INSERT INTO `test-project.ds.orders` (`id`, `amount`) '
            'SELECT `id`, CAST(`amount` AS NUMERIC) AS `amount` '
            'FROM `test-project.ds.orders_tmp_abc`'
        ) in sql

    def test_evolve_replace_truncate_omits_schema_update_options(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # SQL path: WRITE_TRUNCATE must NOT set schema_update_options.
        backend, client = _bq_backend(monkeypatch)
        target_fields = [bq.SchemaField('id', 'INT64')]
        source_fields = [
            bq.SchemaField('id', 'INT64'),
            bq.SchemaField('extra', 'STRING'),
        ]
        _seed_bq_table(client, 'test-project.ds.orders', target_fields)
        _install_query_schema(client, source_fields, affected=1)
        backend.execute_sql_to_table(
            'SELECT id, extra FROM src',
            _bq_target(contract=SchemaContract.evolve()),
            modes.Replace(truncate=True),
        )
        _, write_cfg = _actual_queries(client)[-1]
        assert write_cfg.write_disposition == 'WRITE_TRUNCATE'
        assert not getattr(write_cfg, 'schema_update_options', None)

        # DataFrame path: WRITE_TRUNCATE omits schema_update_options yet keeps new
        # evolved column in LoadJobConfig.schema when target.schema_fields is set.
        df_backend, df_client = _bq_backend(monkeypatch)
        _seed_bq_table(df_client, 'test-project.ds.orders', target_fields)
        df_target = _bq_target(contract=SchemaContract.evolve()).model_copy(
            update={'schema_fields': [{'name': 'id', 'type': 'INT64'}]}
        )
        df_backend.write_dataframe(
            pd.DataFrame({'id': [1, 2], 'extra': ['a', 'b']}),
            df_target,
            modes.Replace(truncate=True),
        )
        assert len(df_client.loads) == 1
        _, _, load_cfg, _ = df_client.loads[0]
        assert load_cfg.write_disposition == 'WRITE_TRUNCATE'
        assert not getattr(load_cfg, 'schema_update_options', None)
        assert [f.name for f in load_cfg.schema] == ['id', 'extra']
        assert load_cfg.schema[1].mode == 'NULLABLE'

    def test_bq_cast_type_array_and_explicit_contract_fingerprint(self) -> None:
        from airsql.backends.bigquery import (  # noqa: PLC0415
            _bq_cast_type,
            _target_fingerprint,
        )

        assert (
            _bq_cast_type(
                _col('tags', CanonicalType.ARRAY, element_type=CanonicalType.INT64)
            )
            == 'ARRAY<INT64>'
        )
        assert (
            _bq_cast_type(
                _col('labels', CanonicalType.ARRAY, element_type=CanonicalType.STRING)
            )
            == 'ARRAY<STRING>'
        )
        target = _bq_target('orders')
        fp_none = _target_fingerprint(target, 'test-project.ds.orders')
        assert 'schema_contract' not in fp_none
        fp_strict = _target_fingerprint(
            target, 'test-project.ds.orders', contract=SchemaContract.strict()
        )
        assert fp_strict['schema_contract'] == SchemaContract.strict().to_dict()
        assert fp_strict != fp_none

    def test_dry_run_dataframe_applies_automatic_timestamp_column(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        backend, client = _bq_backend(monkeypatch)
        _seed_bq_table(
            client,
            'test-project.ds.orders',
            [
                bq.SchemaField('id', 'INT64', mode='REQUIRED'),
                bq.SchemaField('updated_at', 'DATETIME', mode='REQUIRED'),
            ],
        )
        summary = backend.write_dataframe(
            pd.DataFrame({'id': [1, 2]}),
            _bq_target(contract=SchemaContract.compatible()),
            modes.Append(),
            dry_run=True,
            timestamp_column='updated_at',
        )
        assert summary.dry_run is True
        assert summary.validation_errors == ()
        assert client.queries == []
        assert client.loads == []
