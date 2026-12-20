---
icon: lucide/database
description: "API reference for the operator classes, for wiring tasks with >> instead of decorators."
---

# Operators API Reference

AirSQL operators share the same immutable logical definition: `op.definition` returns a `SQLTransformationDefinition` and `op.inspect_static()` returns a `StaticSQLInspection` without reading files or resolving connections. Direct operators accept inline SQL, `sql=File(...)`, or `sql_file=...`; SQL files are read lazily at task runtime.

## BaseSQLOperator

::: airsql.operators.BaseSQLOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLToTableOperator

::: airsql.operators.SQLToTableOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLQueryOperator

::: airsql.operators.SQLQueryOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLAppendOperator

::: airsql.operators.SQLAppendOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLDataFrameOperator

::: airsql.operators.SQLDataFrameOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLReplaceOperator

::: airsql.operators.SQLReplaceOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLTruncateOperator

::: airsql.operators.SQLTruncateOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLMergeOperator

::: airsql.operators.SQLMergeOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## DataFrameLoadOperator

::: airsql.operators.DataFrameLoadOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## DataFrameMergeOperator

::: airsql.operators.DataFrameMergeOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLCheckOperator

::: airsql.operators.SQLCheckOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLRecordsOperator

::: airsql.operators.SQLRecordsOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLScalarOperator

::: airsql.operators.SQLScalarOperator
    options:
      show_root_heading: false
      show_source: false
      members: false

## SQLDeleteInsertOperator

::: airsql.operators.SQLDeleteInsertOperator
    options:
      show_root_heading: false
      show_source: false
      members: false