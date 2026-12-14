"""Multi-transfer Airflow operator for batching heterogeneous transfers."""

from __future__ import annotations

import contextlib
import inspect
import logging
import time
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

from airflow.sdk import Asset, BaseOperator
from airflow.sdk.exceptions import AirflowSkipException, TaskDeferred

from airsql import enums
from airsql._lineage import build_openlineage_facets
from airsql.operators import split_operator_kwargs
from airsql.transfers import _common as cmn
from airsql.transfers.bigquery_postgres import BigQueryToPostgresOperator
from airsql.transfers.gcs_postgres import GCSToPostgresOperator
from airsql.transfers.postgres_bigquery import PostgresToBigQueryOperator
from airsql.transfers.postgres_gcs import PostgresToGCSOperator

if TYPE_CHECKING:
    from collections.abc import Collection, Generator

    from airflow.sdk import Context

_DagContext: type[Any] | None
try:
    from airflow.sdk.definitions._internal.contextmanager import (
        DagContext as _ImportedDagContext,
    )

    _DagContext = _ImportedDagContext
except ImportError:
    _DagContext = None

_logger = logging.getLogger(__name__)
_DAG_SLUG = "{{ dag_id | default('default_dag') }}"
_RUN_SLUG = "{{ run_id | default('no_run') | replace(':', '_') | replace('+', '_') }}"
_MAP_SLUG = 'map_{{ map_index | default(-1) }}'
_TRY_SLUG = 'try_{{ try_number | default(1) }}'
_STAGING_DIRECTIONS = frozenset({'bigquery_to_postgres', 'postgres_to_bigquery'})
_VALID_FAILURE_MODES = frozenset({'fail_fast', 'continue'})

_DIRECTION_REGISTRY: dict[str, type[BaseOperator]] = {
    'bigquery_to_postgres': BigQueryToPostgresOperator,
    'postgres_to_bigquery': PostgresToBigQueryOperator,
    'gcs_to_postgres': GCSToPostgresOperator,
    'postgres_to_gcs': PostgresToGCSOperator,
}


def _accepted_params(op_cls: type[BaseOperator]) -> frozenset[str]:
    return frozenset(
        name
        for name, param in inspect.signature(op_cls.__init__).parameters.items()
        if name != 'self'
        and param.kind
        not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
    )


_ACCEPTED_PARAMS: dict[str, frozenset[str]] = {
    direction: _accepted_params(op_cls)
    for direction, op_cls in _DIRECTION_REGISTRY.items()
}


@contextlib.contextmanager
def _detached_dag_context() -> Generator[None]:
    """Prevent child operator instantiation from auto-registering onto an active DAG."""
    if _DagContext is None:
        yield
        return
    _DagContext.push(cast('Any', None))
    try:
        yield
    finally:
        _DagContext.pop()


def _dedup_assets(assets: Sequence[Asset]) -> list[Asset]:
    seen: set[str] = set()
    unique: list[Asset] = []
    for asset in assets:
        if asset.uri not in seen:
            seen.add(asset.uri)
            unique.append(asset)
    return unique


def _validate_transfers_arg(
    transfers: object,
    on_item_failure: str,
) -> list[Mapping[str, object]]:
    if (
        not isinstance(transfers, Sequence)
        or isinstance(transfers, (str, bytes, bytearray, Mapping))
        or len(transfers) == 0
    ):
        raise ValueError('transfers must be a non-empty sequence of transfer mappings')
    if on_item_failure not in _VALID_FAILURE_MODES:
        raise ValueError(
            f'Invalid on_item_failure {on_item_failure!r}; '
            f'expected one of {sorted(_VALID_FAILURE_MODES)}'
        )
    items: list[Mapping[str, object]] = []
    for idx, raw_item in enumerate(transfers):
        if not isinstance(raw_item, Mapping):
            raise TypeError(f'Transfer item {idx} must be a mapping')
        direction = raw_item.get('direction')
        if not isinstance(direction, str) or direction not in _DIRECTION_REGISTRY:
            raise ValueError(
                f'Unknown transfer direction {direction!r} at item {idx}; '
                f'expected one of {sorted(_DIRECTION_REGISTRY)}'
            )
        items.append(raw_item)
    return items


def _validate_shared_defaults(
    transfer_defaults: Mapping[str, object],
    items: Sequence[Mapping[str, object]],
) -> None:
    if not transfer_defaults:
        return
    used_params: set[str] = set()
    for item in items:
        direction = str(item['direction'])
        used_params.update(_ACCEPTED_PARAMS[direction])
    unknown = sorted(set(transfer_defaults) - used_params)
    if unknown:
        raise ValueError(f'Unknown shared transfer parameter(s): {unknown}')


def _build_item_config(
    idx: int,
    direction: str,
    raw_item: Mapping[str, object],
    transfer_defaults: Mapping[str, object],
) -> dict[str, Any]:
    accepted = _ACCEPTED_PARAMS[direction]
    for key in raw_item:
        if key != 'direction' and key not in accepted:
            raise ValueError(
                f'Unknown parameter {key!r} for direction {direction!r} at item {idx}'
            )
    defaults = {k: v for k, v in transfer_defaults.items() if k in accepted}
    overrides = {k: v for k, v in raw_item.items() if k != 'direction'}
    return {**defaults, **overrides}


def _item_export_format(direction: str, cfg: Mapping[str, Any]) -> str:
    default_fmt = (
        enums.BigQueryExportFormat.PARQUET
        if direction == 'bigquery_to_postgres'
        else enums.PostgresExportFormat.CSV
    )
    return str(cfg.get('export_format', default_fmt)).lower()


def _apply_temp_path(
    idx: int,
    task_id: str,
    direction: str,
    cfg: dict[str, Any],
    seen_temp_paths: set[str],
) -> bool:
    if direction not in _STAGING_DIRECTIONS:
        return False
    explicit = cfg.get('gcs_temp_path')
    if explicit:
        path_str = str(explicit)
        if path_str in seen_temp_paths:
            raise ValueError(f'Duplicate gcs_temp_path {path_str!r} at item {idx}')
        seen_temp_paths.add(path_str)
        return True
    fmt = _item_export_format(direction, cfg)
    safe_task = cmn.sanitize_gcs_segment(task_id, 'default_task')
    cfg['gcs_temp_path'] = (
        f'temp/multi_transfer/{_DAG_SLUG}/{safe_task}/{_RUN_SLUG}/'
        f'{_MAP_SLUG}/{_TRY_SLUG}/item_{idx:03d}/data.{fmt}'
    )
    return False


def _normalize_destination(
    direction: str,
    *,
    pg_table: str = '',
    bq_table: str = '',
    conn_id: str = '',
    bucket: str = '',
    object_name: str = '',
) -> tuple[tuple[str, ...], str] | None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        raw = pg_table.strip()
        if not raw:
            return None
        schema, table = cmn.parse_pg_table(raw)
        return ('postgres', conn_id, f'{schema}.{table}'), raw
    if direction == 'postgres_to_bigquery':
        raw = bq_table.strip()
        if not raw:
            return None
        return ('bigquery', conn_id or 'google_cloud_default', raw), raw
    bkt = bucket.strip()
    obj = object_name.strip().lstrip('/')
    if not bkt or not obj:
        return None
    uri = f'gs://{bkt}/{obj}'
    return ('gcs', uri), uri


def _resolve_destination(
    direction: str,
    cfg: Mapping[str, Any],
) -> tuple[tuple[str, ...], str] | None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        key = (
            'destination_table'
            if direction == 'bigquery_to_postgres'
            else 'target_table_name'
        )
        return _normalize_destination(
            direction,
            pg_table=str(cfg.get(key) or ''),
            conn_id=str(cfg.get('postgres_conn_id') or ''),
        )
    if direction == 'postgres_to_bigquery':
        return _normalize_destination(
            direction,
            bq_table=str(cfg.get('destination_project_dataset_table') or ''),
            conn_id=str(cfg.get('gcp_conn_id') or ''),
        )
    return _normalize_destination(
        direction,
        bucket=str(cfg.get('bucket_name') or cfg.get('bucket') or ''),
        object_name=str(cfg.get('object_name') or cfg.get('filename') or ''),
    )


def _warn_if_non_idempotent(
    idx: int,
    direction: str,
    cfg: Mapping[str, Any],
    destination: str,
) -> None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        default_replace = direction == 'bigquery_to_postgres'
        is_replace = bool(cfg.get('replace', default_replace))
        has_guard = bool(
            is_replace
            or cfg.get('conflict_columns')
            or cfg.get('partition_column')
            or cfg.get('delete_where')
        )
        if not has_guard:
            _logger.warning(
                'Item %d (%s -> %s) uses non-idempotent append semantics; '
                'retries may duplicate rows.',
                idx,
                direction,
                destination,
            )
        return
    if direction == 'postgres_to_bigquery':
        wd = str(
            cfg.get('write_disposition', enums.WriteDisposition.WRITE_TRUNCATE)
        ).upper()
        if wd == enums.WriteDisposition.WRITE_APPEND:
            _logger.warning(
                'Item %d (%s -> %s) uses non-idempotent WRITE_APPEND semantics; '
                'retries may duplicate rows.',
                idx,
                direction,
                destination,
            )


def _instantiate_item_operator(
    idx: int,
    task_id: str,
    direction: str,
    cfg: Mapping[str, Any],
) -> BaseOperator:
    op_cls = _DIRECTION_REGISTRY[direction]
    with _detached_dag_context():
        return op_cls(task_id=f'{task_id}_item_{idx}', **cfg)


def _rendered_destination_info(
    direction: str,
    op: BaseOperator,
) -> tuple[tuple[str, ...], str] | None:
    if direction in {'bigquery_to_postgres', 'gcs_to_postgres'}:
        attr = (
            'destination_table'
            if direction == 'bigquery_to_postgres'
            else 'target_table_name'
        )
        return _normalize_destination(
            direction,
            pg_table=str(getattr(op, attr, '') or ''),
            conn_id=str(getattr(op, 'postgres_conn_id', '') or ''),
        )
    if direction == 'postgres_to_bigquery':
        return _normalize_destination(
            direction,
            bq_table=str(getattr(op, 'destination_table', '') or ''),
            conn_id=str(getattr(op, 'gcp_conn_id', '') or ''),
        )
    return _normalize_destination(
        direction,
        bucket=str(getattr(op, 'bucket_name', '') or ''),
        object_name=str(getattr(op, 'object_name', '') or ''),
    )


def _validate_rendered_item(
    idx: int,
    direction: str,
    op: BaseOperator,
    fallback_dest: str,
    seen_dests: set[tuple[str, ...]],
    seen_temp_paths: set[str],
) -> str:
    dest_info = _rendered_destination_info(direction, op)
    dest_label = dest_info[1] if dest_info is not None else fallback_dest
    if dest_info is not None:
        dest_key = dest_info[0]
        if dest_key in seen_dests:
            raise ValueError(f'Duplicate destination {dest_label!r} at item {idx}')
        seen_dests.add(dest_key)
    if direction in _STAGING_DIRECTIONS:
        temp_path = str(getattr(op, 'gcs_temp_path', '') or '').strip().lstrip('/')
        if temp_path:
            if temp_path in seen_temp_paths:
                raise ValueError(f'Duplicate gcs_temp_path {temp_path!r} at item {idx}')
            seen_temp_paths.add(temp_path)
    return dest_label


def _base_item_result(
    idx: int,
    direction: str,
    task_id: str,
    destination: str,
    status: str,
    duration: float,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    return {
        'index': idx,
        'direction': direction,
        'task_id': task_id,
        'destination': destination,
        'status': status,
        'duration_seconds': duration,
        'dry_run': dry_run,
        'summary': None,
        'result': None,
        'error': None,
    }


def _push_failure_results_xcom(
    context: Context,
    results: list[dict[str, Any]],
) -> None:
    if not isinstance(context, Mapping):
        return
    ti = context.get('ti') or context.get('task_instance')
    xcom_push = getattr(ti, 'xcom_push', None)
    if callable(xcom_push):
        xcom_push(key='multi_transfer_results', value=results)


class MultiTransferOperator(BaseOperator):
    """Execute a sequence of heterogeneous transfers in a single Airflow task."""

    template_fields: Collection[str] = ()
    ui_color = '#2b5b84'

    def __init__(
        self,
        transfers: Sequence[Mapping[str, Any]],
        on_item_failure: Literal['fail_fast', 'continue'] = 'fail_fast',
        dry_run: bool = False,
        emit_asset: bool = True,
        **shared_defaults: object,
    ) -> None:
        items = _validate_transfers_arg(transfers, on_item_failure)
        op_kw, transfer_defaults = split_operator_kwargs(shared_defaults)
        _validate_shared_defaults(transfer_defaults, items)
        super().__init__(**op_kw)

        self.transfers = [dict(item) for item in items]
        self.on_item_failure: Literal['fail_fast', 'continue'] = on_item_failure
        self.is_dry_run = dry_run
        self.emit_asset = emit_asset
        self.shared_defaults = dict(transfer_defaults)
        self.last_results: list[dict[str, Any]] = []
        self._explicit_temp_indices: set[int] = set()

        resolved, inlets, outlets = self._prepare_items(items, transfer_defaults)
        self._resolved_items = resolved
        if emit_asset:
            if not self.inlets:
                self.inlets = _dedup_assets(inlets)
            if not self.outlets:
                self.outlets = _dedup_assets(outlets)

    def _prepare_items(
        self,
        items: Sequence[Mapping[str, object]],
        transfer_defaults: Mapping[str, object],
    ) -> tuple[list[tuple[str, dict[str, Any], str]], list[Asset], list[Asset]]:
        seen_dests: set[tuple[str, ...]] = set()
        seen_temp_paths: set[str] = set()
        resolved: list[tuple[str, dict[str, Any], str]] = []
        inlets: list[Asset] = []
        outlets: list[Asset] = []

        for idx, raw_item in enumerate(items):
            direction = str(raw_item['direction'])
            cfg = _build_item_config(idx, direction, raw_item, transfer_defaults)
            if _apply_temp_path(idx, self.task_id, direction, cfg, seen_temp_paths):
                self._explicit_temp_indices.add(idx)
            dest_info = _resolve_destination(direction, cfg)
            dest_label = dest_info[1] if dest_info is not None else ''
            if dest_info is not None:
                dest_key = dest_info[0]
                if dest_key in seen_dests:
                    raise ValueError(
                        f'Duplicate destination {dest_label!r} at item {idx}'
                    )
                seen_dests.add(dest_key)
            _warn_if_non_idempotent(idx, direction, cfg, dest_label)
            op = _instantiate_item_operator(idx, self.task_id, direction, cfg)
            inlets.extend(op.inlets or ())
            outlets.extend(op.outlets or ())
            resolved.append((direction, cfg, dest_label))

        return resolved, inlets, outlets

    def get_openlineage_facets_on_start(self) -> object:
        """Return OpenLineage facets from operator inlets and outlets."""
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def get_openlineage_facets_on_complete(
        self, task_instance: object = None
    ) -> object:
        """Return OpenLineage facets on task completion."""
        _ = task_instance
        return build_openlineage_facets(self.inlets or [], self.outlets or [])

    def _prepare_runtime_items(
        self,
        context: Context,
    ) -> list[tuple[int, str, BaseOperator, str, bool]]:
        ctx_map: Mapping[str, Any] = context if isinstance(context, Mapping) else {}
        seen_dests: set[tuple[str, ...]] = set()
        seen_temp_paths: set[str] = set()
        prepared: list[tuple[int, str, BaseOperator, str, bool]] = []
        op_dag_id = getattr(self, 'dag_id', None)

        for idx, (direction, cfg, fallback_dest) in enumerate(self._resolved_items):
            run_cfg = dict(cfg)
            effective_dry_run = bool(self.is_dry_run or cfg.get('dry_run', False))
            run_cfg['dry_run'] = effective_dry_run
            isolated_temp = (
                direction in _STAGING_DIRECTIONS
                and idx not in self._explicit_temp_indices
            )
            if isolated_temp:
                fmt = _item_export_format(direction, run_cfg)
                run_cfg['gcs_temp_path'] = cmn.build_attempt_temp_path(
                    'temp/multi_transfer',
                    op_dag_id,
                    self.task_id,
                    ctx_map,
                    fmt,
                    item_index=idx,
                )
            op = _instantiate_item_operator(idx, self.task_id, direction, run_cfg)
            if isolated_temp and isinstance(op, BigQueryToPostgresOperator):
                op._temp_path_isolated = True
            op.render_template_fields(context)
            dest_label = _validate_rendered_item(
                idx,
                direction,
                op,
                fallback_dest,
                seen_dests,
                seen_temp_paths,
            )
            prepared.append((idx, direction, op, dest_label, effective_dry_run))
        return prepared

    def _execute_item(
        self,
        idx: int,
        direction: str,
        op: BaseOperator,
        dest: str,
        effective_dry_run: bool,
        context: Context,
    ) -> dict[str, Any]:
        item_task_id = op.task_id
        t0 = time.monotonic()
        try:
            exec_result = op.execute(context)
        except TaskDeferred:
            raise
        except AirflowSkipException as exc:
            duration = round(time.monotonic() - t0, 4)
            reason = str(exc).strip() or 'Transfer item skipped'
            self.log.info(
                'Item %d (%s) -> %s skipped in %.2fs: %s',
                idx,
                direction,
                dest,
                duration,
                reason,
            )
            res = _base_item_result(
                idx,
                direction,
                item_task_id,
                dest,
                'skipped',
                duration,
                dry_run=effective_dry_run,
            )
            res['summary'] = {'reason': reason}
            res['reason'] = reason
            return res
        except Exception as exc:
            duration = round(time.monotonic() - t0, 4)
            self.log.exception(
                'Item %d (%s) -> %s failed in %.2fs',
                idx,
                direction,
                dest,
                duration,
            )
            if self.on_item_failure == 'fail_fast':
                raise
            res = _base_item_result(
                idx,
                direction,
                item_task_id,
                dest,
                'failed',
                duration,
                dry_run=effective_dry_run,
            )
            res['error'] = str(exc)
            return res

        duration = round(time.monotonic() - t0, 4)
        raw_summary = getattr(op, 'last_summary', None)
        to_dict = getattr(raw_summary, 'to_dict', None)
        summary_dict = to_dict() if callable(to_dict) else None
        self.log.info(
            'Item %d (%s) -> %s succeeded in %.2fs',
            idx,
            direction,
            dest,
            duration,
        )
        res = _base_item_result(
            idx,
            direction,
            item_task_id,
            dest,
            'success',
            duration,
            dry_run=effective_dry_run,
        )
        res['summary'] = summary_dict
        res['result'] = exec_result
        return res

    def execute(self, context: Context) -> list[dict[str, Any]]:
        """Execute all configured transfers and return per-item result summaries."""
        results: list[dict[str, Any]] = []
        try:
            prepared_ops = self._prepare_runtime_items(context)
            for idx, direction, op, dest, effective_dry_run in prepared_ops:
                results.append(
                    self._execute_item(
                        idx,
                        direction,
                        op,
                        dest,
                        effective_dry_run,
                        context,
                    )
                )
        finally:
            self.last_results = results

        failures = [r for r in results if r['status'] == 'failed']
        if failures:
            if self.on_item_failure == 'continue':
                _push_failure_results_xcom(context, results)
            details = '; '.join(
                f'item {r["index"]} ({r["destination"]}): {r["error"]}'
                for r in failures
            )
            raise RuntimeError(
                f'{len(failures)}/{len(results)} transfer(s) failed: {details}'
            )
        return results


__all__ = ['MultiTransferOperator']
