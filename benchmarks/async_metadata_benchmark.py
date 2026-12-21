"""Deterministic bounded async metadata benchmark harness (AirSQL #72).

Runs purely with Python stdlib plus :mod:`airsql.async_metadata` and
:class:`airsql.table.Table` (no ``random``, no network calls, no files written
unless ``--output-json`` is explicitly passed).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

if __package__ in {None, ''}:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from airsql.async_metadata import (
    BoundedAsyncConfig,
    MetadataBatchResult,
    TableSchemaValue,
    lookup_table_schemas_async,
)
from airsql.table import Table

if TYPE_CHECKING:
    from collections.abc import Sequence

CONNECTIONS: tuple[str, ...] = ('pg_warehouse', 'pg_billing', 'bq_analytics')
_DEFAULT_REPEATS = 3
_DEFAULT_TABLES_PER_CONN = 6
_DEFAULT_MAX_PER_CONN = 3
_DEFAULT_MAX_TOTAL = 4
_BASE_LATENCY_MS = 12
_LATENCY_STEP = 7
_LATENCY_MOD = 19
_MS_PER_SECOND = 1000.0
_HEARTBEAT_INTERVAL_SECONDS = 0.005
_SYNC_POOL_MULTIPLIER = 2
_ROUND_DIGITS = 3
_SPEEDUP_DIGITS = 2


@dataclass(frozen=True, slots=True)
class _FixtureItem:
    index: int
    table: Table
    key: str
    latency_ms: int
    expected_schema: dict[str, str]


@dataclass(frozen=True, slots=True)
class _ScenarioSpec:
    name: str
    kind: str
    max_concurrency_per_conn: int
    max_total_concurrency: int | None
    baseline_name: str
    measure_heartbeat: bool = False


class _AsyncConcurrencyTracker:
    """Tracks live concurrency on a single asyncio event loop."""

    def __init__(self) -> None:
        self.active_by_conn: dict[str, int] = {}
        self.peak_by_conn: dict[str, int] = {}
        self.active_total = 0
        self.peak_total = 0

    def enter(self, conn_id: str) -> None:
        current = self.active_by_conn.get(conn_id, 0) + 1
        self.active_by_conn[conn_id] = current
        self.peak_by_conn[conn_id] = max(self.peak_by_conn.get(conn_id, 0), current)
        self.active_total += 1
        self.peak_total = max(self.peak_total, self.active_total)

    def exit(self, conn_id: str) -> None:
        self.active_by_conn[conn_id] = max(0, self.active_by_conn.get(conn_id, 0) - 1)
        self.active_total = max(0, self.active_total - 1)


class _SyncConcurrencyTracker:
    """Thread-safe tracker for live concurrency across worker threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.active_by_conn: dict[str, int] = {}
        self.peak_by_conn: dict[str, int] = {}
        self.active_total = 0
        self.peak_total = 0

    def enter(self, conn_id: str) -> None:
        with self._lock:
            current = self.active_by_conn.get(conn_id, 0) + 1
            self.active_by_conn[conn_id] = current
            self.peak_by_conn[conn_id] = max(self.peak_by_conn.get(conn_id, 0), current)
            self.active_total += 1
            self.peak_total = max(self.peak_total, self.active_total)

    def exit(self, conn_id: str) -> None:
        with self._lock:
            self.active_by_conn[conn_id] = max(
                0, self.active_by_conn.get(conn_id, 0) - 1
            )
            self.active_total = max(0, self.active_total - 1)


def _validate_positive_param(name: str, value: int) -> None:
    if isinstance(value, bool) or value < 1:
        raise ValueError(f'{name} must be an integer >= 1, got {value!r}')


def _build_fixture(tables_per_conn: int) -> tuple[_FixtureItem, ...]:
    items: list[_FixtureItem] = []
    for table_idx in range(tables_per_conn):
        for conn_pos, conn_id in enumerate(CONNECTIONS):
            idx = len(items)
            latency_ms = _BASE_LATENCY_MS + ((idx * _LATENCY_STEP) % _LATENCY_MOD)
            namespace = (
                f'dataset_{conn_pos}'
                if conn_id == 'bq_analytics'
                else f'schema_{conn_pos}'
            )
            table_name = f'{namespace}.table_{table_idx:02d}'
            table = Table(conn_id=conn_id, table_name=table_name)
            expected_schema = {
                'id': 'INT64',
                f'metric_{idx}': 'FLOAT64',
                f'label_{table_idx}': 'STRING',
            }
            items.append(
                _FixtureItem(
                    index=idx,
                    table=table,
                    key=f'{conn_id}:{table_name}',
                    latency_ms=latency_ms,
                    expected_schema=expected_schema,
                )
            )
    return tuple(items)


def _build_scenarios(
    *,
    max_per_conn: int,
    max_total: int,
) -> tuple[_ScenarioSpec, ...]:
    return (
        _ScenarioSpec(
            name='async_sequential',
            kind='async',
            max_concurrency_per_conn=1,
            max_total_concurrency=1,
            baseline_name='async_sequential',
        ),
        _ScenarioSpec(
            name='async_per_conn_bounded',
            kind='async',
            max_concurrency_per_conn=max_per_conn,
            max_total_concurrency=None,
            baseline_name='async_sequential',
        ),
        _ScenarioSpec(
            name='async_global_bounded',
            kind='async',
            max_concurrency_per_conn=max_per_conn,
            max_total_concurrency=max_total,
            baseline_name='async_sequential',
        ),
        _ScenarioSpec(
            name='sync_hook_sequential',
            kind='sync',
            max_concurrency_per_conn=1,
            max_total_concurrency=1,
            baseline_name='sync_hook_sequential',
        ),
        _ScenarioSpec(
            name='sync_hook_offloaded_bounded',
            kind='sync',
            max_concurrency_per_conn=max_per_conn,
            max_total_concurrency=max_per_conn * _SYNC_POOL_MULTIPLIER,
            baseline_name='sync_hook_sequential',
            measure_heartbeat=True,
        ),
    )


def _verify_repeat_result(
    fixture: tuple[_FixtureItem, ...],
    result: MetadataBatchResult[TableSchemaValue],
    observed_peak_by_conn: dict[str, int],
    observed_peak_total: int,
    spec: _ScenarioSpec,
) -> bool:
    expected_keys = [item.key for item in fixture]
    actual_keys = [item.key for item in result.items]
    if actual_keys != expected_keys:
        raise RuntimeError(
            f'Order mismatch in {spec.name}: expected {expected_keys}, '
            f'got {actual_keys}'
        )
    if len(result.items) != len(fixture):
        raise RuntimeError(
            f'Result length mismatch in {spec.name}: expected {len(fixture)}, '
            f'got {len(result.items)}'
        )
    for item, expected in zip(result.items, fixture, strict=True):
        if not item.ok or not isinstance(item.value, dict):
            raise RuntimeError(
                f'Unexpected item outcome in {spec.name} for {expected.key}: '
                f'status={item.status}'
            )
        if list(item.value.keys()) != list(expected.expected_schema.keys()):
            raise RuntimeError(
                f'Column order mismatch in {spec.name} for {expected.key}'
            )
        if item.value != expected.expected_schema:
            raise RuntimeError(
                f'Schema value mismatch in {spec.name} for {expected.key}'
            )
    _verify_concurrency_bounds(
        observed_peak_by_conn,
        observed_peak_total,
        result,
        spec,
    )
    return True


def _verify_per_conn_bound(
    cid: str,
    observed: int,
    reported: int,
    spec: _ScenarioSpec,
) -> None:
    if reported > spec.max_concurrency_per_conn:
        raise RuntimeError(
            f'Per-connection limit exceeded in {spec.name} for {cid}: '
            f'reported={reported} > limit={spec.max_concurrency_per_conn}'
        )
    if observed > spec.max_concurrency_per_conn:
        raise RuntimeError(
            f'Per-connection limit exceeded in {spec.name} for {cid}: '
            f'observed={observed} > limit={spec.max_concurrency_per_conn}'
        )
    if spec.kind == 'async':
        if observed != reported:
            raise RuntimeError(
                f'Per-connection peak mismatch in {spec.name} for {cid}: '
                f'observed={observed}, reported={reported}'
            )
        return
    if observed < 1 or observed > reported:
        raise RuntimeError(
            f'Per-connection peak invariant violated in {spec.name} for {cid}: '
            f'observed={observed}, reported={reported}'
        )


def _verify_concurrency_bounds(
    observed_peak_by_conn: dict[str, int],
    observed_peak_total: int,
    result: MetadataBatchResult[TableSchemaValue],
    spec: _ScenarioSpec,
) -> None:
    all_conn_ids = set(observed_peak_by_conn) | set(result.peak_concurrency_by_conn)
    for cid in sorted(all_conn_ids):
        _verify_per_conn_bound(
            cid,
            observed_peak_by_conn.get(cid, 0),
            result.peak_concurrency_by_conn.get(cid, 0),
            spec,
        )
    reported_total = result.peak_total_concurrency
    if spec.max_total_concurrency is not None:
        if reported_total > spec.max_total_concurrency:
            raise RuntimeError(
                f'Global limit exceeded in {spec.name}: '
                f'reported={reported_total} > limit={spec.max_total_concurrency}'
            )
        if observed_peak_total > spec.max_total_concurrency:
            raise RuntimeError(
                f'Global limit exceeded in {spec.name}: '
                f'observed={observed_peak_total} > limit={spec.max_total_concurrency}'
            )
    if spec.kind == 'async':
        if observed_peak_total != reported_total:
            raise RuntimeError(
                f'Total peak mismatch in {spec.name}: '
                f'observed={observed_peak_total}, '
                f'reported={reported_total}'
            )
        return
    if observed_peak_total < 1 or observed_peak_total > reported_total:
        raise RuntimeError(
            f'Total peak invariant violated in {spec.name}: '
            f'observed={observed_peak_total}, '
            f'reported={reported_total}'
        )


async def _heartbeat(stop: asyncio.Event) -> tuple[int, float]:
    ticks = 0
    max_lag_ms = 0.0
    loop = asyncio.get_running_loop()
    while not stop.is_set():
        expected = loop.time() + _HEARTBEAT_INTERVAL_SECONDS
        await asyncio.sleep(_HEARTBEAT_INTERVAL_SECONDS)
        lag_ms = max(0.0, (loop.time() - expected) * _MS_PER_SECOND)
        ticks += 1
        max_lag_ms = max(max_lag_ms, lag_ms)
    return ticks, max_lag_ms


async def _run_async_repeat(
    fixture: tuple[_FixtureItem, ...],
    spec: _ScenarioSpec,
) -> dict[str, Any]:
    by_key = {(item.table.conn_id, item.table.table_name): item for item in fixture}
    tracker = _AsyncConcurrencyTracker()
    tables = [item.table for item in fixture]
    cfg = BoundedAsyncConfig(
        max_concurrency_per_conn=spec.max_concurrency_per_conn,
        max_total_concurrency=spec.max_total_concurrency,
    )

    async def _fetch(table: Table) -> dict[str, str]:
        item = by_key[(table.conn_id, table.table_name)]
        tracker.enter(table.conn_id)
        try:
            await asyncio.sleep(item.latency_ms / _MS_PER_SECOND)
            return dict(item.expected_schema)
        finally:
            tracker.exit(table.conn_id)

    result = await lookup_table_schemas_async(tables, fetcher=_fetch, config=cfg)
    order_ok = _verify_repeat_result(
        fixture,
        result,
        dict(tracker.peak_by_conn),
        tracker.peak_total,
        spec,
    )
    return {
        'wall_ms': result.wall_ms,
        'peak_total_concurrency': tracker.peak_total,
        'peak_concurrency_by_conn': dict(sorted(tracker.peak_by_conn.items())),
        'thread_pool_workers': result.thread_pool_workers,
        'order_preserved': order_ok,
    }


async def _run_sync_repeat(
    fixture: tuple[_FixtureItem, ...],
    spec: _ScenarioSpec,
) -> dict[str, Any]:
    by_key = {(item.table.conn_id, item.table.table_name): item for item in fixture}
    tracker = _SyncConcurrencyTracker()
    tables = [item.table for item in fixture]
    cfg = BoundedAsyncConfig(
        max_concurrency_per_conn=spec.max_concurrency_per_conn,
        max_total_concurrency=spec.max_total_concurrency,
    )

    def _fetch(table: Table) -> dict[str, str]:
        item = by_key[(table.conn_id, table.table_name)]
        tracker.enter(table.conn_id)
        try:
            time.sleep(item.latency_ms / _MS_PER_SECOND)
            return dict(item.expected_schema)
        finally:
            tracker.exit(table.conn_id)

    if spec.measure_heartbeat:
        stop = asyncio.Event()
        hb_task = asyncio.create_task(_heartbeat(stop))
        try:
            result = await lookup_table_schemas_async(
                tables, fetcher=_fetch, config=cfg
            )
        finally:
            stop.set()
            hb_ticks, max_lag_ms = await hb_task
    else:
        result = await lookup_table_schemas_async(tables, fetcher=_fetch, config=cfg)
        hb_ticks, max_lag_ms = None, None

    order_ok = _verify_repeat_result(
        fixture,
        result,
        dict(tracker.peak_by_conn),
        tracker.peak_total,
        spec,
    )
    sample: dict[str, Any] = {
        'wall_ms': result.wall_ms,
        'peak_total_concurrency': tracker.peak_total,
        'peak_concurrency_by_conn': dict(sorted(tracker.peak_by_conn.items())),
        'thread_pool_workers': result.thread_pool_workers,
        'order_preserved': order_ok,
    }
    if hb_ticks is not None and max_lag_ms is not None:
        sample['heartbeat_ticks'] = hb_ticks
        sample['max_heartbeat_lag_ms'] = max_lag_ms
    return sample


def _summarize_scenario(
    spec: _ScenarioSpec,
    samples: list[dict[str, Any]],
) -> dict[str, Any]:
    wall_samples = [round(sample['wall_ms'], _ROUND_DIGITS) for sample in samples]
    wall_median = round(statistics.median(sample['wall_ms'] for sample in samples), 3)
    peak_total = max(sample['peak_total_concurrency'] for sample in samples)
    all_conns = sorted({
        cid for sample in samples for cid in sample['peak_concurrency_by_conn']
    })
    peak_by_conn = {
        cid: max(sample['peak_concurrency_by_conn'].get(cid, 0) for sample in samples)
        for cid in all_conns
    }
    thread_workers = max(sample['thread_pool_workers'] for sample in samples)
    order_preserved = all(sample['order_preserved'] for sample in samples)
    summary: dict[str, Any] = {
        'name': spec.name,
        'kind': spec.kind,
        'baseline': spec.baseline_name,
        'max_concurrency_per_conn': spec.max_concurrency_per_conn,
        'max_total_concurrency': spec.max_total_concurrency,
        'wall_ms_samples': wall_samples,
        'wall_ms_median': wall_median,
        'speedup_vs_sequential': 1.0,
        'peak_total_concurrency': peak_total,
        'peak_concurrency_by_conn': peak_by_conn,
        'thread_pool_workers': thread_workers,
        'order_preserved': order_preserved,
    }
    if spec.measure_heartbeat:
        summary['heartbeat_ticks'] = round(
            statistics.median(sample['heartbeat_ticks'] for sample in samples)
        )
        summary['max_heartbeat_lag_ms'] = round(
            max(sample['max_heartbeat_lag_ms'] for sample in samples),
            _ROUND_DIGITS,
        )
    return summary


def run_benchmark(
    repeats: int = _DEFAULT_REPEATS,
    tables_per_conn: int = _DEFAULT_TABLES_PER_CONN,
    max_per_conn: int = _DEFAULT_MAX_PER_CONN,
    max_total: int = _DEFAULT_MAX_TOTAL,
) -> dict[str, Any]:
    """Run deterministic bounded async metadata benchmarks and return a report."""
    _validate_positive_param('repeats', repeats)
    _validate_positive_param('tables_per_conn', tables_per_conn)
    _validate_positive_param('max_per_conn', max_per_conn)
    _validate_positive_param('max_total', max_total)

    fixture = _build_fixture(tables_per_conn)
    scenarios = _build_scenarios(max_per_conn=max_per_conn, max_total=max_total)
    summaries: dict[str, dict[str, Any]] = {}

    for spec in scenarios:
        runner = _run_async_repeat if spec.kind == 'async' else _run_sync_repeat
        samples = [asyncio.run(runner(fixture, spec)) for _ in range(repeats)]
        summaries[spec.name] = _summarize_scenario(spec, samples)

    for summary in summaries.values():
        base_median = summaries[summary['baseline']]['wall_ms_median']
        median = summary['wall_ms_median']
        summary['speedup_vs_sequential'] = (
            round(base_median / median, _SPEEDUP_DIGITS) if median > 0 else 0.0
        )

    total_simulated_ms = sum(item.latency_ms for item in fixture)
    return {
        'benchmark': 'airsql_async_metadata_72',
        'environment': {
            'python_version': platform.python_version(),
            'platform': platform.platform(),
            'os': platform.system(),
            'machine': platform.machine(),
            'cpu_count': os.cpu_count(),
            'timestamp_utc': datetime.now(UTC).isoformat(),
        },
        'fixture': {
            'connections': list(CONNECTIONS),
            'tables_per_conn': tables_per_conn,
            'total_tables': len(fixture),
            'repeats': repeats,
            'max_per_conn': max_per_conn,
            'max_total': max_total,
            'latency_formula': '12 + ((idx * 7) % 19) ms',
            'total_simulated_io_ms': total_simulated_ms,
        },
        'scenarios': summaries,
    }


def render_markdown_summary(report: dict[str, Any]) -> str:
    """Render a concise Markdown summary table for a benchmark report."""
    env = report['environment']
    fixture = report['fixture']
    lines = [
        '# AirSQL #72 Bounded Async Metadata Benchmark',
        '',
        (
            f'- Python: `{env["python_version"]}` | '
            f'Platform: `{env["platform"]}` | '
            f'CPUs: `{env["cpu_count"]}` | '
            f'UTC: `{env["timestamp_utc"]}`'
        ),
        (
            f'- Fixture: `{len(fixture["connections"])}` connections x '
            f'`{fixture["tables_per_conn"]}` tables = '
            f'`{fixture["total_tables"]}` tables | '
            f'Repeats: `{fixture["repeats"]}` | '
            f'Simulated I/O sum: `{fixture["total_simulated_io_ms"]}` ms'
        ),
        '',
        (
            '| Scenario | Median (ms) | Speedup | Peak Total | Peak by Conn '
            '| Workers | Order | Heartbeat |'
        ),
        '| --- | ---: | ---: | ---: | --- | ---: | :---: | --- |',
    ]
    for scenario in report['scenarios'].values():
        per_conn = ', '.join(
            f'{cid}={val}' for cid, val in scenario['peak_concurrency_by_conn'].items()
        )
        hb = '-'
        if 'heartbeat_ticks' in scenario:
            hb = (
                f'{scenario["heartbeat_ticks"]} ticks, '
                f'max lag {scenario["max_heartbeat_lag_ms"]:.3f} ms'
            )
        lines.append(
            f'| `{scenario["name"]}` '
            f'| {scenario["wall_ms_median"]:.3f} '
            f'| {scenario["speedup_vs_sequential"]:.2f}x '
            f'| {scenario["peak_total_concurrency"]} '
            f'| {per_conn} '
            f'| {scenario["thread_pool_workers"]} '
            f'| {"ok" if scenario["order_preserved"] else "FAIL"} '
            f'| {hb} |'
        )
    lines.append('')
    return '\n'.join(lines)


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Benchmark bounded async metadata I/O (AirSQL #72).',
    )
    parser.add_argument(
        '--repeats',
        type=int,
        default=_DEFAULT_REPEATS,
        help='Number of repeats per scenario (default: 3).',
    )
    parser.add_argument(
        '--tables-per-conn',
        type=int,
        default=_DEFAULT_TABLES_PER_CONN,
        help='Tables per connection in fixture (default: 6).',
    )
    parser.add_argument(
        '--max-per-conn',
        type=int,
        default=_DEFAULT_MAX_PER_CONN,
        help='Per-connection concurrency cap (default: 3).',
    )
    parser.add_argument(
        '--max-total',
        type=int,
        default=_DEFAULT_MAX_TOTAL,
        help='Global concurrency cap for async_global_bounded (default: 4).',
    )
    parser.add_argument(
        '--json',
        dest='emit_json',
        action='store_true',
        help='Emit the full JSON report to stdout.',
    )
    parser.add_argument(
        '--output-json',
        type=Path,
        default=None,
        help='Write the full JSON report to this path.',
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for the bounded async metadata benchmark."""
    args = _parse_args(argv)
    report = run_benchmark(
        repeats=args.repeats,
        tables_per_conn=args.tables_per_conn,
        max_per_conn=args.max_per_conn,
        max_total=args.max_total,
    )
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(
            json.dumps(report, indent=2, sort_keys=False) + '\n',
            encoding='utf-8',
        )
    if args.emit_json:
        sys.stdout.write(json.dumps(report, indent=2, sort_keys=False) + '\n')
    else:
        sys.stdout.write(render_markdown_summary(report))
    return 0


__all__ = [
    'CONNECTIONS',
    'main',
    'render_markdown_summary',
    'run_benchmark',
]

if __name__ == '__main__':
    raise SystemExit(main())
