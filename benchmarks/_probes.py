"""Security and cancellation/timeout spill cleanup probes."""

from __future__ import annotations

import json
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING

from benchmarks._security import (
    SpillDirectoryGuard,
    build_datafusion_security_config,
    configure_duckdb_connection,
    create_datafusion_context,
    measure_directory_usage,
    validate_approved_path,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from benchmarks._dataset import DatasetManifest

_PROBE_MEMORY_MB = 128
_PROBE_MAX_SPILL_MB = 128
_PROBE_THREADS = 2
_READY_WAIT_SECONDS = 5.0
_ACTIVE_EXEC_WAIT_SECONDS_SMALL = 0.15
_ACTIVE_EXEC_WAIT_SECONDS_LARGE = 2.5
_LARGE_DATASET_ROWS_THRESHOLD = 1_000_000
_CLEANUP_POLL_INTERVAL = 0.01


def _as_path_list(value: object) -> list[Path]:
    """Convert a JSON list payload field into a list of Path objects."""
    if not isinstance(value, list):
        msg = f'Expected list of paths, got {type(value).__name__}'
        raise TypeError(msg)
    return [Path(str(item)) for item in value]


def _attempt_expect_blocked(fn: Callable[[], object], label: str) -> dict[str, object]:
    """Invoke callable expected to raise; return structured probe result."""
    try:
        fn()
    except Exception as exc:  # noqa: BLE001 - engine probes raise varied types
        return {
            'label': label,
            'expected': 'blocked',
            'passed': True,
            'status': 'blocked',
            'error_type': type(exc).__name__,
            'error_message': str(exc)[:200],
        }
    return {
        'label': label,
        'expected': 'blocked',
        'passed': False,
        'status': 'allowed_unexpectedly',
        'error_type': None,
        'error_message': None,
    }


def _attempt_expect_allowed(fn: Callable[[], object], label: str) -> dict[str, object]:
    """Invoke callable expected to succeed; return structured probe result."""
    try:
        fn()
    except Exception as exc:  # noqa: BLE001 - engine probes raise varied types
        return {
            'label': label,
            'expected': 'allowed',
            'passed': False,
            'status': 'blocked_unexpectedly',
            'error_type': type(exc).__name__,
            'error_message': str(exc)[:200],
        }
    return {
        'label': label,
        'expected': 'allowed',
        'passed': True,
        'status': 'allowed',
        'error_type': None,
        'error_message': None,
    }


def _run_duckdb_security_probe_inline(payload: dict[str, object]) -> dict[str, object]:
    """Execute DuckDB security probes inside an isolated subprocess."""
    dataset_dir = Path(str(payload['dataset_dir']))
    orders_files = _as_path_list(payload['orders_files'])
    customers_files = _as_path_list(payload['customers_files'])
    spill_dir = Path(str(payload['spill_dir']))
    outside_file = Path(str(payload['outside_file']))

    with SpillDirectoryGuard(spill_dir):
        con = configure_duckdb_connection(
            allowed_roots=(dataset_dir,),
            orders_files=orders_files,
            customers_files=customers_files,
            spill_dir=spill_dir,
            memory_limit_mb=_PROBE_MEMORY_MB,
            max_spill_mb=_PROBE_MAX_SPILL_MB,
            threads=_PROBE_THREADS,
        )
        try:
            quoted_outside = str(outside_file).replace("'", "''")
            return {
                'allowed_read': _attempt_expect_allowed(
                    lambda: con.sql('SELECT COUNT(*) FROM orders').to_arrow_table(),
                    'allowed_read',
                ),
                'outside_path': _attempt_expect_blocked(
                    lambda: con.sql(
                        f"SELECT * FROM read_parquet(['{quoted_outside}'])"  # noqa: S608 - probe intentionally tests blocked outside path
                    ).to_arrow_table(),
                    'outside_path',
                ),
                'https_uri': _attempt_expect_blocked(
                    lambda: con.sql(
                        "SELECT * FROM read_parquet(['https://example.com/a.parquet'])"
                    ).to_arrow_table(),
                    'https_uri',
                ),
                's3_uri': _attempt_expect_blocked(
                    lambda: con.sql(
                        "SELECT * FROM read_parquet(['s3://bucket/a.parquet'])"
                    ).to_arrow_table(),
                    's3_uri',
                ),
                'install_httpfs': _attempt_expect_blocked(
                    lambda: con.execute('INSTALL httpfs'),
                    'install_httpfs',
                ),
                'reenable_external_access': _attempt_expect_blocked(
                    lambda: con.execute('SET enable_external_access = true'),
                    'reenable_external_access',
                ),
            }
        finally:
            con.close()


def _run_datafusion_security_probe_inline(
    payload: dict[str, object],
) -> dict[str, object]:
    """Execute DataFusion security probes inside an isolated subprocess."""
    dataset_dir = Path(str(payload['dataset_dir']))
    orders_dir = dataset_dir / 'orders'
    customers_dir = dataset_dir / 'customers'
    orders_files = _as_path_list(payload['orders_files'])
    customers_files = _as_path_list(payload['customers_files'])
    spill_dir = Path(str(payload['spill_dir']))
    outside_file = Path(str(payload['outside_file']))

    with SpillDirectoryGuard(spill_dir):
        sec_cfg = build_datafusion_security_config(
            memory_limit_mb=_PROBE_MEMORY_MB,
            spill_dir=spill_dir,
            max_spill_mb=_PROBE_MAX_SPILL_MB,
            threads=_PROBE_THREADS,
        )
        ctx, sql_options = create_datafusion_context(
            allowed_roots=(dataset_dir,),
            orders_dir=orders_dir,
            customers_dir=customers_dir,
            orders_files=orders_files,
            customers_files=customers_files,
            security_config=sec_cfg,
        )
        return {
            'allowed_read': _attempt_expect_allowed(
                lambda: ctx.sql_with_options(
                    'SELECT COUNT(*) FROM orders', sql_options
                ).to_arrow_table(),
                'allowed_read',
            ),
            'guard_outside_path': _attempt_expect_blocked(
                lambda: validate_approved_path(outside_file, (dataset_dir,)),
                'guard_outside_path',
            ),
            'guard_https_uri': _attempt_expect_blocked(
                lambda: validate_approved_path(
                    'https://example.com/a.parquet', (dataset_dir,)
                ),
                'guard_https_uri',
            ),
            'guard_s3_uri': _attempt_expect_blocked(
                lambda: validate_approved_path('s3://bucket/a.parquet', (dataset_dir,)),
                'guard_s3_uri',
            ),
            'engine_https_uri': _attempt_expect_blocked(
                lambda: ctx.register_parquet(
                    'bad_https', 'https://example.com/a.parquet'
                ),
                'engine_https_uri',
            ),
            'engine_s3_uri': _attempt_expect_blocked(
                lambda: ctx.register_parquet('bad_s3', 's3://bucket/a.parquet'),
                'engine_s3_uri',
            ),
            'ddl_create_external_table': _attempt_expect_blocked(
                lambda: ctx.sql_with_options(
                    f"CREATE EXTERNAL TABLE bad STORED AS PARQUET LOCATION '{outside_file}'",
                    sql_options,
                ).collect(),
                'ddl_create_external_table',
            ),
        }


def run_security_probe_payload(payload: dict[str, object]) -> dict[str, object]:
    """Dispatch inline security probe by engine name."""
    engine = str(payload['engine'])
    if engine == 'duckdb':
        return _run_duckdb_security_probe_inline(payload)
    if engine == 'datafusion':
        return _run_datafusion_security_probe_inline(payload)
    msg = f'Unknown engine for security probe: {engine!r}'
    raise ValueError(msg)


def run_security_probes(
    script_path: Path,
    manifest: DatasetManifest,
) -> dict[str, dict[str, object]]:
    """Run fresh-subprocess security probes for DuckDB and DataFusion."""
    results: dict[str, dict[str, object]] = {}
    with tempfile.TemporaryDirectory(prefix='airsql_sec_outside_') as outside_tmp:
        outside_file = Path(outside_tmp) / 'outside.parquet'
        outside_file.write_bytes(b'PAR1')
        for engine in ('duckdb', 'datafusion'):
            with tempfile.TemporaryDirectory(
                prefix=f'airsql_sec_spill_{engine}_'
            ) as sp:
                payload = {
                    'mode': 'security_probe',
                    'engine': engine,
                    'dataset_dir': str(manifest.dataset_dir),
                    'orders_files': [str(p) for p in manifest.orders_files],
                    'customers_files': [str(p) for p in manifest.customers_files],
                    'spill_dir': str(Path(sp) / 'spill'),
                    'outside_file': str(outside_file),
                }
                proc = subprocess.run(  # noqa: S603 - invokes self with JSON payload
                    [
                        sys.executable,
                        str(script_path),
                        '--_worker-payload',
                        json.dumps(payload),
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                results[engine] = json.loads(proc.stdout.strip().splitlines()[-1])
    return results


def _run_signal_cleanup_probe(
    script_path: Path,
    manifest: DatasetManifest,
    *,
    engine: str,
    memory_limit_mb: int,
    max_spill_mb: int,
    threads: int,
    sig: signal.Signals | None,
) -> dict[str, object]:
    """Run one spill_stress subprocess under normal exit, SIGTERM, or SIGKILL."""
    with tempfile.TemporaryDirectory(prefix=f'airsql_clean_{engine}_') as tmp_dir:
        spill_dir = Path(tmp_dir) / 'spill'
        guard = SpillDirectoryGuard(spill_dir)
        guard.__enter__()
        peak_files = 0
        peak_bytes = 0
        returncode: int | None = None
        worker_json: dict[str, object] = {}
        ready_marker = Path(tmp_dir) / 'query_ready.marker'
        payload = {
            'mode': 'workload',
            'engine': engine,
            'workload': 'spill_stress',
            'dataset_dir': str(manifest.dataset_dir),
            'orders_files': [str(p) for p in manifest.orders_files],
            'customers_files': [str(p) for p in manifest.customers_files],
            'memory_limit_mb': memory_limit_mb,
            'max_spill_mb': max_spill_mb,
            'threads': threads,
            'spill_dir': str(spill_dir),
            'ready_marker': str(ready_marker),
            'capture_rows': False,
        }
        stdout_path = Path(tmp_dir) / 'probe.stdout'
        stderr_path = Path(tmp_dir) / 'probe.stderr'
        active_exec_wait = (
            _ACTIVE_EXEC_WAIT_SECONDS_LARGE
            if manifest.orders_rows >= _LARGE_DATASET_ROWS_THRESHOLD
            else _ACTIVE_EXEC_WAIT_SECONDS_SMALL
        )
        with (
            stdout_path.open('w', encoding='utf-8') as stdout_fh,
            stderr_path.open('w', encoding='utf-8') as stderr_fh,
        ):
            proc = subprocess.Popen(  # noqa: S603 - invokes self with JSON payload
                [
                    sys.executable,
                    str(script_path),
                    '--_worker-payload',
                    json.dumps(payload),
                ],
                stdout=stdout_fh,
                stderr=stderr_fh,
            )
            start = time.monotonic()
            ready_at: float | None = None
            query_started = False
            spill_observed_before_signal = False
            sent_signal = False
            while proc.poll() is None:
                cur_files, cur_bytes = measure_directory_usage(spill_dir)
                peak_files = max(peak_files, cur_files)
                peak_bytes = max(peak_bytes, cur_bytes)
                now = time.monotonic()
                if not query_started and ready_marker.exists():
                    query_started = True
                    ready_at = now
                if sig is not None and not sent_signal:
                    should_signal = (
                        ready_at is not None
                        and (cur_bytes > 0 or now - ready_at >= active_exec_wait)
                    ) or (not query_started and now - start >= _READY_WAIT_SECONDS)
                    if should_signal:
                        spill_observed_before_signal = cur_bytes > 0
                        proc.send_signal(sig)
                        sent_signal = True
                time.sleep(_CLEANUP_POLL_INTERVAL)
            proc.wait()
            if not query_started and ready_marker.exists():
                query_started = True
        stdout = stdout_path.read_text(encoding='utf-8')
        returncode = proc.returncode
        pre_files, pre_bytes = measure_directory_usage(spill_dir)
        if sig is None and stdout.strip():
            worker_json = json.loads(stdout.strip().splitlines()[-1])
        residual_files, residual_bytes = guard.cleanup()

        return {
            'status': 'ok' if residual_files == 0 and residual_bytes == 0 else 'leaked',
            'returncode': returncode,
            'signal_sent': sig.name if sig is not None and sent_signal else None,
            'query_started': query_started,
            'spill_observed_before_signal': spill_observed_before_signal,
            'cleanup_probe_scale': manifest.scale,
            'cleanup_probe_cap_mb': memory_limit_mb,
            'peak_spill_files': peak_files,
            'peak_spill_bytes': max(
                peak_bytes, int(str(worker_json.get('peak_spill_bytes', 0)))
            ),
            'post_close_spill_bytes': worker_json.get('post_close_spill_bytes'),
            'pre_cleanup_spill_files': pre_files,
            'pre_cleanup_spill_bytes': pre_bytes,
            'residual_files': residual_files,
            'residual_bytes': residual_bytes,
        }


def run_cleanup_probes(
    script_path: Path,
    manifest: DatasetManifest,
    *,
    memory_limit_mb: int,
    max_spill_mb: int,
    threads: int,
) -> dict[str, dict[str, object]]:
    """Probe normal, SIGTERM, and SIGKILL spill cleanup for both engines."""
    results: dict[str, dict[str, object]] = {}
    scenarios: tuple[tuple[str, signal.Signals | None], ...] = (
        ('normal', None),
        ('sigterm', signal.SIGTERM),
        ('timeout_sigkill', signal.SIGKILL),
    )
    for engine in ('duckdb', 'datafusion'):
        engine_results: dict[str, object] = {}
        for name, sig in scenarios:
            engine_results[name] = _run_signal_cleanup_probe(
                script_path,
                manifest,
                engine=engine,
                memory_limit_mb=memory_limit_mb,
                max_spill_mb=max_spill_mb,
                threads=threads,
                sig=sig,
            )
        results[engine] = engine_results
    return results
