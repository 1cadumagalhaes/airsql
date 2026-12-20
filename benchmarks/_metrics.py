"""Metrics, parity comparison, dependency footprint profiling, and Markdown output."""

from __future__ import annotations

import json
import math
import os
import platform
import re
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pyarrow as pa

_VM_HWM_RE = re.compile(r'^VmHWM:\s*(\d+)\s*kB$', re.MULTILINE)
_MEM_TOTAL_RE = re.compile(r'^MemTotal:\s*(\d+)\s*kB$', re.MULTILINE)
_KIB_PER_MIB = 1024.0
_BYTES_PER_MIB = 1024.0 * 1024.0
_DEFAULT_FLOAT_RTOL = 1e-9
_DEFAULT_FLOAT_ATOL = 1e-6
_MAX_VALUE_MISMATCHES = 20
_FOOTPRINT_IMPORTS = 3


@dataclass(slots=True)
class ParityReport:
    """Comparison summary between DuckDB and DataFusion schemas and row values."""

    values_equal: bool
    schema_exact_match: bool
    column_type_diffs: list[dict[str, object]]
    value_mismatches: list[dict[str, object]]

    def to_dict(self) -> dict[str, object]:
        """Serialize parity report to a JSON-compatible dictionary."""
        return {
            'values_equal': self.values_equal,
            'schema_exact_match': self.schema_exact_match,
            'column_type_diffs': self.column_type_diffs,
            'value_mismatches': self.value_mismatches,
        }


def parse_vm_hwm_mib(status_text: str) -> float | None:
    """Parse Linux /proc/self/status VmHWM (kB) into MiB."""
    match = _VM_HWM_RE.search(status_text)
    if not match:
        return None
    return int(match.group(1)) / _KIB_PER_MIB


def read_self_vm_hwm_mib() -> float | None:
    """Read current process VmHWM in MiB on Linux, else None."""
    status_path = Path('/proc/self/status')
    if not status_path.exists():
        return None
    return parse_vm_hwm_mib(status_path.read_text(encoding='utf-8'))


def read_self_ru_maxrss_mib() -> float:
    """Return process ru_maxrss converted from Linux KiB to MiB."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / _KIB_PER_MIB


def _read_total_ram_mib() -> float | None:
    """Read host total memory in MiB from /proc/meminfo when available."""
    meminfo = Path('/proc/meminfo')
    if not meminfo.exists():
        return None
    match = _MEM_TOTAL_RE.search(meminfo.read_text(encoding='utf-8'))
    if not match:
        return None
    return round(int(match.group(1)) / _KIB_PER_MIB, 1)


def collect_host_metadata() -> dict[str, object]:
    """Collect reproducible host hardware/OS/Python metadata."""
    return {
        'os': platform.system(),
        'kernel': platform.release(),
        'machine': platform.machine(),
        'cpu_count': os.cpu_count(),
        'total_ram_mib': _read_total_ram_mib(),
        'python_version': platform.python_version(),
    }


def normalize_arrow_value(value: object) -> object:
    """Normalize Arrow cell values into JSON-safe deterministic values."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def extract_table_payload(
    table: pa.Table,
    *,
    capture_rows: bool,
    row_limit: int | None = None,
) -> tuple[int, dict[str, str], list[dict[str, object]]]:
    """Extract row count, Arrow schema mapping, and normalized row dicts."""
    schema_map = {field.name: str(field.type) for field in table.schema}
    if not capture_rows:
        return table.num_rows, schema_map, []
    sliced = table.slice(0, row_limit) if row_limit is not None else table
    rows = [
        {key: normalize_arrow_value(val) for key, val in row.items()}
        for row in sliced.to_pylist()
    ]
    return table.num_rows, schema_map, rows


def _to_decimal(value: object) -> Decimal | None:
    """Parse int, Decimal, or numeric string into Decimal when exact."""
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, str):
        try:
            return Decimal(value)
        except InvalidOperation:
            return None
    return None


def _to_float(value: object) -> float | None:
    """Convert non-bool numeric values or numeric strings to float."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float, Decimal)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def _numeric_equal(
    left: object,
    right: object,
    *,
    float_rtol: float,
    float_atol: float,
) -> bool | None:
    """Compare numeric values (including Decimal strings); None if non-numeric."""
    if isinstance(left, bool) or isinstance(right, bool):
        return None
    if isinstance(left, float) or isinstance(right, float):
        f_left = _to_float(left)
        f_right = _to_float(right)
        if f_left is None or f_right is None:
            return None
        return math.isclose(f_left, f_right, rel_tol=float_rtol, abs_tol=float_atol)
    dec_left = _to_decimal(left)
    dec_right = _to_decimal(right)
    if dec_left is not None and dec_right is not None:
        return dec_left == dec_right
    return None


def _values_equal(
    left: object,
    right: object,
    *,
    float_rtol: float,
    float_atol: float,
) -> bool:
    """Return whether two normalized cell values are equivalent."""
    if left is None or right is None:
        return left is right
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    numeric = _numeric_equal(
        left,
        right,
        float_rtol=float_rtol,
        float_atol=float_atol,
    )
    if numeric is not None:
        return numeric
    return left == right


def _normalize_row(
    row: Mapping[str, object] | Sequence[object],
    columns: Sequence[str],
) -> Mapping[str, object]:
    """Normalize dict or positional row sequences into column-keyed dicts."""
    if isinstance(row, Mapping):
        return row
    return {col: row[idx] for idx, col in enumerate(columns) if idx < len(row)}


def _compare_schemas(
    duckdb_schema: Mapping[str, str],
    datafusion_schema: Mapping[str, str],
) -> list[dict[str, object]]:
    """Return column order and column-by-column Arrow type differences."""
    diffs: list[dict[str, object]] = []
    left_names = list(duckdb_schema.keys())
    right_names = list(datafusion_schema.keys())
    if left_names != right_names:
        diffs.append({
            'column': '__column_order__',
            'duckdb': left_names,
            'datafusion': right_names,
        })
    ordered_cols = list(dict.fromkeys((*left_names, *right_names)))
    for col in ordered_cols:
        left = duckdb_schema.get(col, '<missing>')
        right = datafusion_schema.get(col, '<missing>')
        if left != right:
            diffs.append({'column': col, 'duckdb': left, 'datafusion': right})
    return diffs


def compare_engine_results(
    duckdb_schema: Mapping[str, str],
    duckdb_rows: Sequence[Mapping[str, object]] | Sequence[Sequence[object]],
    datafusion_schema: Mapping[str, str],
    datafusion_rows: Sequence[Mapping[str, object]] | Sequence[Sequence[object]],
    *,
    float_rtol: float = _DEFAULT_FLOAT_RTOL,
    float_atol: float = _DEFAULT_FLOAT_ATOL,
) -> ParityReport:
    """Compare Arrow schemas and normalized row values between both engines."""
    type_diffs = _compare_schemas(duckdb_schema, datafusion_schema)
    mismatches: list[dict[str, object]] = []
    left_names = list(duckdb_schema.keys())
    right_names = list(datafusion_schema.keys())
    if left_names != right_names:
        mismatches.append({
            'kind': 'column_order',
            'duckdb': left_names,
            'datafusion': right_names,
        })
    if len(duckdb_rows) != len(datafusion_rows):
        mismatches.append({
            'kind': 'row_count',
            'duckdb': len(duckdb_rows),
            'datafusion': len(datafusion_rows),
        })

    columns = list(dict.fromkeys((*left_names, *right_names)))
    pair_count = min(len(duckdb_rows), len(datafusion_rows))
    for row_idx in range(pair_count):
        left_row = _normalize_row(duckdb_rows[row_idx], left_names)
        right_row = _normalize_row(datafusion_rows[row_idx], right_names)
        for col in columns:
            left_val = left_row.get(col)
            right_val = right_row.get(col)
            if not _values_equal(
                left_val,
                right_val,
                float_rtol=float_rtol,
                float_atol=float_atol,
            ):
                mismatches.append({
                    'row': row_idx,
                    'column': col,
                    'duckdb': left_val,
                    'datafusion': right_val,
                })
                if len(mismatches) >= _MAX_VALUE_MISMATCHES:
                    return ParityReport(
                        values_equal=False,
                        schema_exact_match=not type_diffs,
                        column_type_diffs=type_diffs,
                        value_mismatches=mismatches,
                    )

    return ParityReport(
        values_equal=not mismatches,
        schema_exact_match=not type_diffs,
        column_type_diffs=type_diffs,
        value_mismatches=mismatches,
    )


def _run_footprint_probe_script(python_bin: Path, package: str) -> dict[str, object]:
    """Run metadata + cold-import timing probe inside an isolated venv."""
    script = (
        'import importlib, importlib.metadata as md, json, pathlib, resource, sys, time\n'
        f'pkg = {package!r}\n'
        't0 = time.perf_counter()\n'
        'importlib.import_module(pkg)\n'
        'import_ms = (time.perf_counter() - t0) * 1000.0\n'
        'status = pathlib.Path("/proc/self/status")\n'
        'hwm = None\n'
        'if status.exists():\n'
        '    for line in status.read_text().splitlines():\n'
        '        if line.startswith("VmHWM:"):\n'
        '            hwm = int(line.split()[1]) / 1024.0\n'
        'rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0\n'
        'sp = pathlib.Path(sys.prefix) / "lib"\n'
        'site_dirs = list(sp.glob("python*/site-packages"))\n'
        'total_bytes = 0\n'
        'pkg_bytes = {}\n'
        'dists = sorted({d.metadata["Name"] for d in md.distributions() if d.metadata.get("Name")})\n'
        'for d in md.distributions():\n'
        '    name = d.metadata.get("Name") or "unknown"\n'
        '    size = 0\n'
        '    for f in (d.files or []):\n'
        '        try:\n'
        '            p = pathlib.Path(d.locate_file(f))\n'
        '            if p.is_file():\n'
        '                size += p.stat().st_size\n'
        '        except OSError:\n'
        '            pass\n'
        '    pkg_bytes[name] = round(size / (1024 * 1024), 3)\n'
        'for sd in site_dirs:\n'
        '    for p in sd.rglob("*"):\n'
        '        if p.is_file():\n'
        '            total_bytes += p.stat().st_size\n'
        'print(json.dumps({\n'
        '    "version": md.version(pkg),\n'
        '    "import_ms": round(import_ms, 2),\n'
        '    "vm_hwm_mib": round(hwm, 2) if hwm is not None else None,\n'
        '    "ru_maxrss_mib": round(rss, 2),\n'
        '    "site_packages_mib": round(total_bytes / (1024 * 1024), 2),\n'
        '    "package_count": len(dists),\n'
        '    "packages": dists,\n'
        '    "package_size_mib": pkg_bytes,\n'
        '}))\n'
    )
    proc = subprocess.run(  # noqa: S603 - runs freshly created isolated venv python
        [str(python_bin), '-c', script],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(proc.stdout.strip())


def measure_dependency_footprint(
    packages: Sequence[str],
) -> dict[str, dict[str, object]]:
    """Profile each package in a disposable isolated uv venv without touching repo env."""
    uv_bin = shutil.which('uv')
    if uv_bin is None:
        msg = 'uv executable not found on PATH'
        raise FileNotFoundError(msg)
    results: dict[str, dict[str, object]] = {}
    for package in packages:
        with tempfile.TemporaryDirectory(prefix=f'airsql_fp_{package}_') as tmp_dir:
            venv_dir = Path(tmp_dir) / 'venv'
            subprocess.run(  # noqa: S603 - fixed uv venv invocation
                [uv_bin, 'venv', '--quiet', str(venv_dir)],
                check=True,
                capture_output=True,
                text=True,
            )
            python_bin = venv_dir / 'bin' / 'python'
            subprocess.run(  # noqa: S603 - fixed uv pip install invocation
                [
                    uv_bin,
                    'pip',
                    'install',
                    '--quiet',
                    '--python',
                    str(python_bin),
                    package,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            import_samples: list[float] = []
            hwm_samples: list[float] = []
            latest: dict[str, object] = {}
            for _ in range(_FOOTPRINT_IMPORTS):
                latest = _run_footprint_probe_script(python_bin, package)
                import_samples.append(float(str(latest['import_ms'])))
                if latest['vm_hwm_mib'] is not None:
                    hwm_samples.append(float(str(latest['vm_hwm_mib'])))
            results[package] = {
                'version': latest['version'],
                'site_packages_mib': latest['site_packages_mib'],
                'package_count': latest['package_count'],
                'packages': latest['packages'],
                'package_size_mib': latest['package_size_mib'],
                'cold_import_ms_median': round(statistics.median(import_samples), 2),
                'cold_import_ms_samples': import_samples,
                'baseline_vm_hwm_mib_median': (
                    round(statistics.median(hwm_samples), 2) if hwm_samples else None
                ),
                'ru_maxrss_mib': latest['ru_maxrss_mib'],
            }
    return results


def _format_workload_rows(report: Mapping[str, object]) -> list[str]:
    """Render Markdown table rows for timed workload summaries."""
    lines = [
        '| Scale | Workload | Engine | Status | Median exec (ms) | Median wall (ms) | Peak VmHWM (MiB) | Peak spill (bytes) | Rows |',
        '| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |',
    ]
    workloads = report.get('workloads', {})
    if not isinstance(workloads, dict):
        return lines
    for scale, scale_data in workloads.items():
        if not isinstance(scale_data, dict):
            continue
        for workload, engines in scale_data.items():
            if not isinstance(engines, dict):
                continue
            for engine, stats in engines.items():
                if not isinstance(stats, dict):
                    continue
                lines.append(
                    f'| {scale} | {workload} | {engine} | {stats.get("status")} '
                    f'| {stats.get("exec_ms_median")} | {stats.get("wall_ms_median")} '
                    f'| {stats.get("vm_hwm_mib_max")} | {stats.get("peak_spill_bytes_max")} '
                    f'| {stats.get("row_count")} |'
                )
    return lines


def _format_parity_rows(report: Mapping[str, object]) -> list[str]:
    """Render Markdown summary rows for engine parity checks."""
    parity = report.get('parity', {})
    if not isinstance(parity, dict) or not parity:
        return []
    lines = [
        '',
        '## Parity',
        '| Scale | Workload | Values Equal | Exact Schema | Schema Diffs | Value Mismatches |',
        '| --- | --- | --- | --- | ---: | ---: |',
    ]
    for scale, items in parity.items():
        if not isinstance(items, dict):
            continue
        for workload, detail in items.items():
            if not isinstance(detail, dict):
                continue
            type_diffs = detail.get('column_type_diffs', [])
            mismatches = detail.get('value_mismatches', [])
            lines.append(
                f'| {scale} | {workload} | {detail.get("values_equal")} '
                f'| {detail.get("schema_exact_match")} | {len(type_diffs)} | {len(mismatches)} |'
            )
    return lines


def _format_spill_rows(report: Mapping[str, object]) -> list[str]:
    """Render Markdown summary rows for spill stress cap matrix."""
    spill = report.get('spill_matrix', [])
    if not isinstance(spill, list) or not spill:
        return []
    lines = [
        '',
        '## Spill Matrix',
        '| Scale | Engine | Cap (MB) | Enforcement | Status | Exec (ms) | VmHWM (MiB) | Peak spill (bytes) | Post-close (bytes) |',
        '| --- | --- | ---: | --- | --- | ---: | ---: | ---: | ---: |',
    ]
    for row in spill:
        if not isinstance(row, dict):
            continue
        lines.append(
            f'| {row.get("scale")} | {row.get("engine")} | {row.get("memory_limit_mb")} '
            f'| {row.get("spill_cap_enforcement")} | {row.get("status")} '
            f'| {row.get("exec_ms")} | {row.get("vm_hwm_mib")} '
            f'| {row.get("peak_spill_bytes")} | {row.get("post_close_spill_bytes")} |'
        )
    return lines


def _format_probe_section(title: str, items: object) -> list[str]:
    """Render security or cleanup probe summary lines."""
    if not isinstance(items, dict) or not items:
        return []
    lines = ['', f'## {title}']
    for engine, probes in items.items():
        if not isinstance(probes, dict):
            continue
        for name, detail in probes.items():
            if isinstance(detail, dict):
                status = detail.get('status', detail.get('passed'))
                extra = detail.get('residual_bytes', detail.get('error_type', ''))
                lines.append(f'- `{engine}` / `{name}`: status={status} ({extra})')
    return lines


def render_markdown_summary(report: Mapping[str, object]) -> str:
    """Render concise Markdown summary tables for benchmark report JSON."""
    host = report.get('host', {})
    versions = report.get('versions', {})
    lines = [
        '# AirSQL Local Engine Benchmark (#87)',
        '',
        f'- Host: `{host}`'
        if not isinstance(host, dict)
        else (
            f'- Host: `{host.get("os")} {host.get("kernel")} ({host.get("machine")})`, '
            f'CPUs={host.get("cpu_count")}, RAM={host.get("total_ram_mib")} MiB, '
            f'Python={host.get("python_version")}'
        ),
        f'- Versions: `{versions}`',
        '',
        '## Workloads',
    ]
    lines.extend(_format_workload_rows(report))
    lines.extend(_format_parity_rows(report))
    lines.extend(_format_spill_rows(report))
    lines.extend(
        _format_probe_section('Security Probes', report.get('security_probes'))
    )
    lines.extend(_format_probe_section('Cleanup Probes', report.get('cleanup_probes')))
    return '\n'.join(lines) + '\n'


def write_json_report(path: Path, report: Mapping[str, object]) -> None:
    """Write benchmark JSON report creating parent directories as needed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, indent=2, sort_keys=False) + '\n', encoding='utf-8'
    )


def emit_stdout(text: str) -> None:
    """Write text directly to stdout without print()."""
    sys.stdout.write(text)
