"""Hardened local-only DuckDB backend for bounded analytical reads."""

from __future__ import annotations

import importlib.util
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NoReturn, overload
from uuid import uuid4

from airsql import modes
from airsql._dataframe import (
    DataFrameType,
    polars_from_arrow,
    polars_from_rows,
    require_polars,
    validate_df_type,
)
from airsql._extras import optional_exception_types, require_module

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Sequence
    from types import TracebackType

    import pandas as pd
    import pyarrow as pa

    from airsql.modes import WriteMode
    from airsql.table import Table

__all__ = [
    'DEFAULT_DUCKDB_MAX_SPILL_MB',
    'DEFAULT_DUCKDB_MEMORY_LIMIT_MB',
    'DEFAULT_DUCKDB_THREADS',
    'DUCKDB_OS_HEADROOM_MAX_MIB',
    'DUCKDB_OS_HEADROOM_MIN_MIB',
    'DuckDBBackend',
    'DuckDBExecutionPolicy',
    'LocalFileSource',
    'SpillDirectoryGuard',
    'build_duckdb_connect_config',
    'build_duckdb_hardening_statements',
    'detect_available_os_memory_mb',
    'measure_directory_usage',
    'validate_approved_local_path',
    'validate_duckdb_os_headroom',
]

DUCKDB_OS_HEADROOM_MIN_MIB = 160
DUCKDB_OS_HEADROOM_MAX_MIB = 270
DEFAULT_DUCKDB_MEMORY_LIMIT_MB = 256
DEFAULT_DUCKDB_MAX_SPILL_MB = 512
DEFAULT_DUCKDB_THREADS = 2

_URI_SCHEME_RE = re.compile(r'^[A-Za-z][A-Za-z0-9+.-]*://')
_SAFE_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_GLOB_CHARS = frozenset({'*', '?', '[', ']'})
_ALLOWED_FILE_FORMATS = frozenset({'parquet', 'csv', 'json'})
_READER_BY_FORMAT: dict[str, str] = {
    'parquet': 'read_parquet',
    'csv': 'read_csv_auto',
    'json': 'read_json_auto',
}
_MIN_DESCRIBE_COLS = 2
_MAX_TABLE_PARTS = 2
_KIB_PER_MIB = 1024
_BYTES_PER_MIB = 1024 * 1024
_FETCH_CHUNK_SIZE = 1024
_ARROW_BATCH_SIZE = 1024


def _estimate_value_bytes(value: Any) -> int:  # noqa: ANN401
    """Estimate the recursive memory footprint in bytes of a single result value."""
    total = 0
    stack: list[object] = [value]
    seen: set[int] = set()
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            total += len(item.encode('utf-8'))
        elif isinstance(item, (bytes, bytearray, memoryview)):
            total += len(item)
        elif isinstance(item, Mapping):
            obj_id = id(item)
            if obj_id in seen:
                continue
            seen.add(obj_id)
            total += sys.getsizeof(item)
            stack.extend(item.keys())
            stack.extend(item.values())
        elif isinstance(item, (list, tuple, set, frozenset)):
            obj_id = id(item)
            if obj_id in seen:
                continue
            seen.add(obj_id)
            total += sys.getsizeof(item)
            stack.extend(item)
        else:
            total += sys.getsizeof(item)
    return total


def _estimate_row_bytes(row: tuple[Any, ...]) -> int:
    """Estimate the memory footprint in bytes of a single result row tuple."""
    return sum(_estimate_value_bytes(value) for value in row)


def _open_arrow_batch_reader(rel: Any) -> Any | None:  # noqa: ANN401
    for attr_name in ('to_arrow_reader', 'fetch_arrow_reader', 'fetch_record_batch'):
        method = getattr(rel, attr_name, None)
        if not callable(method):
            continue
        try:
            return method(_ARROW_BATCH_SIZE)
        except TypeError:
            return method()
    return None


def _iter_record_batches(reader: Any) -> Generator[Any]:  # noqa: ANN401
    if callable(getattr(reader, '__iter__', None)):
        yield from reader
        return
    read_next = getattr(reader, 'read_next_batch', None)
    if callable(read_next):
        while True:
            try:
                yield read_next()
            except StopIteration:
                break
        return
    raise TypeError(f'Unsupported Arrow batch reader: {type(reader).__name__}')


def _has_pyarrow() -> bool:
    """Return True if pyarrow can be located without crashing on import blockers."""
    try:
        return importlib.util.find_spec('pyarrow') is not None
    except (ImportError, ValueError):
        return False


def _load_duckdb() -> Any:  # noqa: ANN401
    """Import duckdb lazily so non-duckdb environments remain unaffected."""
    return require_module(
        'duckdb',
        extra='duckdb',
        package='duckdb',
        feature='DuckDB local execution backend',
    )


def _require_positive_int(value: int, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f'{field_name} must be a positive integer, got {value!r}')
    return value


def _reject_unsafe_raw_path(raw: str) -> None:
    if not raw or not raw.strip():
        raise PermissionError(f'Empty path rejected: {raw!r}')
    if '\x00' in raw:
        raise PermissionError(f'Null byte rejected in path: {raw!r}')
    if _URI_SCHEME_RE.match(raw.lstrip()):
        raise PermissionError(f'Remote or explicit URI scheme rejected: {raw!r}')
    if any(ch in raw for ch in _GLOB_CHARS):
        raise PermissionError(f'Glob metacharacter rejected in path: {raw!r}')


@dataclass(frozen=True, slots=True, kw_only=True)
class DuckDBExecutionPolicy:
    """Bounded local-only execution policy for DuckDBBackend (#87)."""

    allowed_directories: tuple[Path, ...]
    memory_limit_mb: int = DEFAULT_DUCKDB_MEMORY_LIMIT_MB
    max_spill_mb: int = DEFAULT_DUCKDB_MAX_SPILL_MB
    threads: int = DEFAULT_DUCKDB_THREADS
    spill_parent_dir: Path | None = None
    available_os_memory_mb: int | None = None
    max_rows: int | None = None
    max_bytes: int | None = None

    def __post_init__(self) -> None:
        if not self.allowed_directories:
            raise ValueError('allowed_directories must contain at least one directory')
        normalized_dirs: list[Path] = []
        for entry in self.allowed_directories:
            raw = os.fspath(entry)
            _reject_unsafe_raw_path(raw)
            normalized_dirs.append(Path(raw))
        object.__setattr__(self, 'allowed_directories', tuple(normalized_dirs))

        _require_positive_int(self.memory_limit_mb, 'memory_limit_mb')
        _require_positive_int(self.max_spill_mb, 'max_spill_mb')
        _require_positive_int(self.threads, 'threads')
        if self.spill_parent_dir is not None:
            raw_spill = os.fspath(self.spill_parent_dir)
            _reject_unsafe_raw_path(raw_spill)
            object.__setattr__(self, 'spill_parent_dir', Path(raw_spill))
        if self.available_os_memory_mb is not None:
            _require_positive_int(self.available_os_memory_mb, 'available_os_memory_mb')
        if self.max_rows is not None:
            _require_positive_int(self.max_rows, 'max_rows')
        if self.max_bytes is not None:
            _require_positive_int(self.max_bytes, 'max_bytes')

    def to_dict(self) -> dict[str, Any]:
        """Serialize policy settings into JSON-safe primitives."""
        return {
            'allowed_directories': [str(p) for p in self.allowed_directories],
            'memory_limit_mb': self.memory_limit_mb,
            'max_spill_mb': self.max_spill_mb,
            'threads': self.threads,
            'spill_parent_dir': (
                str(self.spill_parent_dir)
                if self.spill_parent_dir is not None
                else None
            ),
            'available_os_memory_mb': self.available_os_memory_mb,
            'max_rows': self.max_rows,
            'max_bytes': self.max_bytes,
            'os_headroom_min_mib': DUCKDB_OS_HEADROOM_MIN_MIB,
            'os_headroom_max_mib': DUCKDB_OS_HEADROOM_MAX_MIB,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class LocalFileSource:
    """Explicit local file view registered inside an isolated DuckDB session."""

    name: str
    paths: tuple[str, ...]
    file_format: Literal['parquet', 'csv', 'json'] = 'parquet'

    def __post_init__(self) -> None:
        if not _SAFE_IDENT_RE.fullmatch(self.name):
            raise ValueError(f'Unsafe LocalFileSource name: {self.name!r}')
        if not self.paths:
            raise ValueError(f'LocalFileSource {self.name!r} paths must not be empty')
        if self.file_format not in _ALLOWED_FILE_FORMATS:
            raise ValueError(
                f'Unsupported file_format {self.file_format!r}; '
                f'expected one of {sorted(_ALLOWED_FILE_FORMATS)}'
            )
        # Preserve raw string forms so URI schemes like gs:// are never collapsed by Path().
        raw_paths = tuple(os.fspath(p) for p in self.paths)
        object.__setattr__(self, 'paths', raw_paths)

    def to_dict(self) -> dict[str, Any]:
        """Serialize source declaration into JSON-safe primitives."""
        return {
            'name': self.name,
            'paths': list(self.paths),
            'file_format': self.file_format,
        }


def validate_approved_local_path(
    target: str | Path,
    allowed_directories: Sequence[str | Path],
) -> Path:
    """Reject URIs, null bytes, globs, and paths outside approved directories."""
    raw = os.fspath(target)
    _reject_unsafe_raw_path(raw)
    if not allowed_directories:
        raise PermissionError('No allowed_directories configured')

    resolved = Path(raw).resolve(strict=False)
    for root in allowed_directories:
        root_raw = os.fspath(root)
        _reject_unsafe_raw_path(root_raw)
        if resolved.is_relative_to(Path(root_raw).resolve(strict=False)):
            return resolved
    raise PermissionError(f'Path {resolved} is outside allowed_directories')


def _read_cgroup_v2_available_mb() -> int | None:
    try:
        max_raw = Path('/sys/fs/cgroup/memory.max').read_text(encoding='utf-8').strip()
        if not max_raw or max_raw == 'max':
            return None
        max_bytes = int(max_raw)
        current_raw = (
            Path('/sys/fs/cgroup/memory.current').read_text(encoding='utf-8').strip()
        )
        current_bytes = int(current_raw)
    except (OSError, ValueError):
        return None
    return max(0, (max_bytes - current_bytes) // _BYTES_PER_MIB)


def _read_proc_meminfo_available_mb() -> int | None:
    try:
        lines = Path('/proc/meminfo').read_text(encoding='utf-8').splitlines()
    except OSError:
        return None
    mem_total_mib: int | None = None
    for line in lines:
        parts = line.split()
        if len(parts) < _MIN_DESCRIBE_COLS:
            continue
        key = parts[0]
        if key not in {'MemAvailable:', 'MemTotal:'}:
            continue
        try:
            value_mib = int(parts[1]) // _KIB_PER_MIB
        except ValueError:
            continue
        if key == 'MemAvailable:':
            return value_mib
        mem_total_mib = value_mib
    return mem_total_mib


def detect_available_os_memory_mb() -> int | None:
    """Detect available OS memory in MiB from Linux cgroup v2, /proc/meminfo, or sysconf."""
    cgroup_mib = _read_cgroup_v2_available_mb()
    proc_mib = _read_proc_meminfo_available_mb()
    if cgroup_mib is not None and proc_mib is not None:
        return min(cgroup_mib, proc_mib)
    if cgroup_mib is not None:
        return cgroup_mib
    if proc_mib is not None:
        return proc_mib
    try:
        page_size = os.sysconf('SC_PAGE_SIZE')
        phys_pages = os.sysconf('SC_PHYS_PAGES')
    except (AttributeError, OSError, ValueError):
        return None
    if page_size <= 0 or phys_pages <= 0:
        return None
    return (page_size * phys_pages) // _BYTES_PER_MIB


def validate_duckdb_os_headroom(
    policy: DuckDBExecutionPolicy,
    *,
    detect_os_memory: bool = False,
) -> None:
    """Ensure available OS memory meets ADR #87 headroom above DuckDB limit."""
    available_mb = policy.available_os_memory_mb
    if available_mb is None:
        if not detect_os_memory:
            return
        available_mb = detect_available_os_memory_mb()
        if available_mb is None:
            raise ValueError(
                'Cannot determine available OS memory to verify ADR #87 '
                '+160-270 MiB headroom; set '
                'DuckDBExecutionPolicy.available_os_memory_mb explicitly'
            )
    min_required = policy.memory_limit_mb + DUCKDB_OS_HEADROOM_MIN_MIB
    if available_mb < min_required:
        raise ValueError(
            f'Insufficient OS memory ({available_mb} MiB) for '
            f'DuckDB memory_limit_mb={policy.memory_limit_mb}; ADR #87 requires '
            f'+{DUCKDB_OS_HEADROOM_MIN_MIB}-{DUCKDB_OS_HEADROOM_MAX_MIB} MiB '
            f'OS headroom (minimum {min_required} MiB)'
        )


def measure_directory_usage(path: Path) -> tuple[int, int]:
    """Return (file_count, total_bytes) inside path, tolerating transient deletes."""
    if not path.exists():
        return 0, 0
    file_count = 0
    total_bytes = 0
    for entry in path.rglob('*'):
        try:
            if entry.is_file():
                total_bytes += entry.stat().st_size
                file_count += 1
        except FileNotFoundError:
            continue
    return file_count, total_bytes


class SpillDirectoryGuard:
    """Context manager creating a writable spill dir and removing it on exit."""

    def __init__(
        self,
        parent_dir: Path | None = None,
        *,
        spill_dir: Path | None = None,
    ) -> None:
        if spill_dir is not None:
            self.spill_dir = Path(spill_dir)
        else:
            base = (
                Path(parent_dir)
                if parent_dir is not None
                else Path(tempfile.gettempdir())
            )
            self.spill_dir = base / f'airsql-duckdb-spill-{uuid4().hex}'

    def __enter__(self) -> SpillDirectoryGuard:
        self.spill_dir.mkdir(parents=True, exist_ok=True)
        probe = self.spill_dir / f'.airsql-write-probe-{uuid4().hex}'
        probe.touch()
        probe.unlink()
        return self

    def usage(self) -> tuple[int, int]:
        """Measure current (file_count, total_bytes) inside the spill directory."""
        return measure_directory_usage(self.spill_dir)

    def cleanup(self) -> tuple[int, int]:
        """Remove the spill directory and return remaining (file_count, total_bytes)."""
        if self.spill_dir.exists():
            shutil.rmtree(self.spill_dir)
        return measure_directory_usage(self.spill_dir)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.cleanup()


def _dedupe_resolved_dirs(paths: Sequence[str | Path]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for path in paths:
        item = str(Path(path).resolve(strict=False))
        if item not in seen:
            seen.add(item)
            ordered.append(item)
    return ordered


def _quote_sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _quote_duckdb_ident(ident: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(ident):
        raise ValueError(f'Unsafe DuckDB identifier: {ident!r}')
    return f'"{ident}"'


def _format_duckdb_table_ref(target: Table) -> str:
    raw = target.table_name
    if not raw or not raw.strip():
        raise ValueError(f'Invalid DuckDB table name: {raw!r}')
    parts = raw.split('.')
    if len(parts) > _MAX_TABLE_PARTS or any(not p or not p.strip() for p in parts):
        raise ValueError(f'Invalid DuckDB table name: {raw!r}')
    return '.'.join(_quote_duckdb_ident(part) for part in parts)


def _col_name(desc_item: object) -> str:
    name = getattr(desc_item, 'name', None)
    if isinstance(name, str):
        return name
    if isinstance(desc_item, (tuple, list)) and desc_item:
        return str(desc_item[0])
    return str(desc_item)


def _is_missing_catalog_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return (
        'does not exist' in msg
        or 'not found' in msg
        or ('catalog' in msg and 'exist' in msg)
    )


def build_duckdb_connect_config(
    policy: DuckDBExecutionPolicy,
    spill_dir: Path,
) -> dict[str, object]:
    """Build DuckDB connect(config=...) settings enforcing no implicit downloads."""
    return {
        'allow_community_extensions': False,
        'autoinstall_known_extensions': False,
        'autoload_known_extensions': False,
        'threads': policy.threads,
        'memory_limit': f'{policy.memory_limit_mb}MB',
        'temp_directory': str(spill_dir.resolve(strict=False)),
        'max_temp_directory_size': f'{policy.max_spill_mb}MB',
    }


def build_duckdb_hardening_statements(
    allowed_directories: Sequence[str | Path],
    spill_dir: Path,
) -> tuple[tuple[str, list[object]], ...]:
    """Return ordered DuckDB 2.0.1 lockdown statements (#87).

    DuckDB 2.0.1 rejects ``allowed_directories`` passed together with
    ``enable_external_access=False`` inside ``duckdb.connect(config=...)``.
    Apply ``allowed_directories`` first, then disable external access, then
    lock configuration.
    """
    dirs = _dedupe_resolved_dirs((*allowed_directories, spill_dir))
    return (
        ('SET allowed_directories = ?', [dirs]),
        ('SET enable_external_access = false', []),
        ('SET lock_configuration = true', []),
    )


class DuckDBBackend:
    """Hardened local-only DuckDB backend for bounded analytical reads."""

    dialect: Literal['postgres', 'bigquery', 'trino', 'duckdb'] = 'duckdb'

    def __init__(
        self,
        conn_id: str = 'duckdb_local',
        *,
        policy: DuckDBExecutionPolicy | None = None,
        file_sources: Sequence[LocalFileSource] = (),
    ) -> None:
        self.conn_id = conn_id
        self.policy = policy
        self.file_sources = tuple(file_sources)
        self.last_spill_stats: dict[str, int] | None = None

    def _require_policy(self) -> DuckDBExecutionPolicy:
        if self.policy is None:
            raise ValueError('DuckDBBackend requires an explicit DuckDBExecutionPolicy')
        return self.policy

    def _validate_file_sources(
        self,
        policy: DuckDBExecutionPolicy,
    ) -> list[tuple[LocalFileSource, list[Path]]]:
        seen_names: set[str] = set()
        resolved_sources: list[tuple[LocalFileSource, list[Path]]] = []
        total_bytes = 0

        for source in self.file_sources:
            if source.name in seen_names:
                raise ValueError(f'Duplicate LocalFileSource name: {source.name!r}')
            seen_names.add(source.name)

            source_paths: list[Path] = []
            for raw_path in source.paths:
                resolved = validate_approved_local_path(
                    raw_path, policy.allowed_directories
                )
                if not resolved.exists():
                    raise FileNotFoundError(f'Local file source not found: {resolved}')
                if not resolved.is_file():
                    raise ValueError(
                        f'Local file source must be a regular file: {resolved}'
                    )
                total_bytes += resolved.stat().st_size
                source_paths.append(resolved)
            resolved_sources.append((source, source_paths))

        if policy.max_bytes is not None and total_bytes > policy.max_bytes:
            raise ValueError(
                f'Local file sources exceed policy.max_bytes '
                f'({total_bytes} > {policy.max_bytes})'
            )
        return resolved_sources

    def _open_locked_connection(
        self,
        spill_guard: SpillDirectoryGuard,
    ) -> Any:  # noqa: ANN401
        policy = self._require_policy()
        validate_duckdb_os_headroom(policy, detect_os_memory=True)
        resolved_sources = self._validate_file_sources(policy)

        duckdb = _load_duckdb()
        config = build_duckdb_connect_config(policy, spill_guard.spill_dir)
        con = duckdb.connect(':memory:', config=config)
        try:
            for sql, params in build_duckdb_hardening_statements(
                policy.allowed_directories, spill_guard.spill_dir
            ):
                if params:
                    con.execute(sql, params)
                else:
                    con.execute(sql)

            for source, paths in resolved_sources:
                reader = _READER_BY_FORMAT[source.file_format]
                paths_sql = ', '.join(_quote_sql_literal(str(p)) for p in paths)
                view_name = _quote_duckdb_ident(source.name)
                con.execute(
                    f'CREATE VIEW {view_name} AS SELECT * FROM {reader}([{paths_sql}])'  # noqa: S608
                )
        except BaseException:
            close_fn = getattr(con, 'close', None)
            if callable(close_fn):
                close_fn()
            raise
        return con

    @contextmanager
    def _execution_session(self) -> Generator[Any]:
        policy = self._require_policy()
        validate_duckdb_os_headroom(policy, detect_os_memory=True)
        self._validate_file_sources(policy)

        with SpillDirectoryGuard(policy.spill_parent_dir) as guard:
            con = self._open_locked_connection(guard)
            peak_spill_bytes = 0
            try:
                yield con
            finally:
                try:
                    _, peak_spill_bytes = guard.usage()
                finally:
                    try:
                        close_fn = getattr(con, 'close', None)
                        if callable(close_fn):
                            close_fn()
                    finally:
                        residual_files, residual_bytes = guard.cleanup()
                        self.last_spill_stats = {
                            'peak_spill_bytes': peak_spill_bytes,
                            'residual_spill_files': residual_files,
                            'residual_spill_bytes': residual_bytes,
                        }

    def _enforce_row_limit(self, row_count: int) -> None:
        policy = self._require_policy()
        if policy.max_rows is not None and row_count > policy.max_rows:
            raise ValueError(
                f'Query returned {row_count} rows, exceeding '
                f'policy.max_rows={policy.max_rows}'
            )

    def _enforce_result_byte_limit(self, total_bytes: int) -> None:
        policy = self._require_policy()
        if policy.max_bytes is not None and total_bytes > policy.max_bytes:
            raise ValueError(
                f'Query result size ({total_bytes} bytes) exceeds '
                f'policy.max_bytes={policy.max_bytes}'
            )

    def _fetch_chunks(
        self,
        fetchmany: Callable[[int], Sequence[Sequence[Any]]],
        policy: DuckDBExecutionPolicy,
    ) -> list[tuple[Any, ...]]:
        rows: list[tuple[Any, ...]] = []
        total_bytes = 0
        while True:
            chunk_size = _FETCH_CHUNK_SIZE
            if policy.max_rows is not None:
                chunk_size = min(
                    _FETCH_CHUNK_SIZE, max(1, policy.max_rows - len(rows) + 1)
                )
            chunk = fetchmany(chunk_size)
            if not chunk:
                break
            for raw_row in chunk:
                row_tuple = tuple(raw_row)
                rows.append(row_tuple)
                self._enforce_row_limit(len(rows))
                if policy.max_bytes is not None:
                    total_bytes += _estimate_row_bytes(row_tuple)
                    self._enforce_result_byte_limit(total_bytes)
        return rows

    def _fetch_bounded_rows(self, cur: Any) -> list[tuple[Any, ...]]:  # noqa: ANN401
        policy = self._require_policy()
        if policy.max_rows is None and policy.max_bytes is None:
            return [tuple(r) for r in cur.fetchall()]
        fetchmany = getattr(cur, 'fetchmany', None)
        if not callable(fetchmany):
            rows = [tuple(r) for r in cur.fetchall()]
            self._enforce_row_limit(len(rows))
            if policy.max_bytes is not None:
                self._enforce_result_byte_limit(
                    sum(_estimate_row_bytes(r) for r in rows)
                )
            return rows
        return self._fetch_chunks(fetchmany, policy)

    @staticmethod
    def _execute(
        con: Any,  # noqa: ANN401
        sql: str,
        params: Mapping[str, Any] | None = None,
    ) -> Any:  # noqa: ANN401
        if params:
            return con.execute(sql, dict(params))
        return con.execute(sql)

    def read_records(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        as_dict: bool = True,
    ) -> list[dict[str, Any]] | list[tuple[Any, ...]]:
        """Execute a bounded local DuckDB query and return rows as dicts or tuples."""
        with self._execution_session() as con:
            cur = self._execute(con, sql, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return []
            rows = self._fetch_bounded_rows(cur)
            if not as_dict:
                return rows
            cols = [_col_name(item) for item in desc]
            return [dict(zip(cols, row, strict=True)) for row in rows]

    def read_scalar(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> object:
        """Execute a bounded local DuckDB query and return the first scalar value."""
        with self._execution_session() as con:
            cur = self._execute(con, sql, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return None
            policy = self._require_policy()
            if policy.max_rows is not None or policy.max_bytes is not None:
                rows = self._fetch_bounded_rows(cur)
                return rows[0][0] if rows else None
            row = cur.fetchone()
            return row[0] if row else None

    @staticmethod
    def _execute_arrow_relation(
        con: Any,  # noqa: ANN401
        sql: str,
        params: Mapping[str, Any] | None = None,
    ) -> Any:  # noqa: ANN401
        sql_fn = getattr(con, 'sql', None)
        if callable(sql_fn):
            if params:
                return sql_fn(sql, params=dict(params))
            return sql_fn(sql)
        return DuckDBBackend._execute(con, sql, params)

    def _collect_arrow_batches(self, reader: Any, pa: Any) -> pa.Table:  # noqa: ANN401
        batches: list[Any] = []
        total_rows = 0
        total_bytes = 0
        close_fn = getattr(reader, 'close', None)
        try:
            for batch in _iter_record_batches(reader):
                total_rows += int(batch.num_rows)
                total_bytes += int(batch.nbytes)
                self._enforce_row_limit(total_rows)
                self._enforce_result_byte_limit(total_bytes)
                batches.append(batch)
        finally:
            if callable(close_fn):
                close_fn()
        return pa.Table.from_batches(batches, schema=getattr(reader, 'schema', None))

    def read_arrow(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> pa.Table:
        """Execute a bounded local DuckDB query and return a PyArrow Table."""
        pa = require_module(
            'pyarrow', extra='dataframe', feature='DuckDBBackend.read_arrow'
        )
        with self._execution_session() as con:
            rel = self._execute_arrow_relation(con, sql, params)
            if rel is None:
                return pa.table({})
            reader = _open_arrow_batch_reader(rel)
            if reader is not None:
                return self._collect_arrow_batches(reader, pa)
            fetch_arrow = getattr(rel, 'fetch_arrow_table', None)
            table = fetch_arrow() if callable(fetch_arrow) else rel.to_arrow_table()
            self._enforce_row_limit(int(table.num_rows))
            self._enforce_result_byte_limit(int(table.nbytes))
            return table

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: Literal['pandas'] = 'pandas',
    ) -> pd.DataFrame: ...

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: Literal['polars'],
    ) -> Any: ...  # noqa: ANN401

    @overload
    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: DataFrameType = 'pandas',
    ) -> Any: ...  # noqa: ANN401

    def read_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
        df_type: DataFrameType = 'pandas',
    ) -> Any:
        """Execute a bounded local DuckDB query and return a DataFrame."""
        validated = validate_df_type(df_type)
        if validated == 'polars':
            return self._read_polars_dataframe(sql, params=params)
        pd = require_module(
            'pandas', extra='dataframe', feature='DuckDBBackend.read_dataframe'
        )
        with self._execution_session() as con:
            cur = self._execute(con, sql, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return pd.DataFrame()
            cols = [_col_name(item) for item in desc]
            rows = self._fetch_bounded_rows(cur)
        return pd.DataFrame(rows, columns=cols)

    def _read_polars_dataframe(
        self,
        sql: str,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> Any:  # noqa: ANN401
        pl = require_polars(feature='DuckDBBackend.read_dataframe')
        if _has_pyarrow():
            arrow_table = self.read_arrow(sql, params=params)
            return polars_from_arrow(
                arrow_table, feature='DuckDBBackend.read_dataframe'
            )
        with self._execution_session() as con:
            cur = self._execute(con, sql, params)
            desc = getattr(cur, 'description', None)
            if not desc:
                return pl.DataFrame()
            cols = [_col_name(item) for item in desc]
            rows = self._fetch_bounded_rows(cur)
        return polars_from_rows(rows, cols, feature='DuckDBBackend.read_dataframe')

    def table_exists(self, table: Table) -> bool:
        """Return True if the view or table exists inside the isolated DuckDB session."""
        ref = _format_duckdb_table_ref(table)
        duckdb_excs = optional_exception_types(('duckdb', 'CatalogException'))
        caught = (*duckdb_excs, RuntimeError, LookupError, ValueError)
        try:
            with self._execution_session() as con:
                con.execute(f'SELECT 1 FROM {ref} WHERE 1 = 0')  # noqa: S608
                return True
        except caught as exc:
            if _is_missing_catalog_error(exc):
                return False
            raise

    def get_table_schema(self, target: Table) -> dict[str, str]:
        """Return an ordered mapping of column name to DuckDB type for target."""
        ref = _format_duckdb_table_ref(target)
        with self._execution_session() as con:
            cur = con.execute(f'DESCRIBE {ref}')
            rows = cur.fetchall()
        return {
            str(row[0]): str(row[1]) for row in rows if len(row) >= _MIN_DESCRIBE_COLS
        }

    @staticmethod
    def _fail_read_only(mode: WriteMode, method_name: str) -> NoReturn:
        match mode:
            case modes.SCD2():
                raise ValueError(
                    "Write mode 'scd2' is not supported by DuckDBBackend "
                    '(DuckDBBackend is read-only for bounded local queries; '
                    'use PostgresBackend or BigQueryBackend for declarative SCD Type 2 materialization)'
                )
            case _:
                raise ValueError(
                    'DuckDBBackend is read-only for bounded local queries; '
                    f'{method_name} is not supported'
                )

    def execute_sql_to_table(
        self,
        sql: str,
        target: Table,
        mode: WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        params: Mapping[str, Any] | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> modes.OperationSummary:
        """Fail closed: DuckDBBackend does not support table materialization."""
        _ = (sql, target, dry_run, timestamp_column, params, on_table_created)
        self._fail_read_only(mode, 'execute_sql_to_table')

    def write_dataframe(
        self,
        df: pd.DataFrame,
        target: Table,
        mode: WriteMode,
        *,
        dry_run: bool = False,
        timestamp_column: str | None = None,
        on_table_created: Callable[[], None] | None = None,
    ) -> modes.OperationSummary:
        """Fail closed: DuckDBBackend does not support writing DataFrames."""
        _ = (df, target, dry_run, timestamp_column, on_table_created)
        self._fail_read_only(mode, 'write_dataframe')

    def execute_ddl(
        self,
        sql: str,
        *,
        dry_run: bool = False,
        params: Mapping[str, Any] | None = None,
    ) -> modes.OperationSummary:
        """Fail closed: DuckDBBackend does not support DDL execution."""
        _ = (sql, dry_run, params)
        raise ValueError(
            'DuckDBBackend is read-only for bounded local queries; '
            'execute_ddl is not supported'
        )

    def drop_table(self, target: Table) -> None:
        """Fail closed: DuckDBBackend does not support dropping tables."""
        _ = target
        raise ValueError(
            'DuckDBBackend is read-only for bounded local queries; '
            'drop_table is not supported'
        )
