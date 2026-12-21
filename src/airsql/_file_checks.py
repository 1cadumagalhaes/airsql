"""Hardened DataFusion file-check execution helpers for AirSQL (#49, #71).

This module avoids eager top-level imports of ``datafusion``, ``pyarrow``,
``pandas``, and ``airflow.providers.common.sql.datafusion`` so minimal core
environments and DAG parsing stay lightweight. DataFusion is loaded lazily via
:func:`airsql._extras.require_module` only when :func:`execute_file_check` runs.
"""

from __future__ import annotations

import inspect
import math
import os
import re
import shutil
import tempfile
import threading
import warnings
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from airflow.sdk import ObjectStoragePath

from airsql._extras import require_module
from airsql.storage import (
    StoragePathLike,
    normalize_scheme,
    open_read,
    parse_storage_path,
)

if TYPE_CHECKING:
    from types import TracebackType

__all__ = [
    'DATAFUSION_OS_HEADROOM_MAX_MIB',
    'DATAFUSION_OS_HEADROOM_MIN_MIB',
    'DEFAULT_DATAFUSION_MAX_SPILL_MB',
    'DEFAULT_DATAFUSION_MEMORY_LIMIT_MB',
    'DEFAULT_DATAFUSION_THREADS',
    'DEFAULT_SPILL_POLL_INTERVAL_SECONDS',
    'BulkMaterializationError',
    'FileCheckExecutionStats',
    'FileCheckPolicy',
    'FileCheckSource',
    'SpillCapExceeded',
    'SpillCapExceededError',
    'SpillDirectoryGuard',
    'detect_available_os_memory_mb',
    'execute_file_check',
    'is_truthy_check_value',
    'measure_directory_usage',
    'resolve_file_check_policy',
    'validate_approved_path',
    'validate_datafusion_os_headroom',
    'validate_file_sources',
]

DATAFUSION_OS_HEADROOM_MIN_MIB = 160
DATAFUSION_OS_HEADROOM_MAX_MIB = 270
DEFAULT_DATAFUSION_MEMORY_LIMIT_MB = 256
DEFAULT_DATAFUSION_MAX_SPILL_MB = 512
DEFAULT_DATAFUSION_THREADS = 2
DEFAULT_SPILL_POLL_INTERVAL_SECONDS = 0.025

type FileCheckFormat = Literal['parquet', 'csv', 'json', 'avro']

_URI_SCHEME_RE = re.compile(r'^[A-Za-z][A-Za-z0-9+.-]*://')
_SAFE_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_GLOB_CHARS = frozenset({'*', '?', '[', ']'})
_ALLOWED_FILE_FORMATS = frozenset({'parquet', 'csv', 'json', 'avro'})
_REMOTE_SCHEMES = frozenset({
    'gs',
    'gcs',
    's3',
    's3a',
    'abfs',
    'abfss',
    'az',
    'wasb',
    'wasbs',
    'memory',
})
_COMMON_SQL_STORAGE_ATTR: dict[str, str] = {
    'gs': 'GCS',
    'gcs': 'GCS',
    's3': 'S3',
    's3a': 'S3',
    'abfs': 'AZURE',
    'abfss': 'AZURE',
    'az': 'AZURE',
    'wasb': 'AZURE',
    'wasbs': 'AZURE',
}
_SUFFIX_TO_FORMAT: dict[str, FileCheckFormat] = {
    '.parquet': 'parquet',
    '.pq': 'parquet',
    '.csv': 'csv',
    '.json': 'json',
    '.jsonl': 'json',
    '.ndjson': 'json',
    '.avro': 'avro',
}
_KIB_PER_MIB = 1024
_BYTES_PER_MIB = 1024 * 1024
_MIN_MEMINFO_PARTS = 2
_STAGE_CHUNK_SIZE = 1024 * 1024
_RESULT_ROW_PROBE_LIMIT = 2


class SpillCapExceededError(RuntimeError):
    """Raised when DataFusion spill/staging usage exceeds the configured cap."""

    def __init__(
        self,
        *,
        observed_bytes: int,
        cap_bytes: int,
        spill_dir: Path,
    ) -> None:
        self.observed_bytes = observed_bytes
        self.cap_bytes = cap_bytes
        self.spill_dir = spill_dir
        super().__init__(
            f'DataFusion spill directory cap exceeded in {spill_dir}: '
            f'observed {observed_bytes} bytes > cap {cap_bytes} bytes'
        )


SpillCapExceeded = SpillCapExceededError


class BulkMaterializationError(ValueError):
    """Raised when a file check attempts unsupported bulk materialization."""


def _require_positive_int(value: int, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f'{field_name} must be a positive integer, got {value!r}')
    return value


def _require_positive_finite_float(value: float, field_name: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(
            f'{field_name} must be a positive finite number, got {value!r}'
        )
    return float(value)


def _reject_unsafe_chars(raw: str) -> None:
    if '\x00' in raw:
        raise PermissionError(f'Null byte rejected in path: {raw!r}')
    if any(ch in raw for ch in _GLOB_CHARS):
        raise PermissionError(f'Glob metacharacter rejected in path: {raw!r}')


def _reject_unsafe_raw_path(raw: str) -> None:
    if not raw or not raw.strip():
        raise PermissionError(f'Empty path rejected: {raw!r}')
    _reject_unsafe_chars(raw)
    if _URI_SCHEME_RE.match(raw.lstrip()):
        raise PermissionError(f'Remote or explicit URI scheme rejected: {raw!r}')


def _normalize_allowed_dirs(
    allowed_directories: Sequence[str | Path] | None,
) -> tuple[Path, ...]:
    if not allowed_directories:
        return ()
    normalized: list[Path] = []
    for entry in allowed_directories:
        raw = os.fspath(entry)
        _reject_unsafe_raw_path(raw)
        normalized.append(Path(raw))
    return tuple(normalized)


def validate_approved_path(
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
        if len(parts) < _MIN_MEMINFO_PARTS:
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
    """Detect available OS memory in MiB from cgroup v2, /proc/meminfo, or sysconf."""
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
    """Context manager creating a writable spill directory and removing it on exit."""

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
            self.spill_dir = base / f'airsql-datafusion-spill-{uuid4().hex}'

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


class _SpillDirectoryMonitor:
    """Background daemon monitor enforcing a byte cap on a spill directory."""

    def __init__(
        self,
        spill_guard: SpillDirectoryGuard,
        *,
        cap_bytes: int,
        poll_interval_seconds: float,
    ) -> None:
        self._spill_guard = spill_guard
        self._cap_bytes = cap_bytes
        self._poll_interval_seconds = poll_interval_seconds
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._peak_files = 0
        self._peak_bytes = 0
        self._exceeded_bytes: int | None = None

    @property
    def peak_files(self) -> int:
        with self._lock:
            return self._peak_files

    @property
    def peak_bytes(self) -> int:
        with self._lock:
            return self._peak_bytes

    def sample(self) -> tuple[int, int]:
        file_count, total_bytes = self._spill_guard.usage()
        with self._lock:
            self._peak_files = max(self._peak_files, file_count)
            self._peak_bytes = max(self._peak_bytes, total_bytes)
            if total_bytes > self._cap_bytes:
                if self._exceeded_bytes is None:
                    self._exceeded_bytes = total_bytes
                else:
                    self._exceeded_bytes = max(self._exceeded_bytes, total_bytes)
        return file_count, total_bytes

    def check_exceeded(self) -> None:
        with self._lock:
            observed = self._exceeded_bytes
        if observed is not None:
            raise SpillCapExceededError(
                observed_bytes=observed,
                cap_bytes=self._cap_bytes,
                spill_dir=self._spill_guard.spill_dir,
            )

    def _run(self) -> None:
        while not self._stop_event.wait(self._poll_interval_seconds):
            self.sample()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop_event.clear()
        self.sample()
        self._thread = threading.Thread(
            target=self._run,
            name='airsql-datafusion-spill-monitor',
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        thread = self._thread
        self._thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=max(1.0, self._poll_interval_seconds * 4))
        self.sample()


@dataclass(frozen=True, slots=True)
class FileCheckSource:
    """File or object-storage source declaration for DataFusion ``@sql.check``."""

    path: StoragePathLike
    file_format: FileCheckFormat | None = None
    conn_id: str | None = None
    options: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if (
            self.file_format is not None
            and self.file_format not in _ALLOWED_FILE_FORMATS
        ):
            raise ValueError(
                f'Unsupported file_format {self.file_format!r}; '
                f'expected one of {sorted(_ALLOWED_FILE_FORMATS)}'
            )
        if not isinstance(self.options, Mapping):
            raise TypeError(
                f'options must be a mapping, got {type(self.options).__name__}'
            )
        object.__setattr__(self, 'options', dict(self.options))


@dataclass(frozen=True, slots=True, kw_only=True)
class FileCheckPolicy:
    """Bounded execution policy for DataFusion-backed file checks (#49, #71, #87)."""

    allowed_directories: tuple[Path, ...] = ()
    memory_limit_mb: int = DEFAULT_DATAFUSION_MEMORY_LIMIT_MB
    max_spill_mb: int = DEFAULT_DATAFUSION_MAX_SPILL_MB
    threads: int = DEFAULT_DATAFUSION_THREADS
    spill_parent_dir: Path | None = None
    spill_poll_interval_seconds: float = DEFAULT_SPILL_POLL_INTERVAL_SECONDS
    available_os_memory_mb: int | None = None
    enforce_os_headroom: bool = True
    allow_remote_object_stores: bool = True
    parquet_pruning: bool = True
    strict_single_column: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            'allowed_directories',
            _normalize_allowed_dirs(self.allowed_directories),
        )
        _require_positive_int(self.memory_limit_mb, 'memory_limit_mb')
        _require_positive_int(self.max_spill_mb, 'max_spill_mb')
        _require_positive_int(self.threads, 'threads')
        poll = _require_positive_finite_float(
            self.spill_poll_interval_seconds,
            'spill_poll_interval_seconds',
        )
        object.__setattr__(self, 'spill_poll_interval_seconds', poll)
        if self.spill_parent_dir is not None:
            raw_spill = os.fspath(self.spill_parent_dir)
            _reject_unsafe_raw_path(raw_spill)
            object.__setattr__(self, 'spill_parent_dir', Path(raw_spill))
        if self.available_os_memory_mb is not None:
            _require_positive_int(self.available_os_memory_mb, 'available_os_memory_mb')


@dataclass(frozen=True, slots=True)
class FileCheckExecutionStats:
    """Telemetry captured for a single DataFusion file-check execution."""

    engine: Literal['datafusion'] = 'datafusion'
    common_sql_integration: bool = False
    registered_sources: tuple[str, ...] = ()
    peak_spill_files: int = 0
    peak_spill_bytes: int = 0
    residual_spill_files: int = 0
    residual_spill_bytes: int = 0
    row_count_observed: int = 0


def validate_datafusion_os_headroom(
    policy: FileCheckPolicy,
    *,
    detect_os_memory: bool = True,
) -> int | None:
    """Validate available OS memory against ADR #87 +160-270 MiB headroom."""
    available_mb = policy.available_os_memory_mb
    if available_mb is None:
        if not detect_os_memory:
            return None
        available_mb = detect_available_os_memory_mb()
        if available_mb is None:
            return None

    min_required = policy.memory_limit_mb + DATAFUSION_OS_HEADROOM_MIN_MIB
    recommended = policy.memory_limit_mb + DATAFUSION_OS_HEADROOM_MAX_MIB
    if available_mb < min_required:
        msg = (
            f'Insufficient OS memory ({available_mb} MiB) for DataFusion '
            f'memory_limit_mb={policy.memory_limit_mb}; ADR #87 requires '
            f'+{DATAFUSION_OS_HEADROOM_MIN_MIB}-{DATAFUSION_OS_HEADROOM_MAX_MIB} MiB '
            f'OS headroom (minimum {min_required} MiB).'
        )
        if policy.enforce_os_headroom:
            raise ValueError(msg)
        warnings.warn(msg, ResourceWarning, stacklevel=2)
    elif available_mb < recommended:
        warnings.warn(
            f'Tight OS memory ({available_mb} MiB) for DataFusion '
            f'memory_limit_mb={policy.memory_limit_mb}; ADR #87 recommends '
            f'+{DATAFUSION_OS_HEADROOM_MIN_MIB}-{DATAFUSION_OS_HEADROOM_MAX_MIB} MiB '
            f'OS headroom (recommended {recommended} MiB).',
            ResourceWarning,
            stacklevel=2,
        )
    return available_mb


def _coerce_file_source(key: str, value: object) -> FileCheckSource:
    if isinstance(value, FileCheckSource):
        return value
    if isinstance(value, (ObjectStoragePath, str, Path)):
        return FileCheckSource(path=value)
    from airsql.table import Table  # noqa: PLC0415

    if isinstance(value, Table):
        raise TypeError(
            f'file_sources[{key!r}] received a Table instance; '
            'pass database Table objects via sources= instead.'
        )
    raise TypeError(
        f'file_sources[{key!r}] must be a FileCheckSource, ObjectStoragePath, '
        f'str, or Path, got {type(value).__name__}'
    )


def validate_file_sources(
    file_sources: Mapping[str, Any] | None,
) -> tuple[tuple[str, FileCheckSource], ...]:
    """Validate file source names and types without triggering filesystem I/O."""
    if file_sources is None:
        return ()
    if not isinstance(file_sources, Mapping):
        raise TypeError(
            f'file_sources must be a mapping, got {type(file_sources).__name__}'
        )
    if not file_sources:
        raise ValueError('file_sources must not be empty')
    validated: list[tuple[str, FileCheckSource]] = []
    for name, raw_source in file_sources.items():
        if not isinstance(name, str) or not _SAFE_IDENT_RE.fullmatch(name):
            raise ValueError(f'Unsafe file_sources identifier: {name!r}')
        validated.append((name, _coerce_file_source(name, raw_source)))
    return tuple(validated)


def resolve_file_check_policy(
    policy: FileCheckPolicy | None,
    allowed_directories: Sequence[str | Path] | None,
) -> FileCheckPolicy:
    """Merge an optional policy and standalone ``allowed_directories`` safely."""
    if (
        policy is not None
        and policy.allowed_directories
        and allowed_directories is not None
    ):
        raise ValueError(
            'Specify allowed_directories either on policy or as a standalone '
            'argument, not both.'
        )
    if policy is None:
        return FileCheckPolicy(
            allowed_directories=_normalize_allowed_dirs(allowed_directories)
        )
    if allowed_directories is not None and not policy.allowed_directories:
        return replace(
            policy,
            allowed_directories=_normalize_allowed_dirs(allowed_directories),
        )
    return policy


def _infer_file_format(
    path_text: str,
    explicit_format: FileCheckFormat | None,
    *,
    is_local: bool,
) -> FileCheckFormat:
    if explicit_format is not None:
        return explicit_format
    clean = path_text.rstrip('/') if path_text.endswith('/') else path_text
    suffix = Path(clean).suffix.lower()
    inferred = _SUFFIX_TO_FORMAT.get(suffix)
    if inferred is not None:
        return inferred
    if is_local and Path(path_text).is_dir():
        return 'parquet'
    if not is_local and path_text.endswith('/'):
        return 'parquet'
    raise ValueError(
        f'Cannot infer file format for {path_text!r}; pass file_format= explicitly.'
    )


def _extract_local_uri_path(raw_uri: str) -> str:
    parsed = urlsplit(raw_uri)
    if parsed.netloc:
        raise PermissionError(
            f'Non-empty host/netloc rejected in file:// URI: {raw_uri!r}'
        )
    local_path = unquote(parsed.path)
    _reject_unsafe_chars(local_path)
    return local_path


def _register_on_context(
    ctx: Any,  # noqa: ANN401
    *,
    name: str,
    target: str,
    file_format: FileCheckFormat,
    policy: FileCheckPolicy,
    options: Mapping[str, Any],
) -> None:
    kwargs = dict(options)
    if file_format == 'parquet':
        kwargs.setdefault('parquet_pruning', policy.parquet_pruning)
        ctx.register_parquet(name, target, **kwargs)
    elif file_format == 'csv':
        ctx.register_csv(name, target, **kwargs)
    elif file_format == 'json':
        ctx.register_json(name, target, **kwargs)
    elif file_format == 'avro':
        ctx.register_avro(name, target, **kwargs)
    else:
        raise ValueError(f'Unsupported DataFusion file format: {file_format!r}')


def _try_register_common_sql_store(
    ctx: Any,  # noqa: ANN401
    *,
    scheme: str,
    uri: str,
    conn_id: str | None,
) -> str | None:
    storage_attr = _COMMON_SQL_STORAGE_ATTR.get(scheme)
    if storage_attr is None:
        return None
    try:
        from airflow.providers.common.sql.config import StorageType  # noqa: PLC0415
        from airflow.providers.common.sql.datafusion.engine import (  # noqa: PLC0415
            DataFusionEngine,
        )
        from airflow.providers.common.sql.datafusion.object_storage_provider import (  # noqa: PLC0415
            get_object_storage_provider,
        )

        storage_type = getattr(StorageType, storage_attr)
        provider = get_object_storage_provider(storage_type)
        conn_cfg = (
            object.__new__(DataFusionEngine)._get_connection_config(
                conn_id, storage_type
            )
            if conn_id
            else None
        )
        object_store = provider.create_object_store(uri, connection_config=conn_cfg)
        canonical_uri = str(provider.normalize_uri(uri))
        ctx.register_object_store(
            schema=provider.get_scheme(),
            store=object_store,
            host=urlsplit(canonical_uri).netloc,
        )
    except (ImportError, AttributeError, ValueError):
        return None
    return canonical_uri


def _stage_remote_source(
    *,
    name: str,
    src_path: StoragePathLike,
    conn_id: str | None,
    file_format: FileCheckFormat,
    spill_guard: SpillDirectoryGuard,
    monitor: _SpillDirectoryMonitor,
) -> Path:
    staged_dir = spill_guard.spill_dir / '_staged_sources'
    staged_dir.mkdir(parents=True, exist_ok=True)
    staged_path = staged_dir / f'{name}.{file_format}'
    with open_read(src_path, conn_id=conn_id) as reader, staged_path.open('wb') as out:
        while chunk := reader.read(_STAGE_CHUNK_SIZE):
            out.write(chunk)
            out.flush()
            monitor.sample()
            monitor.check_exceeded()
    return staged_path


def _register_local_source(
    ctx: Any,  # noqa: ANN401
    *,
    name: str,
    src: FileCheckSource,
    local_target: str,
    policy: FileCheckPolicy,
) -> None:
    resolved = validate_approved_path(local_target, policy.allowed_directories)
    file_format = _infer_file_format(str(resolved), src.file_format, is_local=True)
    _register_on_context(
        ctx,
        name=name,
        target=str(resolved),
        file_format=file_format,
        policy=policy,
        options=src.options,
    )


def _register_remote_source(
    ctx: Any,  # noqa: ANN401
    *,
    name: str,
    src: FileCheckSource,
    parsed_path: ObjectStoragePath,
    eff_conn_id: str | None,
    policy: FileCheckPolicy,
    spill_guard: SpillDirectoryGuard,
    monitor: _SpillDirectoryMonitor,
) -> bool:
    scheme = normalize_scheme(parsed_path)
    if not policy.allow_remote_object_stores:
        raise PermissionError(
            f'Remote object store access disabled by policy for {name!r} ({scheme}://)'
        )
    raw_uri = src.path if isinstance(src.path, str) else parsed_path.as_uri()
    _reject_unsafe_chars(raw_uri)
    canonical_uri = parsed_path.as_uri()
    _reject_unsafe_chars(canonical_uri)
    file_format = _infer_file_format(
        urlsplit(canonical_uri).path, src.file_format, is_local=False
    )

    registered_uri = _try_register_common_sql_store(
        ctx,
        scheme=scheme,
        uri=canonical_uri,
        conn_id=eff_conn_id,
    )
    if registered_uri is not None:
        _register_on_context(
            ctx,
            name=name,
            target=registered_uri,
            file_format=file_format,
            policy=policy,
            options=src.options,
        )
        return True

    staged_path = _stage_remote_source(
        name=name,
        src_path=src.path,
        conn_id=eff_conn_id,
        file_format=file_format,
        spill_guard=spill_guard,
        monitor=monitor,
    )
    _register_on_context(
        ctx,
        name=name,
        target=str(staged_path),
        file_format=file_format,
        policy=policy,
        options=src.options,
    )
    return False


def _register_source(
    ctx: Any,  # noqa: ANN401
    *,
    name: str,
    src: FileCheckSource,
    policy: FileCheckPolicy,
    storage_conn_id: str | None,
    spill_guard: SpillDirectoryGuard,
    monitor: _SpillDirectoryMonitor,
) -> bool:
    if isinstance(src.path, str):
        _reject_unsafe_chars(src.path)
        if src.path.lstrip().lower().startswith('file://'):
            local_path = _extract_local_uri_path(src.path.lstrip())
            _register_local_source(
                ctx, name=name, src=src, local_target=local_path, policy=policy
            )
            return False

    parsed_path, embedded_conn = parse_storage_path(src.path)
    scheme = normalize_scheme(parsed_path)
    if scheme == 'file':
        if isinstance(src.path, ObjectStoragePath):
            _reject_unsafe_chars(src.path.as_uri())
            local_target = _extract_local_uri_path(src.path.as_uri())
        else:
            local_target = os.fspath(src.path)
        _register_local_source(
            ctx, name=name, src=src, local_target=local_target, policy=policy
        )
        return False

    if scheme not in _REMOTE_SCHEMES:
        raise PermissionError(f'Unsupported storage scheme {scheme!r} for {name!r}')

    eff_conn_id = src.conn_id or embedded_conn or storage_conn_id
    return _register_remote_source(
        ctx,
        name=name,
        src=src,
        parsed_path=parsed_path,
        eff_conn_id=eff_conn_id,
        policy=policy,
        spill_guard=spill_guard,
        monitor=monitor,
    )


def _execute_bounded_sql(
    ctx: Any,  # noqa: ANN401
    *,
    sql: str,
    sql_options: Any,  # noqa: ANN401
    query_params: Mapping[str, Any] | None,
) -> list[tuple[Any, ...]]:
    if query_params:
        sig = inspect.signature(ctx.sql_with_options)
        if 'param_values' not in sig.parameters:
            raise ValueError(
                'Installed DataFusion version does not support query_params '
                'binding in sql_with_options.'
            )
        frame = ctx.sql_with_options(sql, sql_options, param_values=dict(query_params))
    else:
        frame = ctx.sql_with_options(sql, sql_options)

    data = frame.limit(_RESULT_ROW_PROBE_LIMIT).to_pydict()
    if not data:
        return []
    columns = list(data.values())
    if not columns or not columns[0]:
        return []
    return list(zip(*columns, strict=True))


def _build_hardened_session(
    df: Any,  # noqa: ANN401
    policy: FileCheckPolicy,
    spill_dir: Path,
) -> tuple[Any, Any]:
    runtime = (
        df
        .RuntimeEnvBuilder()
        .with_fair_spill_pool(policy.memory_limit_mb * _BYTES_PER_MIB)
        .with_temp_file_path(str(spill_dir.resolve(strict=False)))
    )
    session_cfg = (
        df
        .SessionConfig()
        .with_target_partitions(policy.threads)
        .with_parquet_pruning(policy.parquet_pruning)
    )
    ctx = df.SessionContext(session_cfg, runtime)
    sql_options = (
        df
        .SQLOptions()
        .with_allow_ddl(False)  # noqa: FBT003 - PyO3 positional builder API
        .with_allow_dml(False)  # noqa: FBT003 - PyO3 positional builder API
        .with_allow_statements(False)  # noqa: FBT003 - PyO3 positional builder API
    )
    return ctx, sql_options


def execute_file_check(
    *,
    sql: str,
    file_sources: Mapping[str, FileCheckSource],
    policy: FileCheckPolicy,
    storage_conn_id: str | None = None,
    query_params: Mapping[str, Any] | None = None,
) -> tuple[list[tuple[Any, ...]], FileCheckExecutionStats]:
    """Execute a bounded read-only file check SQL query inside DataFusion."""
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError('sql must be a non-empty string')
    validated_sources = validate_file_sources(file_sources)
    if not validated_sources:
        raise ValueError('file_sources must not be empty')

    validate_datafusion_os_headroom(policy)
    df = require_module(
        'datafusion',
        extra='datafusion',
        package='datafusion',
        feature='File @sql.check DataFusion execution',
    )

    with SpillDirectoryGuard(policy.spill_parent_dir) as spill_guard:
        ctx, sql_options = _build_hardened_session(df, policy, spill_guard.spill_dir)
        monitor = _SpillDirectoryMonitor(
            spill_guard,
            cap_bytes=policy.max_spill_mb * _BYTES_PER_MIB,
            poll_interval_seconds=policy.spill_poll_interval_seconds,
        )
        common_sql_used = False
        registered: list[str] = []
        rows: list[tuple[Any, ...]] = []
        peak_files = 0
        peak_bytes = 0
        residual_files = 0
        residual_bytes = 0

        monitor.start()
        try:
            for name, src in validated_sources:
                used_common_sql = _register_source(
                    ctx,
                    name=name,
                    src=src,
                    policy=policy,
                    storage_conn_id=storage_conn_id,
                    spill_guard=spill_guard,
                    monitor=monitor,
                )
                common_sql_used = common_sql_used or used_common_sql
                registered.append(name)

            rows = _execute_bounded_sql(
                ctx,
                sql=sql,
                sql_options=sql_options,
                query_params=query_params,
            )
            monitor.sample()
            monitor.check_exceeded()
        finally:
            try:
                monitor.stop()
                peak_files = monitor.peak_files
                peak_bytes = monitor.peak_bytes
            finally:
                ctx = None
                residual_files, residual_bytes = spill_guard.cleanup()

    stats = FileCheckExecutionStats(
        engine='datafusion',
        common_sql_integration=common_sql_used,
        registered_sources=tuple(registered),
        peak_spill_files=peak_files,
        peak_spill_bytes=peak_bytes,
        residual_spill_files=residual_files,
        residual_spill_bytes=residual_bytes,
        row_count_observed=len(rows),
    )
    return rows, stats


def is_truthy_check_value(value: Any) -> bool:  # noqa: ANN401
    """Return False for ``None`` and ``NaN`` (float or Decimal), else ``bool(value)``."""
    if value is None:
        return False
    if isinstance(value, float) and math.isnan(value):
        return False
    if isinstance(value, Decimal) and value.is_nan():
        return False
    return bool(value)
