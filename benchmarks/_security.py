"""Security guards, lazy engine loaders, hardened builders, and spill directory guard."""

from __future__ import annotations

import importlib
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, cast

if TYPE_CHECKING:
    from collections.abc import Sequence
    from types import TracebackType

    import pyarrow as pa


class DuckDBRelation(Protocol):
    """Minimal protocol for DuckDB relation Arrow conversion."""

    def to_arrow_table(self) -> pa.Table: ...


class DuckDBConnection(Protocol):
    """Minimal protocol for hardened DuckDB connections."""

    def execute(self, query: str, parameters: object = None) -> object: ...

    def sql(self, query: str) -> DuckDBRelation: ...

    def close(self) -> None: ...


class _DuckDBModule(Protocol):
    def connect(
        self,
        database: str,
        config: dict[str, object] | None = None,
    ) -> DuckDBConnection: ...


class DataFusionFrame(Protocol):
    """Minimal protocol for DataFusion DataFrame Arrow conversion."""

    def to_arrow_table(self) -> pa.Table: ...

    def collect(self) -> object: ...


class DataFusionSQLOptions(Protocol):
    """Minimal protocol for DataFusion SQLOptions builder."""

    def with_allow_ddl(self, allow: bool) -> DataFusionSQLOptions: ...  # noqa: FBT001 - mirrors PyO3 signature

    def with_allow_dml(self, allow: bool) -> DataFusionSQLOptions: ...  # noqa: FBT001 - mirrors PyO3 signature

    def with_allow_statements(self, allow: bool) -> DataFusionSQLOptions: ...  # noqa: FBT001 - mirrors PyO3 signature


class DataFusionContext(Protocol):
    """Minimal protocol for hardened DataFusion SessionContext."""

    def register_parquet(
        self,
        name: str,
        path: str,
        *,
        parquet_pruning: bool = True,
    ) -> None: ...

    def sql_with_options(
        self,
        query: str,
        options: DataFusionSQLOptions,
    ) -> DataFusionFrame: ...


class _RuntimeEnvBuilder(Protocol):
    def with_fair_spill_pool(self, size: int) -> _RuntimeEnvBuilder: ...

    def with_temp_file_path(self, path: str) -> _RuntimeEnvBuilder: ...


class _SessionConfig(Protocol):
    def with_target_partitions(self, target_partitions: int) -> _SessionConfig: ...

    def with_parquet_pruning(self, enabled: bool) -> _SessionConfig: ...  # noqa: FBT001 - mirrors PyO3 signature


class _DataFusionModule(Protocol):
    def RuntimeEnvBuilder(self) -> _RuntimeEnvBuilder: ...

    def SessionConfig(self) -> _SessionConfig: ...

    def SessionContext(
        self,
        config: _SessionConfig,
        runtime: _RuntimeEnvBuilder,
    ) -> DataFusionContext: ...

    def SQLOptions(self) -> DataFusionSQLOptions: ...


def _load_duckdb() -> _DuckDBModule:
    """Import duckdb lazily so default CI and ty check pass without it."""
    return cast('_DuckDBModule', importlib.import_module('duckdb'))


def _load_datafusion() -> _DataFusionModule:
    """Import datafusion lazily so default CI and ty check pass without it."""
    return cast('_DataFusionModule', importlib.import_module('datafusion'))


_URI_SCHEME_RE = re.compile(r'^[A-Za-z][A-Za-z0-9+.-]*://')
_GLOB_CHARS = frozenset({'*', '?', '[', ']'})
_BYTES_PER_MIB = 1024 * 1024


def validate_approved_path(target: str | Path, allowed_roots: Sequence[Path]) -> Path:
    """Reject URIs, null bytes, globs, and paths outside approved roots."""
    raw = str(target)
    if '\x00' in raw:
        msg = f'Null byte rejected in path: {raw!r}'
        raise PermissionError(msg)
    if _URI_SCHEME_RE.match(raw.lstrip()):
        msg = f'Remote or explicit URI scheme rejected: {raw!r}'
        raise PermissionError(msg)
    if any(ch in raw for ch in _GLOB_CHARS):
        msg = f'Glob metacharacter rejected in path: {raw!r}'
        raise PermissionError(msg)
    if not allowed_roots:
        msg = 'No allowed_roots configured'
        raise PermissionError(msg)

    resolved = Path(raw).resolve(strict=False)
    for root in allowed_roots:
        if resolved.is_relative_to(root.resolve(strict=False)):
            return resolved
    msg = f'Path {resolved} is outside allowed_roots'
    raise PermissionError(msg)


def _dedupe_resolved_dirs(paths: Sequence[Path]) -> list[str]:
    """Return resolved directory strings deduplicated while preserving order."""
    seen: set[str] = set()
    ordered: list[str] = []
    for path in paths:
        item = str(path.resolve(strict=False))
        if item not in seen:
            seen.add(item)
            ordered.append(item)
    return ordered


def _quote_sql_literal(value: str) -> str:
    """Escape single quotes for SQL string literals."""
    return "'" + value.replace("'", "''") + "'"


def build_duckdb_security_config(
    *,
    memory_limit_mb: int,
    spill_dir: Path,
    max_spill_mb: int,
    threads: int,
) -> dict[str, object]:
    """Build DuckDB connect(config=...) settings enforcing no implicit downloads."""
    return {
        'allow_community_extensions': False,
        'autoinstall_known_extensions': False,
        'autoload_known_extensions': False,
        'threads': threads,
        'memory_limit': f'{memory_limit_mb}MB',
        'temp_directory': str(spill_dir.resolve(strict=False)),
        'max_temp_directory_size': f'{max_spill_mb}MB',
    }


def build_duckdb_hardening_statements(
    allowed_roots: Sequence[Path],
    spill_dir: Path,
) -> tuple[tuple[str, list[object]], ...]:
    """Return exact ordered DuckDB 2.0.1 hardening statements.

    DuckDB 2.0.1 rejects ``allowed_directories`` passed together with
    ``enable_external_access=False`` inside ``duckdb.connect(config=...)``.
    Apply ``allowed_directories`` first, then disable external access, then
    lock configuration.
    """
    dirs = _dedupe_resolved_dirs((*allowed_roots, spill_dir))
    return (
        ('SET allowed_directories = ?', [dirs]),
        ('SET enable_external_access = false', []),
        ('SET lock_configuration = true', []),
    )


def configure_duckdb_connection(
    *,
    allowed_roots: Sequence[Path],
    orders_files: Sequence[Path],
    customers_files: Sequence[Path],
    spill_dir: Path,
    memory_limit_mb: int,
    max_spill_mb: int,
    threads: int,
) -> DuckDBConnection:
    """Create a locked, offline DuckDB connection with validated Parquet views."""
    validated_orders = [
        validate_approved_path(path, allowed_roots) for path in orders_files
    ]
    validated_customers = [
        validate_approved_path(path, allowed_roots) for path in customers_files
    ]
    if not validated_orders or not validated_customers:
        msg = 'orders_files and customers_files must be non-empty'
        raise ValueError(msg)

    duckdb = _load_duckdb()
    config = build_duckdb_security_config(
        memory_limit_mb=memory_limit_mb,
        spill_dir=spill_dir,
        max_spill_mb=max_spill_mb,
        threads=threads,
    )
    con = duckdb.connect(':memory:', config=config)
    for sql, params in build_duckdb_hardening_statements(allowed_roots, spill_dir):
        if params:
            con.execute(sql, params)
        else:
            con.execute(sql)

    orders_list = ', '.join(_quote_sql_literal(str(p)) for p in validated_orders)
    customers_list = ', '.join(_quote_sql_literal(str(p)) for p in validated_customers)
    con.execute(
        f'CREATE VIEW orders AS SELECT * FROM read_parquet([{orders_list}])'  # noqa: S608 - paths validated and SQL-quoted
    )
    con.execute(
        f'CREATE VIEW customers AS SELECT * FROM read_parquet([{customers_list}])'  # noqa: S608 - paths validated and SQL-quoted
    )
    return con


@dataclass(frozen=True, slots=True)
class DataFusionSecurityConfig:
    """Immutable security and spill settings for DataFusion sessions."""

    memory_limit_bytes: int
    spill_dir: Path
    max_spill_mb: int
    target_partitions: int
    allow_ddl: bool = False
    allow_dml: bool = False
    allow_statements: bool = False
    remote_object_stores: tuple[str, ...] = ()
    parquet_pruning: bool = True
    engine_enforces_spill_cap: bool = False


def build_datafusion_security_config(
    *,
    memory_limit_mb: int,
    spill_dir: Path,
    max_spill_mb: int,
    threads: int,
) -> DataFusionSecurityConfig:
    """Build immutable DataFusion security/memory/spill configuration."""
    return DataFusionSecurityConfig(
        memory_limit_bytes=memory_limit_mb * _BYTES_PER_MIB,
        spill_dir=spill_dir.resolve(strict=False),
        max_spill_mb=max_spill_mb,
        target_partitions=threads,
    )


def create_datafusion_context(
    *,
    allowed_roots: Sequence[Path],
    orders_dir: Path,
    customers_dir: Path,
    orders_files: Sequence[Path],
    customers_files: Sequence[Path],
    security_config: DataFusionSecurityConfig,
) -> tuple[DataFusionContext, DataFusionSQLOptions]:
    """Create a hardened local-only DataFusion SessionContext and SQLOptions."""
    safe_orders_dir = validate_approved_path(orders_dir, allowed_roots)
    safe_customers_dir = validate_approved_path(customers_dir, allowed_roots)
    for path in (*orders_files, *customers_files):
        validate_approved_path(path, allowed_roots)

    df = _load_datafusion()
    runtime = (
        df
        .RuntimeEnvBuilder()
        .with_fair_spill_pool(security_config.memory_limit_bytes)
        .with_temp_file_path(str(security_config.spill_dir.resolve(strict=False)))
    )
    session_cfg = (
        df
        .SessionConfig()
        .with_target_partitions(security_config.target_partitions)
        .with_parquet_pruning(security_config.parquet_pruning)
    )
    ctx = df.SessionContext(session_cfg, runtime)
    ctx.register_parquet(
        'orders',
        str(safe_orders_dir),
        parquet_pruning=security_config.parquet_pruning,
    )
    ctx.register_parquet(
        'customers',
        str(safe_customers_dir),
        parquet_pruning=security_config.parquet_pruning,
    )
    sql_options = (
        df
        .SQLOptions()
        .with_allow_ddl(security_config.allow_ddl)
        .with_allow_dml(security_config.allow_dml)
        .with_allow_statements(security_config.allow_statements)
    )
    return ctx, sql_options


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
    """Context manager creating a spill directory and removing all contents on exit."""

    def __init__(self, spill_dir: Path) -> None:
        self.spill_dir = spill_dir

    def __enter__(self) -> SpillDirectoryGuard:
        self.spill_dir.mkdir(parents=True, exist_ok=True)
        return self

    def usage(self) -> tuple[int, int]:
        """Measure current (file_count, total_bytes) inside the guarded spill directory."""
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
