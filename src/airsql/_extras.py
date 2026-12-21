"""Optional dependency metadata and lazy import helpers for AirSQL extras."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from types import ModuleType

__all__ = [
    'CANONICAL_EXTRAS',
    'COMPATIBILITY_WINDOW',
    'CORE_DEPENDENCIES',
    'EXTRA_ALIASES',
    'MINIMAL_CORE_DEFAULT_VERSION',
    'OPTIONAL_EXTRAS',
    'MissingExtraError',
    'optional_exception_types',
    'require_attr',
    'require_module',
]

CORE_DEPENDENCIES: tuple[str, ...] = (
    'apache-airflow-providers-common-sql>=1.31.0',
    'pydantic>=2.12.5',
    'minijinja>=3.1.0',
)
CANONICAL_EXTRAS: dict[str, tuple[str, ...]] = {
    'postgres': (
        'apache-airflow-providers-postgres>=6.5.4',
        'psycopg[binary,pool]>=3.3.0',
        'sqlalchemy>=2.0.0',
    ),
    'bigquery': (
        'apache-airflow-providers-google>=19.5.0',
        'db-dtypes>=1.4.4',
    ),
    'dataframe': (
        'pandas>=3.0.1',
        'pyarrow>=23.0.1',
    ),
    'openlineage': ('apache-airflow-providers-openlineage>=2.10.0',),
    'analysis': ('sqlglot>=30.40.0',),
    'trino': ('apache-airflow-providers-trino>=6.4.0',),
    'duckdb': ('duckdb>=1.4.4',),
    'datafusion': ('datafusion>=50.0.0',),
    'polars': ('polars>=1.26.0',),
}
EXTRA_ALIASES: dict[str, str] = {
    'google': 'bigquery',
    'pandas': 'dataframe',
}
OPTIONAL_EXTRAS: dict[str, tuple[str, ...]] = {
    **CANONICAL_EXTRAS,
    **{alias: CANONICAL_EXTRAS[target] for alias, target in EXTRA_ALIASES.items()},
    'all': tuple(
        dict.fromkeys(dep for extras in CANONICAL_EXTRAS.values() for dep in extras)
    ),
}
COMPATIBILITY_WINDOW = '0.20.x'
MINIMAL_CORE_DEFAULT_VERSION = '1.0.0'


class MissingExtraError(ImportError):
    """Raised when an optional dependency for an AirSQL extra is unavailable."""

    def __init__(self, *, package: str, extra: str, feature: str | None = None) -> None:
        self.package = package
        self.extra = extra
        self.feature = feature
        subject = (
            f"{feature} requires the optional package '{package}'"
            if feature is not None
            else f"The optional package '{package}' is required"
        )
        message = (
            f'{subject}, which is not installed. '
            f"Install the AirSQL '{extra}' extra with "
            f'`uv add "airsql[{extra}]"` or `pip install "airsql[{extra}]"`.'
        )
        super().__init__(message, name=package)


def require_module(
    module_name: str,
    *,
    extra: str,
    feature: str | None = None,
    package: str | None = None,
) -> ModuleType:
    """Import an optional module or raise a helpful MissingExtraError."""
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        name = exc.name
        if name == 'airsql' or (name is not None and name.startswith('airsql.')):
            raise
        raise MissingExtraError(
            package=package or name or module_name,
            extra=extra,
            feature=feature,
        ) from exc


def require_attr(
    module_name: str,
    attr_name: str,
    *,
    extra: str,
    feature: str | None = None,
    package: str | None = None,
) -> Any:  # noqa: ANN401
    """Import an optional attribute from a module lazily."""
    module = require_module(module_name, extra=extra, feature=feature, package=package)
    return getattr(module, attr_name)


def optional_exception_types(
    *specs: tuple[str, str],
) -> tuple[type[BaseException], ...]:
    """Collect available exception classes from optional modules."""
    exc_types: list[type[BaseException]] = []
    for module_name, attr_name in specs:
        try:
            module = importlib.import_module(module_name)
            candidate = getattr(module, attr_name)
        except (ImportError, AttributeError):
            continue
        if isinstance(candidate, type) and issubclass(candidate, BaseException):
            exc_types.append(candidate)
    return tuple(exc_types)
