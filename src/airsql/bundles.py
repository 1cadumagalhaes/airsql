"""Airflow DAG bundle resolution, safe path lookup, and manifest pairing."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

_DEFAULT_SQL_DIRS: tuple[str, ...] = ('dags/git_sql', 'sql', 'dags/sql')
_SHA256_RE = re.compile(r'^[0-9a-fA-F]{64}$')


class BundleResolutionError(RuntimeError):
    """Base error raised when an Airflow DAG bundle cannot be resolved safely."""


class BundlePathTraversalError(BundleResolutionError, ValueError):
    """Raised when a resource path escapes its permitted bundle root."""


class BundleVersionMismatchError(BundleResolutionError, ValueError):
    """Raised when active, declared, pinned, or manifest bundle versions conflict."""


class BundleArtifactMismatchError(BundleResolutionError, ValueError):
    """Raised when a manifest or artifact entry is invalid or fails verification."""


class BundleResourceNotFoundError(BundleResolutionError, FileNotFoundError):
    """Raised when a bundle root, SQL file, manifest, or compiled artifact is missing."""


def _opt_str(value: object) -> str | None:
    """Return a non-empty string value, or None otherwise."""
    if isinstance(value, str) and value:
        return value
    return None


def _plain_value(value: object) -> Any:  # noqa: ANN401
    """Convert mapping proxies recursively into plain JSON-safe containers."""
    if isinstance(value, Mapping):
        return {str(k): _plain_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain_value(item) for item in value]
    return value


def _freeze_mapping(raw: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return a shallow immutable copy of a mapping."""
    return MappingProxyType(dict(raw))


@dataclass(frozen=True, slots=True)
class ActiveBundle:
    """Immutable metadata for the active Airflow DAG bundle."""

    name: str | None
    root: Path
    version: str | None = None
    supports_versioning: bool = False
    backend_type: str | None = None
    version_data: Mapping[str, Any] | None = None

    @property
    def is_versioned(self) -> bool:
        """Return True when the bundle supports versioning and has an active version."""
        return self.supports_versioning and self.version is not None

    def resolve_path(
        self,
        resource_path: str | Path,
        *,
        base_path: Path | None = None,
        caller_dir: Path | None = None,
        extra_search_dirs: Sequence[Path | str] = (),
        allow_external_absolute: bool = False,
    ) -> Path:
        """Resolve a resource path relative to this active bundle.

        By default (``allow_external_absolute=False``), both ``resource_path`` and
        ``base_path`` must remain strictly inside ``self.root``.
        """
        return resolve_bundle_path(
            resource_path,
            self,
            base_path=base_path,
            caller_dir=caller_dir,
            extra_search_dirs=extra_search_dirs,
            allow_external_absolute=allow_external_absolute,
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-safe dictionary describing this active bundle."""
        return {
            'name': self.name,
            'root': str(self.root),
            'version': self.version,
            'supports_versioning': self.supports_versioning,
            'is_versioned': self.is_versioned,
            'backend_type': self.backend_type,
            'version_data': (
                _plain_value(dict(self.version_data))
                if self.version_data is not None
                else None
            ),
        }


@dataclass(frozen=True, slots=True)
class BundleManifest:
    """Parsed bundle manifest paired with its integrity digest and entries."""

    path: Path
    relative_path: str
    bundle_name: str | None
    bundle_version: str | None
    data: Mapping[str, Any]
    artifacts: Mapping[str, Mapping[str, Any]]
    sha256: str


@dataclass(frozen=True, slots=True, kw_only=True)
class BundleLookupOptions:
    """Options controlling paired bundle SQL and manifest lookup."""

    base_path: Path | None = None
    caller_dir: Path | None = None
    extra_search_dirs: tuple[Path | str, ...] = ()
    append_sql_suffix: bool = False
    require_manifest_version: bool = False
    require_manifest_entry: bool = False
    prefer_compiled: bool = False
    bundle_manager: Any | None = None


@dataclass(frozen=True, slots=True)
class PairedBundleArtifact:
    """Paired SQL file, optional manifest, and optional compiled SQL from one bundle."""

    bundle: ActiveBundle
    sql_path: Path
    sql_relative_path: str
    sql_text: str
    sql_sha256: str
    manifest: BundleManifest | None = None
    compiled_path: Path | None = None
    compiled_text: str | None = None
    compiled_sha256: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))

    @property
    def effective_sql(self) -> str:
        """Return the resolved raw SQL text; use ``select_sql`` to prefer compiled SQL."""
        return self.sql_text

    def select_sql(self, *, prefer_compiled: bool = False) -> str:
        """Return compiled SQL when requested and present, otherwise raw SQL text."""
        if prefer_compiled and self.compiled_text is not None:
            return self.compiled_text
        return self.sql_text


def _extract_bundle_object(
    context: Mapping[str, Any] | None,
    bundle: Any | None,  # noqa: ANN401
) -> Any | None:  # noqa: ANN401
    """Extract the first non-None bundle object from explicit arg or context."""
    if bundle is not None:
        return bundle
    if context is None:
        return None
    for key in ('bundle', 'bundle_instance'):
        candidate = context.get(key)
        if candidate is not None:
            return candidate
    ti = context.get('ti') or context.get('task_instance')
    ti_bundle = getattr(ti, 'bundle_instance', None)
    if ti_bundle is not None:
        return ti_bundle
    dag_run = context.get('dag_run')
    return getattr(dag_run, 'bundle_instance', None)


def _extract_unique_str(
    values: Sequence[object],
    error_cls: type[BundleResolutionError],
    label: str,
) -> str | None:
    """Return the single distinct non-empty string value, raising on conflict."""
    distinct: list[str] = []
    for value in values:
        text = _opt_str(value)
        if text is not None and text not in distinct:
            distinct.append(text)
    if len(distinct) > 1:
        raise error_cls(f'Conflicting {label} values detected: {distinct}.')
    return distinct[0] if distinct else None


def _read_current_version(
    bundle_obj: Any,  # noqa: ANN401
) -> tuple[str | None, Mapping[str, Any] | None]:
    """Read and unpack ``bundle_obj.get_current_version()`` without Airflow imports."""
    getter = getattr(bundle_obj, 'get_current_version', None)
    if not callable(getter):
        return None, None
    raw = getter()
    if raw is None:
        return None, None
    if isinstance(raw, str):
        return _opt_str(raw), None
    version = _opt_str(getattr(raw, 'version', None))
    raw_data = getattr(raw, 'data', None)
    data = raw_data if isinstance(raw_data, Mapping) else None
    return version, data


def _validate_version_data(
    version_data: Mapping[str, Any] | None,
    effective_version: str | None,
) -> None:
    """Verify ``version_data['bundle_version']`` agrees with the effective version."""
    if version_data is None or effective_version is None:
        return
    declared = _opt_str(version_data.get('bundle_version'))
    if declared is not None and declared != effective_version:
        raise BundleVersionMismatchError(
            f"Bundle version_data declares '{declared}', expected '{effective_version}'."
        )


def _merge_and_validate_version_data(
    unpacked_data: Mapping[str, Any] | None,
    obj_data: object,
    *,
    bundle_name: str | None,
    effective_version: str | None,
) -> Mapping[str, Any] | None:
    """Validate and merge version metadata from ``get_current_version()`` and ``version_data``."""
    unpacked_map = unpacked_data if isinstance(unpacked_data, Mapping) else None
    obj_map = obj_data if isinstance(obj_data, Mapping) else None
    if unpacked_map is None and obj_map is None:
        return None
    _validate_version_data(unpacked_map, effective_version)
    _validate_version_data(obj_map, effective_version)
    _extract_unique_str(
        (
            unpacked_map.get('bundle_version') if unpacked_map is not None else None,
            obj_map.get('bundle_version') if obj_map is not None else None,
        ),
        BundleVersionMismatchError,
        'version_data bundle_version',
    )
    _extract_unique_str(
        (
            bundle_name,
            unpacked_map.get('bundle_name') if unpacked_map is not None else None,
            obj_map.get('bundle_name') if obj_map is not None else None,
        ),
        BundleArtifactMismatchError,
        'version_data bundle_name',
    )
    merged: dict[str, Any] = {}
    if unpacked_map is not None:
        merged.update(unpacked_map)
    if obj_map is not None:
        merged.update(obj_map)
    return MappingProxyType(merged)


def _validate_active_bundle(
    active: ActiveBundle,
    *,
    pinned_version: str | None,
    context_bundle_name: str | None,
) -> ActiveBundle:
    """Validate an already-constructed ``ActiveBundle`` against pins and context."""
    if (
        context_bundle_name is not None
        and active.name is not None
        and active.name != context_bundle_name
    ):
        raise BundleArtifactMismatchError(
            f"Bundle name mismatch: active bundle is '{active.name}', "
            f"context expects '{context_bundle_name}'."
        )
    if pinned_version is not None:
        if not active.supports_versioning:
            raise BundleVersionMismatchError(
                f"Pinned bundle version '{pinned_version}' requested for unversioned "
                f"bundle '{active.name}' ({active.backend_type})."
            )
        if active.version != pinned_version:
            raise BundleVersionMismatchError(
                f"Bundle version mismatch for '{active.name}': "
                f"active is '{active.version}', expected '{pinned_version}'."
            )
    _validate_version_data(active.version_data, active.version)
    return active


def _validate_bundle_versions(
    *,
    bundle_name: str | None,
    backend_type: str,
    supports_versioning: bool,
    declared_version: str | None,
    current_version: str | None,
    pinned_version: str | None,
) -> str | None:
    """Validate pinned, declared, and current bundle versions and return effective."""
    if pinned_version is not None:
        if not supports_versioning:
            raise BundleVersionMismatchError(
                f"Pinned bundle version '{pinned_version}' requested for unversioned "
                f"bundle '{bundle_name}' ({backend_type})."
            )
        if declared_version is not None and declared_version != pinned_version:
            raise BundleVersionMismatchError(
                f"Bundle version mismatch for '{bundle_name}': "
                f"declared '{declared_version}', pinned '{pinned_version}'."
            )
        if current_version is not None and current_version != pinned_version:
            raise BundleVersionMismatchError(
                f"Bundle version mismatch for '{bundle_name}': "
                f"current '{current_version}', pinned '{pinned_version}'."
            )
        return pinned_version
    if (
        declared_version is not None
        and supports_versioning
        and current_version is not None
        and current_version != declared_version
    ):
        raise BundleVersionMismatchError(
            f"Bundle version mismatch for '{bundle_name}': "
            f"declared '{declared_version}', current '{current_version}'."
        )
    return declared_version or (current_version if supports_versioning else None)


def _materialize_bundle_object(
    bundle_obj: Any,  # noqa: ANN401
    *,
    pinned_version: str | None,
    context_bundle_name: str | None,
) -> ActiveBundle:
    """Initialize, validate, and wrap a ``BaseDagBundle``-compatible object."""
    if not (hasattr(bundle_obj, 'path') and hasattr(bundle_obj, 'name')):
        raise BundleResolutionError(
            f'Unsupported bundle object type: {type(bundle_obj).__name__}.'
        )
    bundle_name = _opt_str(getattr(bundle_obj, 'name', None))
    if (
        context_bundle_name is not None
        and bundle_name is not None
        and bundle_name != context_bundle_name
    ):
        raise BundleArtifactMismatchError(
            f"Bundle name mismatch: bundle object is '{bundle_name}', "
            f"context expects '{context_bundle_name}'."
        )
    if getattr(bundle_obj, 'is_initialized', True) is False:
        initialize = getattr(bundle_obj, 'initialize', None)
        if callable(initialize):
            initialize()
    supports_versioning = bool(getattr(bundle_obj, 'supports_versioning', False))
    declared_version = _opt_str(getattr(bundle_obj, 'version', None))
    current_version, unpacked_data = _read_current_version(bundle_obj)
    backend_type = type(bundle_obj).__name__
    effective_version = _validate_bundle_versions(
        bundle_name=bundle_name,
        backend_type=backend_type,
        supports_versioning=supports_versioning,
        declared_version=declared_version,
        current_version=current_version,
        pinned_version=pinned_version,
    )
    raw_path = getattr(bundle_obj, 'path', None)
    if raw_path is None:
        raise BundleResolutionError(
            f"Bundle '{bundle_name}' ({backend_type}) does not expose a root path."
        )
    root = Path(raw_path).resolve()
    if not root.exists():
        raise BundleResourceNotFoundError(
            f"Bundle root directory does not exist for '{bundle_name}': {root}"
        )
    version_data = _merge_and_validate_version_data(
        unpacked_data,
        getattr(bundle_obj, 'version_data', None),
        bundle_name=bundle_name,
        effective_version=effective_version,
    )
    return ActiveBundle(
        name=bundle_name,
        root=root,
        version=effective_version,
        supports_versioning=supports_versioning,
        backend_type=backend_type,
        version_data=version_data,
    )


def _infer_bundle_from_dag_fileloc(
    bundle_name: str,
    dag: object,
) -> ActiveBundle | None:
    """Infer an unversioned bundle root from ``dag.fileloc`` and ``relative_fileloc``."""
    fileloc = _opt_str(getattr(dag, 'fileloc', None))
    rel_fileloc = _opt_str(getattr(dag, 'relative_fileloc', None))
    if fileloc is None or rel_fileloc is None:
        return None
    rel_path = Path(rel_fileloc)
    if rel_path.is_absolute() or not rel_path.parts:
        return None
    resolved_file = Path(fileloc).resolve()
    part_count = len(rel_path.parts)
    if resolved_file.parts[-part_count:] != rel_path.parts:
        return None
    if part_count > len(resolved_file.parents):
        return None
    inferred_root = resolved_file.parents[part_count - 1]
    if not inferred_root.exists():
        return None
    return ActiveBundle(
        name=bundle_name,
        root=inferred_root,
        version=None,
        supports_versioning=False,
        backend_type='inferred_dag_fileloc',
    )


def _resolve_via_bundle_manager(
    *,
    bundle_name: str,
    pinned_version: str | None,
    dag: object,
    bundle_manager: Any | None,  # noqa: ANN401
) -> ActiveBundle | None:
    """Resolve a named bundle via ``DagBundlesManager`` with unversioned fallback."""
    manager = bundle_manager
    if manager is None:
        from airflow.dag_processing.bundles.manager import (  # noqa: PLC0415
            DagBundlesManager,
        )

        manager = DagBundlesManager()
    try:
        managed_bundle = manager.get_bundle(name=bundle_name, version=pinned_version)
    except ValueError as exc:
        if pinned_version is not None:
            raise BundleResolutionError(
                f"Failed to resolve pinned bundle '{bundle_name}' "
                f"at version '{pinned_version}': {exc}"
            ) from exc
        return _infer_bundle_from_dag_fileloc(bundle_name, dag)
    return _materialize_bundle_object(
        managed_bundle,
        pinned_version=pinned_version,
        context_bundle_name=bundle_name,
    )


def resolve_active_bundle(
    context: Mapping[str, Any] | None = None,
    *,
    bundle: Any | None = None,  # noqa: ANN401
    expected_version: str | None = None,
    bundle_manager: Any | None = None,  # noqa: ANN401
) -> ActiveBundle | None:
    """Resolve and validate the active Airflow DAG bundle from runtime context.

    Args:
        context: Optional Airflow runtime context mapping.
        bundle: Optional explicit ``ActiveBundle`` or ``BaseDagBundle`` instance.
        expected_version: Optional version pin that must match the active bundle.
        bundle_manager: Optional ``DagBundlesManager`` override for lookup by name.

    Returns:
        An ``ActiveBundle`` when bundle metadata is available, otherwise ``None``.

    Raises:
        BundleVersionMismatchError: If bundle versions conflict or a pin is unversioned.
        BundleArtifactMismatchError: If bundle names conflict across sources.
        BundleResourceNotFoundError: If the active bundle root does not exist.
        BundleResolutionError: If a bundle object is unsupported or lookup fails.
    """
    dag_run = context.get('dag_run') if context is not None else None
    dag = context.get('dag') if context is not None else None
    bundle_obj = _extract_bundle_object(context, bundle)
    context_version = _extract_unique_str(
        (
            getattr(dag_run, 'bundle_version', None),
            context.get('bundle_version') if context is not None else None,
            getattr(dag, 'bundle_version', None),
        ),
        BundleVersionMismatchError,
        'bundle version',
    )
    pinned_version = _extract_unique_str(
        (expected_version, context_version),
        BundleVersionMismatchError,
        'pinned bundle version',
    )
    context_bundle_name = _extract_unique_str(
        (
            getattr(dag, 'bundle_name', None),
            getattr(dag_run, 'bundle_name', None),
            context.get('bundle_name') if context is not None else None,
        ),
        BundleArtifactMismatchError,
        'bundle name',
    )
    if isinstance(bundle_obj, ActiveBundle):
        return _validate_active_bundle(
            bundle_obj,
            pinned_version=pinned_version,
            context_bundle_name=context_bundle_name,
        )
    if bundle_obj is not None:
        return _materialize_bundle_object(
            bundle_obj,
            pinned_version=pinned_version,
            context_bundle_name=context_bundle_name,
        )
    if context_bundle_name is not None:
        return _resolve_via_bundle_manager(
            bundle_name=context_bundle_name,
            pinned_version=pinned_version,
            dag=dag,
            bundle_manager=bundle_manager,
        )
    if pinned_version is not None:
        raise BundleVersionMismatchError(
            'Pinned bundle version requested, but no active bundle is available in context.'
        )
    return None


def derive_bundle_caller_dir(
    bundle: ActiveBundle,
    caller_dir: Path | None,
    context: Mapping[str, Any] | None = None,
) -> Path | None:
    """Return an in-bundle caller directory, falling back to ``dag.relative_fileloc``."""
    root = bundle.root.resolve()
    if caller_dir is not None:
        resolved_caller = caller_dir.resolve()
        if resolved_caller.is_relative_to(root):
            return resolved_caller
    if context is not None:
        dag = context.get('dag')
        rel_fileloc = _opt_str(getattr(dag, 'relative_fileloc', None))
        if rel_fileloc is not None and not Path(rel_fileloc).is_absolute():
            dag_dir = (root / rel_fileloc).parent.resolve()
            if dag_dir.is_relative_to(root):
                return dag_dir
    return caller_dir


def _append_unique(paths: list[Path], seen: set[Path], path: Path) -> None:
    if path not in seen:
        seen.add(path)
        paths.append(path)


def _resolve_absolute_target(
    target: Path,
    root: Path,
    *,
    allow_external_absolute: bool,
) -> Path:
    if allow_external_absolute:
        if target.exists():
            return target
        raise BundleResourceNotFoundError(f'SQL file not found: {target}')
    resolved = target.resolve()
    if not resolved.is_relative_to(root):
        raise BundlePathTraversalError(f"Path '{target}' escapes bundle root '{root}'.")
    if resolved.exists():
        return resolved
    raise BundleResourceNotFoundError(f'SQL file not found: {target}')


def _resolve_explicit_base(
    target: Path,
    base_path: Path,
    root: Path,
    *,
    allow_external_absolute: bool,
) -> Path | None:
    if base_path.is_absolute():
        resolved_base = base_path.resolve()
        if not allow_external_absolute and not resolved_base.is_relative_to(root):
            raise BundlePathTraversalError(
                f"Base path '{base_path}' escapes bundle root '{root}'."
            )
        candidate = (resolved_base / target).resolve()
        if not candidate.is_relative_to(resolved_base):
            raise BundlePathTraversalError(
                f"Path '{target}' escapes base path '{resolved_base}'."
            )
        if not allow_external_absolute and not candidate.is_relative_to(root):
            raise BundlePathTraversalError(
                f"Path '{target}' escapes bundle root '{root}'."
            )
        return candidate if candidate.exists() else None
    resolved_base = (root / base_path).resolve()
    if not resolved_base.is_relative_to(root):
        raise BundlePathTraversalError(
            f"Base path '{base_path}' escapes bundle root '{root}'."
        )
    candidate = (resolved_base / target).resolve()
    if not candidate.is_relative_to(root):
        raise BundlePathTraversalError(f"Path '{target}' escapes bundle root '{root}'.")
    return candidate if candidate.exists() else None


def _in_bundle_search_dirs(
    root: Path,
    *,
    caller_dir: Path | None,
    extra_search_dirs: Sequence[Path | str],
) -> list[Path]:
    dirs: list[Path] = []
    seen: set[Path] = set()
    if caller_dir is not None:
        resolved_caller = caller_dir.resolve()
        if resolved_caller.is_relative_to(root):
            _append_unique(dirs, seen, resolved_caller)
    _append_unique(dirs, seen, root)
    for entry in extra_search_dirs:
        entry_path = Path(entry)
        resolved = (
            entry_path.resolve()
            if entry_path.is_absolute()
            else (root / entry_path).resolve()
        )
        if resolved.is_relative_to(root):
            _append_unique(dirs, seen, resolved)
    for rel_dir in _DEFAULT_SQL_DIRS:
        candidate = (root / rel_dir).resolve()
        if candidate.is_relative_to(root):
            _append_unique(dirs, seen, candidate)
    return dirs


def _external_fallback_dirs(
    already_searched: Sequence[Path],
    *,
    caller_dir: Path | None,
    extra_search_dirs: Sequence[Path | str],
) -> list[Path]:
    dirs: list[Path] = []
    seen = set(already_searched)
    if caller_dir is not None:
        _append_unique(dirs, seen, caller_dir.resolve())
    for entry in extra_search_dirs:
        entry_path = Path(entry)
        if entry_path.is_absolute():
            _append_unique(dirs, seen, entry_path.resolve())
    for rel_dir in _DEFAULT_SQL_DIRS:
        _append_unique(dirs, seen, Path(rel_dir).resolve())
    return dirs


def _search_directories(
    target: Path,
    directories: Sequence[Path],
    *,
    resource_path: str | Path,
    root: Path | None = None,
) -> Path | None:
    for directory in directories:
        boundary = root if root is not None else directory
        candidate = (directory / target).resolve()
        if not candidate.is_relative_to(boundary):
            label = 'bundle root' if root is not None else 'search directory'
            raise BundlePathTraversalError(
                f"Path '{resource_path}' escapes {label} '{boundary}'."
            )
        if candidate.exists():
            return candidate
    return None


def resolve_bundle_path(
    resource_path: str | Path,
    bundle: ActiveBundle,
    *,
    base_path: Path | None = None,
    caller_dir: Path | None = None,
    extra_search_dirs: Sequence[Path | str] = (),
    allow_external_absolute: bool = False,
) -> Path:
    """Resolve a resource path strictly within an active bundle root.

    Args:
        resource_path: Target SQL or manifest path.
        bundle: Active DAG bundle providing the root directory and version state.
        base_path: Optional explicit base directory for lookup.
        caller_dir: Optional directory of the calling DAG module.
        extra_search_dirs: Additional search directories to consider.
        allow_external_absolute: When ``False`` (default), both ``resource_path``
            and ``base_path`` must stay strictly inside ``bundle.root``. When
            ``True`` (used by ``airsql.file.resolve_sql_path`` to preserve explicit
            user paths), explicitly absolute ``resource_path`` and explicitly
            absolute ``base_path`` are allowed while relative paths without
            ``base_path`` remain strictly isolated inside versioned bundles.

    Returns:
        The resolved ``Path`` to the existing resource.

    Raises:
        BundlePathTraversalError: If the path or symlink escapes its permitted root.
        BundleResourceNotFoundError: If no matching file exists.
    """
    root = bundle.root.resolve()
    target = Path(resource_path)
    if target.is_absolute():
        return _resolve_absolute_target(
            target, root, allow_external_absolute=allow_external_absolute
        )
    if base_path is not None:
        found = _resolve_explicit_base(
            target,
            base_path,
            root,
            allow_external_absolute=allow_external_absolute,
        )
        if found is not None:
            return found
    search_dirs = _in_bundle_search_dirs(
        root, caller_dir=caller_dir, extra_search_dirs=extra_search_dirs
    )
    in_bundle_match = _search_directories(
        target, search_dirs, resource_path=resource_path, root=root
    )
    if in_bundle_match is not None:
        return in_bundle_match
    if bundle.is_versioned or not allow_external_absolute:
        searched = ', '.join(str(directory) for directory in search_dirs)
        raise BundleResourceNotFoundError(
            f"Resource '{resource_path}' not found in bundle '{bundle.name}' "
            f"(version='{bundle.version}'). Searched in: {searched}"
        )
    fallback_dirs = _external_fallback_dirs(
        search_dirs, caller_dir=caller_dir, extra_search_dirs=extra_search_dirs
    )
    fallback_match = _search_directories(
        target, fallback_dirs, resource_path=resource_path
    )
    if fallback_match is not None:
        return fallback_match
    searched = ', '.join(str(directory) for directory in (*search_dirs, *fallback_dirs))
    raise BundleResourceNotFoundError(
        f"Resource '{resource_path}' not found in bundle '{bundle.name}' "
        f"(version='{bundle.version}'). Searched in: {searched}"
    )


def _parse_optional_sha256(
    entry: Mapping[str, Any],
    key: str,
    rel_path: str,
) -> str | None:
    """Validate and normalize an optional 64-character hex SHA-256 field."""
    if key not in entry or entry[key] is None:
        return None
    raw = entry[key]
    if not isinstance(raw, str) or _SHA256_RE.fullmatch(raw) is None:
        raise BundleArtifactMismatchError(
            f"Manifest entry '{rel_path}' field '{key}' must be a 64-character hex SHA-256 digest."
        )
    return raw.lower()


def _parse_optional_nonempty_str(
    mapping: Mapping[str, Any],
    key: str,
    label: str,
) -> str | None:
    """Validate and return an optional non-empty string field."""
    if key not in mapping or mapping[key] is None:
        return None
    raw = mapping[key]
    if not isinstance(raw, str) or not raw.strip():
        raise BundleArtifactMismatchError(
            f"{label} field '{key}' must be a non-empty string."
        )
    return raw


def _manifest_header_str(
    parsed: Mapping[str, Any],
    meta_map: Mapping[str, Any],
    key: str,
    relative_path: str,
) -> str | None:
    """Read and validate an optional manifest header string from root or metadata."""
    label = f"Manifest '{relative_path}'"
    if key in parsed and parsed[key] is not None:
        return _parse_optional_nonempty_str(parsed, key, label)
    return _parse_optional_nonempty_str(meta_map, key, f'{label} metadata')


def _parse_manifest_artifacts(
    data: dict[str, Any],
    relative_path: str,
) -> Mapping[str, Mapping[str, Any]]:
    """Validate and freeze the ``artifacts`` section of a bundle manifest."""
    if 'artifacts' not in data:
        return MappingProxyType({})
    raw_artifacts = data['artifacts']
    if not isinstance(raw_artifacts, Mapping):
        raise BundleArtifactMismatchError(
            f"Manifest '{relative_path}' field 'artifacts' must be a JSON object."
        )
    frozen: dict[str, Mapping[str, Any]] = {}
    for key, value in raw_artifacts.items():
        if not isinstance(key, str) or not isinstance(value, Mapping):
            raise BundleArtifactMismatchError(
                f"Manifest '{relative_path}' contains an invalid artifact entry for {key!r}."
            )
        frozen[key] = _freeze_mapping(value)
    return MappingProxyType(frozen)


def load_bundle_manifest(
    manifest_path: str | Path,
    bundle: ActiveBundle,
    *,
    expected_version: str | None = None,
    require_version: bool = False,
) -> BundleManifest:
    """Load and validate a JSON manifest strictly inside an active bundle.

    Args:
        manifest_path: Path to the manifest JSON file inside the bundle.
        bundle: Active DAG bundle that must contain and match the manifest.
        expected_version: Optional version overriding ``bundle.version`` for checking.
        require_version: When True, reject manifests that omit ``bundle_version``.

    Returns:
        A validated immutable ``BundleManifest`` instance.

    Raises:
        BundleArtifactMismatchError: If JSON is invalid or bundle names disagree.
        BundleVersionMismatchError: If manifest and expected bundle versions conflict.
        BundlePathTraversalError: If ``manifest_path`` escapes the bundle root.
        BundleResourceNotFoundError: If the manifest file does not exist.
    """
    resolved = resolve_bundle_path(manifest_path, bundle, allow_external_absolute=False)
    raw_bytes = resolved.read_bytes()
    sha256 = hashlib.sha256(raw_bytes).hexdigest()
    relative_path = resolved.relative_to(bundle.root.resolve()).as_posix()
    try:
        parsed = json.loads(raw_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BundleArtifactMismatchError(
            f"Manifest '{relative_path}' is not valid UTF-8 JSON: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise BundleArtifactMismatchError(
            f"Manifest '{relative_path}' root must be a JSON object."
        )
    metadata = parsed.get('metadata')
    meta_map: Mapping[str, Any] = metadata if isinstance(metadata, Mapping) else {}
    manifest_bundle_name = _manifest_header_str(
        parsed, meta_map, 'bundle_name', relative_path
    )
    manifest_version = _manifest_header_str(
        parsed, meta_map, 'bundle_version', relative_path
    )
    if (
        manifest_bundle_name is not None
        and bundle.name is not None
        and manifest_bundle_name != bundle.name
    ):
        raise BundleArtifactMismatchError(
            f"Manifest '{relative_path}' belongs to bundle '{manifest_bundle_name}', "
            f"expected '{bundle.name}'."
        )
    if (
        expected_version is not None
        and bundle.version is not None
        and bundle.version != expected_version
    ):
        raise BundleVersionMismatchError(
            f"Bundle version mismatch: active is '{bundle.version}', "
            f"expected '{expected_version}'."
        )
    effective_expected = (
        expected_version if expected_version is not None else bundle.version
    )
    if require_version and manifest_version is None:
        raise BundleVersionMismatchError(
            f"Manifest '{relative_path}' is missing required 'bundle_version'."
        )
    if (
        effective_expected is not None
        and manifest_version is not None
        and manifest_version != effective_expected
    ):
        raise BundleVersionMismatchError(
            f"Manifest '{relative_path}' declares version '{manifest_version}', "
            f"expected '{effective_expected}'."
        )
    artifacts = _parse_manifest_artifacts(parsed, relative_path)
    return BundleManifest(
        path=resolved,
        relative_path=relative_path,
        bundle_name=manifest_bundle_name,
        bundle_version=manifest_version,
        data=_freeze_mapping(parsed),
        artifacts=artifacts,
        sha256=sha256,
    )


def _verify_digest(
    label: str,
    rel_path: str,
    expected: str | None,
    actual: str,
) -> None:
    if expected is not None and expected != actual:
        raise BundleArtifactMismatchError(
            f"{label} digest mismatch for '{rel_path}': "
            f"expected '{expected}', got '{actual}'."
        )


def _resolve_manifest_entry_assets(
    entry: Mapping[str, Any],
    *,
    active: ActiveBundle,
    sql_relative_path: str,
    sql_sha256: str,
) -> tuple[Path | None, str | None, str | None, Mapping[str, Any]]:
    expected_sql_sha256 = _parse_optional_sha256(entry, 'sha256', sql_relative_path)
    _verify_digest('SQL', sql_relative_path, expected_sql_sha256, sql_sha256)
    expected_compiled_sha256 = _parse_optional_sha256(
        entry, 'compiled_sha256', sql_relative_path
    )
    compiled_rel = _parse_optional_nonempty_str(
        entry, 'compiled_path', f"Manifest entry '{sql_relative_path}'"
    )
    compiled_path: Path | None = None
    compiled_text: str | None = None
    compiled_sha256: str | None = None
    if compiled_rel is None:
        if expected_compiled_sha256 is not None:
            raise BundleArtifactMismatchError(
                f"Manifest entry '{sql_relative_path}' declares 'compiled_sha256' without 'compiled_path'."
            )
    else:
        compiled_path = resolve_bundle_path(
            compiled_rel, active, allow_external_absolute=False
        )
        compiled_bytes = compiled_path.read_bytes()
        compiled_sha256 = hashlib.sha256(compiled_bytes).hexdigest()
        _verify_digest(
            'Compiled artifact',
            compiled_rel,
            expected_compiled_sha256,
            compiled_sha256,
        )
        compiled_text = compiled_bytes.decode('utf-8')
    if (
        'metadata' in entry
        and entry['metadata'] is not None
        and not isinstance(entry['metadata'], Mapping)
    ):
        raise BundleArtifactMismatchError(
            f"Manifest entry '{sql_relative_path}' field 'metadata' must be a JSON object."
        )
    raw_metadata = entry.get('metadata')
    metadata = (
        _freeze_mapping(raw_metadata)
        if isinstance(raw_metadata, Mapping)
        else MappingProxyType({})
    )
    return compiled_path, compiled_text, compiled_sha256, metadata


def resolve_paired_bundle_artifacts(
    sql_path: str | Path,
    *,
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
    manifest_path: str | Path | None = None,
    expected_version: str | None = None,
    options: BundleLookupOptions | None = None,
) -> PairedBundleArtifact:
    """Resolve a SQL file and optional manifest/compiled artifact from one bundle.

    Args:
        sql_path: SQL resource path to resolve inside the active bundle.
        context: Optional Airflow runtime context mapping.
        bundle: Optional explicit ``ActiveBundle`` or ``BaseDagBundle`` instance.
        manifest_path: Optional manifest path inside the same bundle.
        expected_version: Optional version pin verified against bundle and manifest.
        options: Optional lookup and verification options.

    Returns:
        A ``PairedBundleArtifact`` containing verified SQL, manifest, and metadata.

    Raises:
        BundleResolutionError: If no active bundle can be resolved.
        BundleArtifactMismatchError: If manifest entries or digests fail validation.
        BundleVersionMismatchError: If versions disagree.
        BundlePathTraversalError: If any artifact path escapes the bundle root.
        BundleResourceNotFoundError: If any required artifact file is missing.
    """
    opts = options or BundleLookupOptions()
    active = resolve_active_bundle(
        context,
        bundle=bundle,
        expected_version=expected_version,
        bundle_manager=opts.bundle_manager,
    )
    if active is None:
        raise BundleResolutionError(
            'No active DAG bundle found to resolve paired SQL and manifest artifacts.'
        )
    raw_sql_path = str(sql_path)
    if opts.append_sql_suffix and not raw_sql_path.endswith('.sql'):
        raw_sql_path = f'{raw_sql_path}.sql'
    caller_dir = derive_bundle_caller_dir(active, opts.caller_dir, context)
    resolved_sql = resolve_bundle_path(
        raw_sql_path,
        active,
        base_path=opts.base_path,
        caller_dir=caller_dir,
        extra_search_dirs=opts.extra_search_dirs,
        allow_external_absolute=False,
    )
    sql_bytes = resolved_sql.read_bytes()
    sql_sha256 = hashlib.sha256(sql_bytes).hexdigest()
    sql_text = sql_bytes.decode('utf-8')
    sql_rel = resolved_sql.relative_to(active.root.resolve()).as_posix()

    manifest: BundleManifest | None = None
    compiled_path: Path | None = None
    compiled_text: str | None = None
    compiled_sha256: str | None = None
    metadata: Mapping[str, Any] = MappingProxyType({})
    if manifest_path is not None:
        manifest = load_bundle_manifest(
            manifest_path,
            active,
            expected_version=expected_version,
            require_version=opts.require_manifest_version,
        )
        entry = manifest.artifacts.get(sql_rel)
        if entry is None:
            if opts.require_manifest_entry:
                raise BundleArtifactMismatchError(
                    f"Manifest '{manifest.relative_path}' is missing artifact entry "
                    f"for '{sql_rel}'."
                )
        else:
            compiled_path, compiled_text, compiled_sha256, metadata = (
                _resolve_manifest_entry_assets(
                    entry,
                    active=active,
                    sql_relative_path=sql_rel,
                    sql_sha256=sql_sha256,
                )
            )
    return PairedBundleArtifact(
        bundle=active,
        sql_path=resolved_sql,
        sql_relative_path=sql_rel,
        sql_text=sql_text,
        sql_sha256=sql_sha256,
        manifest=manifest,
        compiled_path=compiled_path,
        compiled_text=compiled_text,
        compiled_sha256=compiled_sha256,
        metadata=metadata,
    )


def render_bundle_template(
    template_path: str | Path,
    variables: Mapping[str, Any] | None = None,
    *,
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
    manifest_path: str | Path | None = None,
    expected_version: str | None = None,
    options: BundleLookupOptions | None = None,
) -> str:
    """Resolve a bundle-scoped template and render it in a single Jinja pass.

    Args:
        template_path: Template SQL path inside the active bundle.
        variables: Optional Jinja variables passed to ``render_sql_template``.
        context: Optional Airflow runtime context mapping.
        bundle: Optional explicit ``ActiveBundle`` or ``BaseDagBundle`` instance.
        manifest_path: Optional manifest path inside the same bundle.
        expected_version: Optional version pin verified against bundle and manifest.
        options: Optional lookup and verification options.

    Returns:
        Rendered SQL text.
    """
    paired = resolve_paired_bundle_artifacts(
        template_path,
        context=context,
        bundle=bundle,
        manifest_path=manifest_path,
        expected_version=expected_version,
        options=options,
    )
    prefer_compiled = options.prefer_compiled if options is not None else False
    raw = paired.select_sql(prefer_compiled=prefer_compiled)
    from airsql.file import render_sql_template  # noqa: PLC0415

    return render_sql_template(raw, variables)
