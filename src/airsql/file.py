"""SQL file resolution and single-pass Jinja template rendering."""

import inspect
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from minijinja import Environment

from airsql.bundles import (
    BundleLookupOptions,
    PairedBundleArtifact,
    derive_bundle_caller_dir,
    resolve_active_bundle,
    resolve_bundle_path,
    resolve_paired_bundle_artifacts,
)

_DEFAULT_SQL_DIRS: tuple[str, ...] = ('dags/git_sql', 'sql', 'dags/sql')
MINIJINJA_ENV = Environment(undefined_behavior='strict')


def _detect_caller_dir() -> Path | None:
    """Return directory of the first caller frame outside this module."""
    frame = inspect.currentframe()
    caller_frame = frame
    try:
        while caller_frame is not None:
            caller_frame = caller_frame.f_back
            if caller_frame is not None and caller_frame.f_code.co_filename != __file__:
                return Path(caller_frame.f_code.co_filename).resolve().parent
    finally:
        del frame, caller_frame
    return None


def resolve_sql_path(
    file_path: str | Path,
    *,
    base_path: Path | None = None,
    caller_dir: Path | None = None,
    extra_search_dirs: Sequence[Path | str] = (),
    context: Mapping[str, Any] | None = None,
    bundle: Any | None = None,  # noqa: ANN401
) -> Path:
    """Resolve a SQL file path across bundle, absolute, base, caller, and default dirs."""
    if context is not None or bundle is not None:
        active = resolve_active_bundle(context, bundle=bundle)
        if active is not None:
            effective_caller_dir = derive_bundle_caller_dir(active, caller_dir, context)
            return resolve_bundle_path(
                file_path,
                active,
                base_path=base_path,
                caller_dir=effective_caller_dir,
                extra_search_dirs=extra_search_dirs,
                allow_external_absolute=True,
            )

    target = Path(file_path)
    if target.is_absolute():
        if target.exists():
            return target
        raise FileNotFoundError(f'SQL file not found: {target}')

    search_dirs: list[Path] = []
    if base_path is not None:
        search_dirs.append(base_path)
    if caller_dir is not None:
        search_dirs.append(caller_dir)
    search_dirs.extend(Path(entry) for entry in extra_search_dirs)
    search_dirs.extend(Path(entry) for entry in _DEFAULT_SQL_DIRS)

    for directory in search_dirs:
        candidate = directory / target
        if candidate.exists():
            return candidate

    searched = ', '.join(str(directory) for directory in search_dirs)
    raise FileNotFoundError(f'SQL file not found: {file_path}. Searched in: {searched}')


def render_sql_template(
    template_text: str,
    variables: Mapping[str, Any] | None = None,
) -> str:
    """Render SQL template text in a single Jinja pass without HTML escaping."""
    if not variables:
        return template_text
    return MINIJINJA_ENV.render_str(
        template_text, **{str(k): v for k, v in variables.items()}
    )


class File:
    """Represents a SQL file with deterministic path lookup and Jinja rendering."""

    def __init__(
        self,
        file_path: str | Path,
        variables: Mapping[str, Any] | None = None,
        base_path: str | Path | None = None,
        *,
        manifest_path: str | Path | None = None,
        require_manifest_version: bool = False,
        prefer_compiled: bool = False,
    ) -> None:
        self.file_path: str | Path = file_path
        self.variables: dict[str, Any] = dict(variables) if variables else {}
        self.base_path: Path | None = Path(base_path) if base_path is not None else None
        self.manifest_path: Path | None = (
            Path(manifest_path) if manifest_path is not None else None
        )
        self.require_manifest_version: bool = require_manifest_version
        self.prefer_compiled: bool = prefer_compiled
        self._caller_dir: Path | None = _detect_caller_dir()
        self._content: str | None = None
        self._last_bundle_artifact: PairedBundleArtifact | None = None

    @property
    def full_path(self) -> Path:
        """Return the expected full path to the SQL file."""
        target = Path(self.file_path)
        if target.is_absolute():
            return target
        if self.base_path is not None:
            return self.base_path / target
        if self._caller_dir is not None and (self._caller_dir / target).exists():
            return self._caller_dir / target
        return Path('sql') / target

    def resolve_bundle_artifact(
        self,
        context: Mapping[str, Any] | None = None,
        *,
        bundle: Any | None = None,  # noqa: ANN401
    ) -> PairedBundleArtifact:
        """Resolve and verify this SQL file paired with its bundle manifest."""
        paired = resolve_paired_bundle_artifacts(
            self.file_path,
            context=context,
            bundle=bundle,
            manifest_path=self.manifest_path,
            options=BundleLookupOptions(
                base_path=self.base_path,
                caller_dir=self._caller_dir,
                require_manifest_version=self.require_manifest_version,
                prefer_compiled=self.prefer_compiled,
            ),
        )
        self._last_bundle_artifact = paired
        return paired

    def read_content(
        self,
        context: Mapping[str, Any] | None = None,
        *,
        bundle: Any | None = None,  # noqa: ANN401
    ) -> str:
        """Read raw SQL content, bypassing cache for bundle or manifest lookups."""
        if self.manifest_path is not None:
            paired = self.resolve_bundle_artifact(context=context, bundle=bundle)
            return paired.select_sql(prefer_compiled=self.prefer_compiled)
        if context is not None or bundle is not None:
            resolved = resolve_sql_path(
                self.file_path,
                base_path=self.base_path,
                caller_dir=self._caller_dir,
                context=context,
                bundle=bundle,
            )
            return resolved.read_text(encoding='utf-8')
        if self._content is None:
            resolved = resolve_sql_path(
                self.file_path,
                base_path=self.base_path,
                caller_dir=self._caller_dir,
            )
            self._content = resolved.read_text(encoding='utf-8')
        return self._content

    def render(
        self,
        context: Mapping[str, Any] | None = None,
        *,
        bundle: Any | None = None,  # noqa: ANN401
    ) -> str:
        """Render the SQL file with merged init variables and runtime context."""
        content = self.read_content(context=context, bundle=bundle)
        merged_vars = {**self.variables, **(context or {})}
        return render_sql_template(content, merged_vars)

    def __str__(self) -> str:
        """Return the rendered SQL content."""
        return self.render()

    def __repr__(self) -> str:
        return f"File(file_path='{self.file_path}')"
