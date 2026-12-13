"""SQL file resolution and single-pass Jinja template rendering."""

import inspect
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from jinja2 import Environment, select_autoescape

_DEFAULT_SQL_DIRS: tuple[str, ...] = ('dags/git_sql', 'sql', 'dags/sql')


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
) -> Path:
    """Resolve a SQL file path across absolute, base, caller, and default dirs."""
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
    env = Environment(
        autoescape=select_autoescape(
            enabled_extensions=(),
            default_for_string=False,
            default=False,
        )
    )
    return env.from_string(template_text).render(**dict(variables))


class File:
    """Represents a SQL file with deterministic path lookup and Jinja rendering."""

    def __init__(
        self,
        file_path: str | Path,
        variables: Mapping[str, Any] | None = None,
        base_path: str | Path | None = None,
    ) -> None:
        self.file_path: str | Path = file_path
        self.variables: dict[str, Any] = dict(variables) if variables else {}
        self.base_path: Path | None = Path(base_path) if base_path is not None else None
        self._caller_dir: Path | None = _detect_caller_dir()
        self._content: str | None = None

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

    def read_content(self) -> str:
        """Read and cache the raw SQL file content."""
        if self._content is None:
            resolved = resolve_sql_path(
                self.file_path,
                base_path=self.base_path,
                caller_dir=self._caller_dir,
            )
            self._content = resolved.read_text(encoding='utf-8')
        return self._content

    def render(self, context: Mapping[str, Any] | None = None) -> str:
        """Render the SQL file with merged init variables and runtime context."""
        content = self.read_content()
        merged_vars = {**self.variables, **(context or {})}
        return render_sql_template(content, merged_vars)

    def __str__(self) -> str:
        """Return the rendered SQL content."""
        return self.render()

    def __repr__(self) -> str:
        return f"File(file_path='{self.file_path}')"
