"""Safe artifact loader, SQL security validator, and runtime verifier for dbt."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

from airsql.bundles import (
    ActiveBundle,
    BundleArtifactMismatchError,
    BundleManifest,
    BundlePathTraversalError,
    BundleResolutionError,
    BundleResourceNotFoundError,
    BundleVersionMismatchError,
    load_bundle_manifest,
    resolve_active_bundle,
)
from airsql.dbt.manifest import (
    DbtManifestError,
    DbtManifestGraph,
    DbtModelNode,
    DbtParseOptions,
    DbtSecurityBoundaryError,
    StaleDbtArtifactError,
    UnsupportedDbtFeatureError,
    parse_dbt_manifest,
)

ChecksumMode = Literal['if_present', 'always', 'never']

_SHA256_RE = re.compile(r'^[0-9a-fA-F]{64}$')
_DOLLAR_TAG_RE = re.compile(r'\$([A-Za-z_][A-Za-z0-9_]*)?\$')
_WORD_RE = re.compile(r'[A-Za-z_]+')
_ALLOWED_LEADING_TOKENS: frozenset[str] = frozenset({'SELECT', 'WITH', 'VALUES', '('})
_DISALLOWED_PAREN_KEYWORDS: frozenset[str] = frozenset({
    'INSERT',
    'UPDATE',
    'DELETE',
    'MERGE',
    'CREATE',
    'DROP',
    'ALTER',
    'TRUNCATE',
    'GRANT',
    'REVOKE',
    'COPY',
    'CALL',
    'EXECUTE',
    'VACUUM',
    'ATTACH',
    'DETACH',
    'PRAGMA',
})
_JINJA_MARKERS: tuple[str, ...] = ('{{', '{%', '{#')
_MAX_FUTURE_SKEW_SECONDS = 60.0


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtArtifactLoadOptions:
    """Options governing loading and verification of compiled dbt artifacts."""

    manifest_path: str | Path = 'target/manifest.json'
    bundle: Any | None = None
    bundle_manifest_path: str | Path | None = None
    expected_bundle_version: str | None = None
    require_bundle_manifest_version: bool = False
    require_bundle_manifest_entries: bool = False
    expected_manifest_sha256: str | None = None
    expected_invocation_id: str | None = None
    max_artifact_age_seconds: float | None = None
    verify_source_checksums: ChecksumMode = 'if_present'
    require_compiled_files: bool = True
    parse_options: DbtParseOptions | None = None
    now: datetime | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class CompiledDbtModel:
    """A validated dbt model paired with its verified compiled SQL text."""

    node: DbtModelNode
    compiled_sql: str
    compiled_path: Path | None
    compiled_relative_path: str | None
    compiled_sha256: str


@dataclass(frozen=True, slots=True, kw_only=True)
class LoadedDbtProject:
    """Loaded and verified dbt manifest graph with compiled SQL per model."""

    project_root: Path
    manifest_path: Path
    manifest_relative_path: str
    manifest_sha256: str
    graph: DbtManifestGraph
    compiled_models: Mapping[str, CompiledDbtModel]
    active_bundle: ActiveBundle | None = None
    bundle_manifest: BundleManifest | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class DbtRuntimeVerificationSpec:
    """Spec used at Airflow task runtime to re-verify dbt artifact integrity."""

    manifest_path: str | None = None
    compiled_path: str | None = None
    expected_manifest_sha256: str | None = None
    expected_compiled_sha256: str | None = None
    expected_bundle_version: str | None = None
    bundle_manifest_path: str | None = None
    require_bundle_manifest_version: bool = False
    max_artifact_age_seconds: float | None = None
    project_root: str | Path | None = None
    now: datetime | None = None


@contextmanager
def _translate_bundle_errors() -> Generator[None]:
    """Translate bundle resolution errors into dbt interop errors preserving cause."""
    try:
        yield
    except BundlePathTraversalError as exc:
        raise DbtSecurityBoundaryError(str(exc)) from exc
    except (
        BundleVersionMismatchError,
        BundleArtifactMismatchError,
        BundleResourceNotFoundError,
        BundleResolutionError,
    ) as exc:
        raise StaleDbtArtifactError(str(exc)) from exc


def _validate_max_age(max_age: float | None) -> None:
    """Ensure ``max_artifact_age_seconds`` is a finite non-negative number."""
    if max_age is None:
        return
    if (
        isinstance(max_age, bool)
        or not isinstance(max_age, (int, float))
        or not math.isfinite(max_age)
        or max_age < 0
    ):
        raise ValueError(
            'max_artifact_age_seconds must be a finite non-negative number.'
        )


def _normalize_sha256(value: object, *, label: str, error_cls: type[Exception]) -> str:
    """Validate and lowercase a 64-character hexadecimal SHA-256 digest."""
    if not isinstance(value, str) or _SHA256_RE.fullmatch(value) is None:
        raise error_cls(f'{label} must be a 64-character hex SHA-256 digest.')
    return value.lower()


def _normalize_sql(sql: str) -> str:
    """Normalize line endings and surrounding whitespace for SQL equality checks."""
    return sql.replace('\r\n', '\n').strip()


def _normalize_utc(dt: datetime) -> datetime:
    """Return a timezone-aware UTC datetime."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _resolve_contained_path(
    root: Path,
    raw_path: str | Path,
    *,
    label: str,
) -> Path:
    """Resolve ``raw_path`` strictly inside ``root``, rejecting traversals and symlinks."""
    resolved_root = root.resolve()
    target = Path(raw_path)
    candidate = target if target.is_absolute() else resolved_root / target
    try:
        resolved = candidate.resolve()
    except (OSError, RuntimeError) as exc:
        raise DbtSecurityBoundaryError(
            f"Cannot safely resolve {label} '{raw_path}': {exc}"
        ) from exc
    if not resolved.is_relative_to(resolved_root):
        raise DbtSecurityBoundaryError(
            f"{label} '{raw_path}' escapes root '{resolved_root}'."
        )
    return resolved


def _skip_line_comment(sql: str, pos: int) -> int:
    """Advance past a ``--`` single-line SQL comment."""
    newline = sql.find('\n', pos + 2)
    return len(sql) if newline == -1 else newline + 1


def _skip_block_comment(sql: str, pos: int, model_id: str) -> int:
    """Advance past a possibly nested ``/* ... */`` SQL block comment."""
    idx = pos + 2
    depth = 1
    length = len(sql)
    while idx < length and depth > 0:
        pair = sql[idx : idx + 2]
        if pair == '/*':
            depth += 1
            idx += 2
        elif pair == '*/':
            depth -= 1
            idx += 2
        else:
            idx += 1
    if depth != 0:
        raise DbtSecurityBoundaryError(
            f"Model '{model_id}' contains an unterminated block comment."
        )
    return idx


def _skip_delimited(
    sql: str,
    pos: int,
    quote: str,
    *,
    allow_double_escape: bool,
    model_id: str,
) -> int:
    """Advance past a single-quoted, double-quoted, or backtick-quoted token."""
    idx = pos + 1
    length = len(sql)
    while idx < length:
        if sql[idx] == quote:
            if allow_double_escape and idx + 1 < length and sql[idx + 1] == quote:
                idx += 2
                continue
            return idx + 1
        idx += 1
    raise DbtSecurityBoundaryError(
        f"Model '{model_id}' contains an unterminated {quote} literal or identifier."
    )


def _skip_dollar_quoted(sql: str, pos: int, model_id: str) -> int | None:
    """Advance past a PostgreSQL/DuckDB ``$tag$...$tag$`` dollar-quoted string."""
    match = _DOLLAR_TAG_RE.match(sql, pos)
    if match is None:
        return None
    tag = match.group(0)
    end = sql.find(tag, match.end())
    if end == -1:
        raise DbtSecurityBoundaryError(
            f"Model '{model_id}' contains an unterminated dollar-quoted string '{tag}'."
        )
    return end + len(tag)


def _try_skip_trivia(sql: str, pos: int, model_id: str) -> int | None:
    """Skip whitespace or SQL comments starting at ``pos``."""
    ch = sql[pos]
    if ch.isspace():
        return pos + 1
    if sql.startswith('--', pos):
        return _skip_line_comment(sql, pos)
    if sql.startswith('/*', pos):
        return _skip_block_comment(sql, pos, model_id)
    return None


def _try_skip_literal(sql: str, pos: int, model_id: str) -> int | None:
    """Skip quoted strings, identifiers, or dollar-quoted literals at ``pos``."""
    ch = sql[pos]
    if ch == "'":
        return _skip_delimited(
            sql, pos, "'", allow_double_escape=True, model_id=model_id
        )
    if ch == '"':
        return _skip_delimited(
            sql, pos, '"', allow_double_escape=True, model_id=model_id
        )
    if ch == '`':
        return _skip_delimited(
            sql, pos, '`', allow_double_escape=False, model_id=model_id
        )
    if ch == '$':
        return _skip_dollar_quoted(sql, pos, model_id)
    return None


def _read_leading_token(sql: str, pos: int) -> tuple[str, int]:
    """Read the leading SQL keyword or opening parenthesis at ``pos``."""
    if sql[pos] == '(':
        return '(', pos + 1
    match = _WORD_RE.match(sql, pos)
    if match is not None:
        return match.group(0).upper(), match.end()
    return sql[pos], pos + 1


def _check_disallowed_paren_keyword(sql: str, pos: int, model_id: str) -> None:
    """Reject DDL/DML keywords immediately following an opening parenthesis."""
    idx = pos + 1
    length = len(sql)
    while idx < length:
        next_pos = _try_skip_trivia(sql, idx, model_id)
        if next_pos is None:
            break
        idx = next_pos
    if idx >= length:
        return
    match = _WORD_RE.match(sql, idx)
    if match is None:
        return
    end = match.end()
    if end < length and (sql[end].isalnum() or sql[end] == '_'):
        return
    keyword = match.group(0).upper()
    if keyword in _DISALLOWED_PAREN_KEYWORDS:
        raise DbtSecurityBoundaryError(
            f"Model '{model_id}' contains disallowed parenthesized statement '{keyword}'."
        )


def _scan_compiled_sql(sql: str, model_id: str) -> tuple[str | None, int | None]:
    """Scan compiled SQL and return ``(first_token, trailing_semicolon_pos)``."""
    first_token: str | None = None
    semicolon_pos: int | None = None
    pos = 0
    length = len(sql)
    while pos < length:
        next_pos = _try_skip_trivia(sql, pos, model_id)
        if next_pos is not None:
            pos = next_pos
            continue
        if sql[pos] == ';':
            if semicolon_pos is not None:
                raise DbtSecurityBoundaryError(
                    f"Model '{model_id}' contains multiple SQL statements."
                )
            semicolon_pos = pos
            pos += 1
            continue
        if semicolon_pos is not None:
            raise DbtSecurityBoundaryError(
                f"Model '{model_id}' contains tokens after a trailing semicolon."
            )
        literal_end = _try_skip_literal(sql, pos, model_id)
        if literal_end is not None:
            pos = literal_end
            continue
        if sql[pos] == '(':
            _check_disallowed_paren_keyword(sql, pos, model_id)
        if first_token is None:
            first_token, pos = _read_leading_token(sql, pos)
            continue
        pos += 1
    return first_token, semicolon_pos


def validate_compiled_sql_security(sql: str, *, model_id: str) -> str:
    """Validate compiled dbt SQL is non-empty, Jinja-free, single-statement read SQL.

    Raises:
        StaleDbtArtifactError: If SQL is empty or comment-only.
        UnsupportedDbtFeatureError: If any Jinja marker remains anywhere in SQL.
        DbtSecurityBoundaryError: On multi-statement SQL, DDL/DML, or bad literals.
    """
    if not isinstance(sql, str) or not sql.strip():
        raise StaleDbtArtifactError(
            f"Model '{model_id}' has empty or whitespace-only compiled SQL."
        )
    for marker in _JINJA_MARKERS:
        if marker in sql:
            raise UnsupportedDbtFeatureError(
                f"Model '{model_id}' contains uncompiled Jinja marker '{marker}'."
            )
    first_token, semicolon_pos = _scan_compiled_sql(sql, model_id)
    if first_token is None:
        raise StaleDbtArtifactError(
            f"Model '{model_id}' compiled SQL contains only comments or whitespace."
        )
    if first_token not in _ALLOWED_LEADING_TOKENS:
        raise DbtSecurityBoundaryError(
            f"Model '{model_id}' starts with disallowed SQL token '{first_token}'."
        )
    return sql[:semicolon_pos].strip() if semicolon_pos is not None else sql.strip()


def _verify_bundle_manifest_entry(
    bundle_manifest: BundleManifest | None,
    *,
    relative_path: str,
    actual_sha256: str,
    required: bool,
    label: str,
) -> None:
    """Verify an artifact digest against ``bundle_manifest.artifacts`` when present."""
    if bundle_manifest is None:
        return
    entry = bundle_manifest.artifacts.get(relative_path)
    if entry is None:
        if required:
            raise StaleDbtArtifactError(
                f"Bundle manifest '{bundle_manifest.relative_path}' is missing "
                f"required entry for {label} '{relative_path}'."
            )
        return
    expected = entry.get('sha256')
    if expected is None:
        if required:
            raise StaleDbtArtifactError(
                f"Bundle manifest '{bundle_manifest.relative_path}' entry for "
                f"{label} '{relative_path}' is missing required 'sha256' digest."
            )
        return
    normalized = _normalize_sha256(
        expected,
        label=f"Bundle manifest entry '{relative_path}' sha256",
        error_cls=StaleDbtArtifactError,
    )
    if actual_sha256 != normalized:
        raise StaleDbtArtifactError(
            f"Bundle manifest digest mismatch for {label} '{relative_path}': "
            f"expected '{normalized}', got '{actual_sha256}'."
        )


def _check_artifact_age(
    generated_at: datetime | None,
    *,
    max_age_seconds: float | None,
    now: datetime | None,
) -> None:
    """Fail closed when artifact timestamp is missing, in the future, or expired."""
    if max_age_seconds is None:
        return
    if generated_at is None:
        raise StaleDbtArtifactError(
            'Manifest is missing generated_at required by max_artifact_age_seconds.'
        )
    current = _normalize_utc(now if now is not None else datetime.now(tz=UTC))
    artifact_time = _normalize_utc(generated_at)
    age_seconds = (current - artifact_time).total_seconds()
    if age_seconds < -_MAX_FUTURE_SKEW_SECONDS:
        raise StaleDbtArtifactError(
            f'Manifest generated_at is too far in the future ({-age_seconds:.1f}s ahead).'
        )
    if age_seconds > max_age_seconds:
        raise StaleDbtArtifactError(
            f'Manifest artifact is stale ({age_seconds:.1f}s > {max_age_seconds:.1f}s).'
        )


def _check_manifest_bundle_version(
    manifest_bundle_version: str,
    *,
    expected_bundle_version: str | None,
    active_bundle: ActiveBundle | None,
    bundle_manifest: BundleManifest | None,
) -> None:
    """Verify manifest ``bundle_version`` agrees with pin, bundle, and manifest."""
    if (
        expected_bundle_version is not None
        and manifest_bundle_version != expected_bundle_version
    ):
        raise StaleDbtArtifactError(
            f"Manifest bundle_version '{manifest_bundle_version}' does not match "
            f"expected '{expected_bundle_version}'."
        )
    if (
        active_bundle is not None
        and active_bundle.version is not None
        and manifest_bundle_version != active_bundle.version
    ):
        raise StaleDbtArtifactError(
            f"Manifest bundle_version '{manifest_bundle_version}' conflicts with "
            f"active bundle version '{active_bundle.version}'."
        )
    if (
        bundle_manifest is not None
        and bundle_manifest.bundle_version is not None
        and manifest_bundle_version != bundle_manifest.bundle_version
    ):
        raise StaleDbtArtifactError(
            f"Manifest bundle_version '{manifest_bundle_version}' conflicts with "
            f"bundle manifest version '{bundle_manifest.bundle_version}'."
        )


def _check_version_alignment(
    *,
    manifest_bundle_version: str | None,
    expected_bundle_version: str | None,
    active_bundle: ActiveBundle | None,
    bundle_manifest: BundleManifest | None,
) -> None:
    """Verify bundle versions agree across active bundle, manifests, and pin."""
    if (
        expected_bundle_version is not None
        and active_bundle is not None
        and active_bundle.version != expected_bundle_version
    ):
        actual = (
            'missing' if active_bundle.version is None else f"'{active_bundle.version}'"
        )
        raise StaleDbtArtifactError(
            f'Active bundle version ({actual}) does not match '
            f"expected '{expected_bundle_version}'."
        )
    if manifest_bundle_version is not None:
        _check_manifest_bundle_version(
            manifest_bundle_version,
            expected_bundle_version=expected_bundle_version,
            active_bundle=active_bundle,
            bundle_manifest=bundle_manifest,
        )
    elif expected_bundle_version is not None and active_bundle is None:
        raise StaleDbtArtifactError(
            f"Expected bundle_version '{expected_bundle_version}' cannot be verified "
            'because neither an active bundle nor manifest bundle_version is present.'
        )


def _resolve_roots(
    project_root: str | Path | None,
    opts: DbtArtifactLoadOptions,
) -> tuple[Path, ActiveBundle | None]:
    """Resolve ``project_root`` and optional ``ActiveBundle`` with containment check."""
    active_bundle: ActiveBundle | None = None
    if opts.bundle is not None:
        with _translate_bundle_errors():
            active_bundle = resolve_active_bundle(
                bundle=opts.bundle,
                expected_version=opts.expected_bundle_version,
            )
    if active_bundle is not None:
        bundle_root = active_bundle.root.resolve()
        if project_root is None:
            return bundle_root, active_bundle
        resolved_root = _resolve_contained_path(
            bundle_root, project_root, label='project_root'
        )
        if not resolved_root.is_dir():
            raise StaleDbtArtifactError(
                f"dbt project root does not exist or is not a directory: '{resolved_root}'."
            )
        return resolved_root, active_bundle
    if opts.bundle_manifest_path is not None:
        raise StaleDbtArtifactError(
            'bundle_manifest_path requires options.bundle to be provided.'
        )
    if project_root is None:
        raise DbtManifestError(
            'Either project_root or options.bundle must be provided.'
        )
    resolved_root = Path(project_root).resolve()
    if not resolved_root.is_dir():
        raise StaleDbtArtifactError(
            f"dbt project root does not exist or is not a directory: '{resolved_root}'."
        )
    return resolved_root, None


def _load_manifest_json(raw_bytes: bytes, manifest_rel_path: str) -> Mapping[str, Any]:
    """Decode and parse manifest JSON bytes as a mapping."""
    try:
        parsed = json.loads(raw_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DbtManifestError(
            f"dbt manifest '{manifest_rel_path}' is not valid UTF-8 JSON: {exc}"
        ) from exc
    if not isinstance(parsed, Mapping):
        raise DbtManifestError(
            f"dbt manifest '{manifest_rel_path}' root must be a JSON object."
        )
    return parsed


def _verify_source_checksum(
    node: DbtModelNode,
    *,
    project_root: Path,
    mode: ChecksumMode,
) -> None:
    """Verify the raw SQL source file SHA-256 against the manifest checksum."""
    if mode == 'never':
        return
    algo = node.checksum_algorithm
    expected = node.checksum_value
    if algo is None and expected is None:
        if mode == 'always':
            raise StaleDbtArtifactError(
                f"Model '{node.unique_id}' is missing required source checksum."
            )
        return
    if algo is None or expected is None:
        raise StaleDbtArtifactError(
            f"Model '{node.unique_id}' has an incomplete source checksum entry."
        )
    if algo.lower() != 'sha256':
        raise StaleDbtArtifactError(
            f"Model '{node.unique_id}' uses unsupported checksum algorithm '{algo}'."
        )
    normalized_expected = _normalize_sha256(
        expected,
        label=f"Model '{node.unique_id}' checksum",
        error_cls=StaleDbtArtifactError,
    )
    source_path = _resolve_contained_path(
        project_root,
        node.original_file_path,
        label=f"original_file_path for '{node.unique_id}'",
    )
    if not source_path.is_file():
        if mode == 'if_present':
            return
        raise StaleDbtArtifactError(
            f"Raw source file for model '{node.unique_id}' not found: '{source_path}'."
        )
    actual = hashlib.sha256(source_path.read_bytes()).hexdigest()
    if actual != normalized_expected:
        raise StaleDbtArtifactError(
            f"Raw source checksum mismatch for model '{node.unique_id}': "
            f"expected '{normalized_expected}', got '{actual}'."
        )


def _read_compiled_model_sql(
    node: DbtModelNode,
    *,
    project_root: Path,
    bundle_rel_base: Path,
    bundle_manifest: BundleManifest | None,
    opts: DbtArtifactLoadOptions,
) -> tuple[str, Path | None, str | None, str]:
    """Load and cross-check compiled SQL from file and/or manifest."""
    if not node.compiled:
        raise StaleDbtArtifactError(
            f"Model '{node.unique_id}' is not marked as compiled in manifest."
        )
    resolved_compiled: Path | None = None
    compiled_rel_path: str | None = None
    if node.compiled_path is not None:
        resolved_compiled = _resolve_contained_path(
            project_root,
            node.compiled_path,
            label=f"compiled_path for '{node.unique_id}'",
        )
    if resolved_compiled is not None and resolved_compiled.is_file():
        raw_bytes = resolved_compiled.read_bytes()
        compiled_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        compiled_rel_path = resolved_compiled.relative_to(bundle_rel_base).as_posix()
        _verify_bundle_manifest_entry(
            bundle_manifest,
            relative_path=compiled_rel_path,
            actual_sha256=compiled_sha256,
            required=opts.require_bundle_manifest_entries,
            label=f"compiled SQL for '{node.unique_id}'",
        )
        try:
            file_text = raw_bytes.decode('utf-8')
        except UnicodeDecodeError as exc:
            raise StaleDbtArtifactError(
                f"Compiled SQL for model '{node.unique_id}' is not valid UTF-8: {exc}"
            ) from exc
        if node.compiled_code is not None and _normalize_sql(
            file_text
        ) != _normalize_sql(node.compiled_code):
            raise StaleDbtArtifactError(
                f"Compiled SQL file for model '{node.unique_id}' disagrees with manifest compiled_code."
            )
        return file_text, resolved_compiled, compiled_rel_path, compiled_sha256
    if opts.require_compiled_files:
        raise StaleDbtArtifactError(
            f"Compiled SQL file missing for model '{node.unique_id}' "
            f'(compiled_path={node.compiled_path!r}).'
        )
    if opts.require_bundle_manifest_entries and bundle_manifest is not None:
        raise StaleDbtArtifactError(
            f"Cannot verify bundle manifest entry for model '{node.unique_id}' "
            'because no compiled SQL file exists.'
        )
    if node.compiled_code is None:
        raise StaleDbtArtifactError(
            f"Model '{node.unique_id}' has neither a compiled SQL file nor compiled_code."
        )
    compiled_sha256 = hashlib.sha256(node.compiled_code.encode('utf-8')).hexdigest()
    return node.compiled_code, None, None, compiled_sha256


def _verify_single_file_digest(
    root: Path,
    relative_or_abs_path: str | Path,
    *,
    expected_sha256: str | None,
    bundle_manifest: BundleManifest | None,
    label: str,
) -> tuple[bytes, str]:
    """Read a root-contained file and verify expected and bundle manifest digests."""
    resolved = _resolve_contained_path(root, relative_or_abs_path, label=label)
    if not resolved.is_file():
        raise StaleDbtArtifactError(
            f"{label} does not exist or is not a file: '{resolved}'."
        )
    raw_bytes = resolved.read_bytes()
    actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    rel_path = resolved.relative_to(root.resolve()).as_posix()
    if expected_sha256 is not None:
        expected = _normalize_sha256(
            expected_sha256,
            label=f'expected_{label}_sha256',
            error_cls=DbtManifestError,
        )
        if actual_sha256 != expected:
            raise StaleDbtArtifactError(
                f"SHA-256 mismatch for {label} '{rel_path}': "
                f"expected '{expected}', got '{actual_sha256}'."
            )
    _verify_bundle_manifest_entry(
        bundle_manifest,
        relative_path=rel_path,
        actual_sha256=actual_sha256,
        required=False,
        label=label,
    )
    return raw_bytes, rel_path


def _check_runtime_manifest_metadata(
    raw_bytes: bytes,
    rel_path: str,
    spec: DbtRuntimeVerificationSpec,
    active_bundle: ActiveBundle | None,
    bundle_manifest: BundleManifest | None,
) -> None:
    """Re-verify manifest age and bundle version alignment at runtime."""
    parsed = _load_manifest_json(raw_bytes, rel_path)
    meta = parsed.get('metadata')
    meta_map: Mapping[str, Any] = meta if isinstance(meta, Mapping) else {}
    generated_at_raw = meta_map.get('generated_at')
    generated_at: datetime | None = None
    if generated_at_raw is not None:
        if not isinstance(generated_at_raw, str):
            raise StaleDbtArtifactError(
                "Manifest metadata field 'generated_at' must be an ISO 8601 string."
            )
        try:
            generated_at = _normalize_utc(datetime.fromisoformat(generated_at_raw))
        except ValueError as exc:
            raise StaleDbtArtifactError(
                f"Manifest metadata field 'generated_at' is invalid: '{generated_at_raw}'."
            ) from exc
    _check_artifact_age(
        generated_at,
        max_age_seconds=spec.max_artifact_age_seconds,
        now=spec.now,
    )
    raw_version = parsed.get('bundle_version')
    if raw_version is None:
        raw_version = meta_map.get('bundle_version')
    if raw_version is not None and not isinstance(raw_version, str):
        raise StaleDbtArtifactError("Manifest field 'bundle_version' must be a string.")
    _check_version_alignment(
        manifest_bundle_version=raw_version,
        expected_bundle_version=spec.expected_bundle_version,
        active_bundle=active_bundle,
        bundle_manifest=bundle_manifest,
    )


def load_dbt_project(
    project_root: str | Path | None = None,
    *,
    options: DbtArtifactLoadOptions | None = None,
) -> LoadedDbtProject:
    """Load, validate, and security-check a compiled dbt project.

    Args:
        project_root: Path to the dbt project root (optional when ``options.bundle``
            is set). Must stay within the active bundle root if both are provided.
        options: Artifact resolution, integrity, freshness, and parsing options.

    Returns:
        A ``LoadedDbtProject`` containing the validated graph and compiled SQL.

    Raises:
        DbtManifestError: On malformed JSON/manifest structure or bad digests.
        UnsupportedDbtArtifactVersionError: On unsupported manifest schema versions.
        UnsupportedDbtFeatureError: On unsupported features, macros, tests, or Jinja.
        StaleDbtArtifactError: On missing/stale/uncompiled/mismatched artifacts.
        DbtSecurityBoundaryError: On path traversal, symlink escape, or unsafe SQL.
    """
    opts = options or DbtArtifactLoadOptions()
    _validate_max_age(opts.max_artifact_age_seconds)
    resolved_root, active_bundle = _resolve_roots(project_root, opts)
    bundle_rel_base = (
        active_bundle.root.resolve() if active_bundle is not None else resolved_root
    )
    manifest_file = _resolve_contained_path(
        resolved_root, opts.manifest_path, label='manifest_path'
    )
    if not manifest_file.is_file():
        raise StaleDbtArtifactError(
            f"dbt manifest file does not exist: '{manifest_file}'."
        )
    manifest_rel_path = manifest_file.relative_to(bundle_rel_base).as_posix()
    raw_bytes = manifest_file.read_bytes()
    manifest_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    if opts.expected_manifest_sha256 is not None:
        expected_sha = _normalize_sha256(
            opts.expected_manifest_sha256,
            label='expected_manifest_sha256',
            error_cls=DbtManifestError,
        )
        if manifest_sha256 != expected_sha:
            raise StaleDbtArtifactError(
                f"Manifest SHA-256 mismatch for '{manifest_rel_path}': "
                f"expected '{expected_sha}', got '{manifest_sha256}'."
            )
    bundle_manifest: BundleManifest | None = None
    if opts.bundle_manifest_path is not None and active_bundle is not None:
        with _translate_bundle_errors():
            bundle_manifest = load_bundle_manifest(
                opts.bundle_manifest_path,
                active_bundle,
                expected_version=opts.expected_bundle_version,
                require_version=opts.require_bundle_manifest_version,
            )
    _verify_bundle_manifest_entry(
        bundle_manifest,
        relative_path=manifest_rel_path,
        actual_sha256=manifest_sha256,
        required=opts.require_bundle_manifest_entries,
        label='manifest',
    )
    parsed = _load_manifest_json(raw_bytes, manifest_rel_path)
    graph = parse_dbt_manifest(parsed, options=opts.parse_options)
    _check_version_alignment(
        manifest_bundle_version=graph.metadata.bundle_version,
        expected_bundle_version=opts.expected_bundle_version,
        active_bundle=active_bundle,
        bundle_manifest=bundle_manifest,
    )
    if (
        opts.expected_invocation_id is not None
        and graph.metadata.invocation_id != opts.expected_invocation_id
    ):
        raise StaleDbtArtifactError(
            f"Manifest invocation_id '{graph.metadata.invocation_id}' does not match "
            f"expected '{opts.expected_invocation_id}'."
        )
    _check_artifact_age(
        graph.metadata.generated_at,
        max_age_seconds=opts.max_artifact_age_seconds,
        now=opts.now,
    )
    compiled_models: dict[str, CompiledDbtModel] = {}
    for model_id in graph.topological_order:
        node = graph.models[model_id]
        raw_compiled, compiled_path, compiled_rel_path, compiled_sha256 = (
            _read_compiled_model_sql(
                node,
                project_root=resolved_root,
                bundle_rel_base=bundle_rel_base,
                bundle_manifest=bundle_manifest,
                opts=opts,
            )
        )
        _verify_source_checksum(
            node,
            project_root=resolved_root,
            mode=opts.verify_source_checksums,
        )
        validated_sql = validate_compiled_sql_security(raw_compiled, model_id=model_id)
        compiled_models[model_id] = CompiledDbtModel(
            node=node,
            compiled_sql=validated_sql,
            compiled_path=compiled_path,
            compiled_relative_path=compiled_rel_path,
            compiled_sha256=compiled_sha256,
        )
    return LoadedDbtProject(
        project_root=resolved_root,
        manifest_path=manifest_file,
        manifest_relative_path=manifest_rel_path,
        manifest_sha256=manifest_sha256,
        graph=graph,
        compiled_models=MappingProxyType(compiled_models),
        active_bundle=active_bundle,
        bundle_manifest=bundle_manifest,
    )


def _resolve_runtime_verification_root(
    spec: DbtRuntimeVerificationSpec,
    active_bundle: ActiveBundle | None,
) -> tuple[Path | None, BundleManifest | None]:
    """Resolve verification root and optional bundle manifest for runtime checks."""
    if active_bundle is None:
        if (
            spec.expected_bundle_version is not None
            or spec.bundle_manifest_path is not None
        ):
            raise StaleDbtArtifactError(
                'Runtime verification requires an active DAG bundle when '
                'expected_bundle_version or bundle_manifest_path is set.'
            )
        if spec.project_root is None:
            return None, None
        verify_root = Path(spec.project_root).resolve()
        if not verify_root.is_dir():
            raise StaleDbtArtifactError(
                f"dbt project root does not exist: '{verify_root}'."
            )
        return verify_root, None
    verify_root = active_bundle.root.resolve()
    if spec.project_root is not None and not Path(spec.project_root).is_absolute():
        resolved_proj = _resolve_contained_path(
            verify_root, spec.project_root, label='project_root'
        )
        if not resolved_proj.is_dir():
            raise StaleDbtArtifactError(
                f"dbt project root does not exist: '{resolved_proj}'."
            )
    bundle_manifest: BundleManifest | None = None
    if spec.bundle_manifest_path is not None:
        with _translate_bundle_errors():
            bundle_manifest = load_bundle_manifest(
                spec.bundle_manifest_path,
                active_bundle,
                expected_version=spec.expected_bundle_version,
                require_version=spec.require_bundle_manifest_version,
            )
    return verify_root, bundle_manifest


def verify_dbt_runtime_artifacts(
    spec: DbtRuntimeVerificationSpec,
    *,
    context: Mapping[str, Any] | None = None,
) -> ActiveBundle | None:
    """Re-verify dbt manifest and compiled SQL integrity at Airflow task runtime.

    Args:
        spec: Digest, version, freshness, and path verification specification.
        context: Optional Airflow task context mapping for active bundle lookup.

    Returns:
        The resolved ``ActiveBundle`` when running under a bundle, else ``None``.

    Raises:
        DbtSecurityBoundaryError: If any path escapes its permitted root.
        StaleDbtArtifactError: If a required bundle, file, digest, or freshness check fails.
    """
    _validate_max_age(spec.max_artifact_age_seconds)
    with _translate_bundle_errors():
        active_bundle = resolve_active_bundle(
            context,
            expected_version=spec.expected_bundle_version,
        )
    verify_root, bundle_manifest = _resolve_runtime_verification_root(
        spec, active_bundle
    )
    if verify_root is None:
        return None
    if spec.manifest_path is not None:
        raw_bytes, rel_path = _verify_single_file_digest(
            verify_root,
            spec.manifest_path,
            expected_sha256=spec.expected_manifest_sha256,
            bundle_manifest=bundle_manifest,
            label='manifest',
        )
        if (
            spec.max_artifact_age_seconds is not None
            or spec.expected_bundle_version is not None
            or active_bundle is not None
        ):
            _check_runtime_manifest_metadata(
                raw_bytes, rel_path, spec, active_bundle, bundle_manifest
            )
    if spec.compiled_path is not None:
        _verify_single_file_digest(
            verify_root,
            spec.compiled_path,
            expected_sha256=spec.expected_compiled_sha256,
            bundle_manifest=bundle_manifest,
            label='compiled',
        )
    return active_bundle
