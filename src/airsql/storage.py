"""Portable ``airflow.sdk.ObjectStoragePath`` streaming I/O boundary.

This module intentionally avoids eager imports of cloud provider packages
(``google``, ``gcsfs``, ``s3fs``, ``adlfs``, ``boto3``, ``azure``, or
``airflow.providers.*``). Cloud filesystems are resolved lazily at runtime
when an operation accesses the underlying storage.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import io
import logging
import os
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import IO, TYPE_CHECKING, Any, Self, TypeGuard, cast
from urllib.parse import urlsplit, urlunsplit

from airflow.sdk import ObjectStoragePath

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
    from types import TracebackType

__all__ = [
    'SCHEME_PROVIDERS',
    'SUPPORTED_SCHEMES',
    'MissingStorageProviderError',
    'ObjectOwnershipToken',
    'ObjectStorageHookAdapter',
    'StoragePathLike',
    'StorageSchemeInfo',
    'build_read_adapter',
    'build_write_adapter',
    'cleanup_owned_objects',
    'coerce_storage_path',
    'delete_owned_object',
    'expand_storage_paths',
    'has_custom_attached_fs',
    'is_gcs_path',
    'is_object_storage_path',
    'normalize_scheme',
    'object_exists',
    'object_size',
    'open_read',
    'open_write',
    'parse_storage_path',
    'resolve_filesystem',
    'resolve_storage_path',
    'to_asset_uri',
    'to_gcs_uri',
    'verify_object_ownership',
]

type StoragePathLike = ObjectStoragePath | str | Path
type _StrList = list[str]

_logger = logging.getLogger(__name__)
_COPY_CHUNK_SIZE = 4 * 1024 * 1024
_HASH_CHUNK_SIZE = 1024 * 1024
_GCS_SCHEMES = frozenset({'gs', 'gcs'})
_WILDCARD_CHARS = ('*', '?', '[')
_GENERATION_KEYS = (
    'generation',
    'version_id',
    'versionId',
    'VersionId',
    'etag',
    'ETag',
    'md5Hash',
)
_MISSING_FS_MARKERS = (
    'No filesystem registered for scheme',
    'No attached filesystem found',
    'Unsupported filesystem',
)


@dataclass(frozen=True, slots=True)
class StorageSchemeInfo:
    """Metadata describing the provider and filesystem needed for a URI scheme."""

    scheme: str
    provider_package: str | None
    filesystem_package: str | None
    airsql_extra: str | None
    native_gcs: bool = False
    native_bigquery_uri: bool = False
    install_hint: str = ''


def _google_info(scheme: str) -> StorageSchemeInfo:
    return StorageSchemeInfo(
        scheme=scheme,
        provider_package='apache-airflow-providers-google',
        filesystem_package='gcsfs',
        airsql_extra='google',
        native_gcs=True,
        native_bigquery_uri=True,
        install_hint='uv add "airsql[google]" (or pip install "airsql[google]")',
    )


def _aws_info(scheme: str) -> StorageSchemeInfo:
    return StorageSchemeInfo(
        scheme=scheme,
        provider_package='apache-airflow-providers-amazon',
        filesystem_package='s3fs',
        airsql_extra=None,
        install_hint=(
            'uv add apache-airflow-providers-amazon s3fs '
            '(or pip install "apache-airflow-providers-amazon[s3fs]")'
        ),
    )


def _azure_info(scheme: str) -> StorageSchemeInfo:
    return StorageSchemeInfo(
        scheme=scheme,
        provider_package='apache-airflow-providers-microsoft-azure',
        filesystem_package='adlfs',
        airsql_extra=None,
        install_hint=(
            'uv add apache-airflow-providers-microsoft-azure adlfs '
            '(or pip install "apache-airflow-providers-microsoft-azure" adlfs)'
        ),
    )


SCHEME_PROVIDERS: Mapping[str, StorageSchemeInfo] = MappingProxyType({
    'file': StorageSchemeInfo(
        scheme='file',
        provider_package=None,
        filesystem_package='fsspec',
        airsql_extra=None,
        install_hint='Built-in local filesystem (no extra cloud provider required).',
    ),
    'gs': _google_info('gs'),
    'gcs': _google_info('gcs'),
    's3': _aws_info('s3'),
    's3a': _aws_info('s3a'),
    'abfs': _azure_info('abfs'),
    'abfss': _azure_info('abfss'),
    'wasb': _azure_info('wasb'),
    'wasbs': _azure_info('wasbs'),
    'az': _azure_info('az'),
    'memory': StorageSchemeInfo(
        scheme='memory',
        provider_package=None,
        filesystem_package='fsspec',
        airsql_extra=None,
        install_hint=(
            "Register via airflow.sdk.io.attach('memory', fs=MemoryFileSystem())"
        ),
    ),
})

SUPPORTED_SCHEMES: frozenset[str] = frozenset(SCHEME_PROVIDERS)


class MissingStorageProviderError(ImportError):
    """Raised when a scheme's provider or filesystem backend is unavailable."""

    def __init__(
        self,
        scheme: str,
        *,
        missing_module: str | None = None,
        cause: BaseException | None = None,
    ) -> None:
        normalized = scheme.lower() or 'file'
        info = SCHEME_PROVIDERS.get(normalized)
        self.scheme = normalized
        self.provider_package = info.provider_package if info is not None else None
        self.filesystem_package = info.filesystem_package if info is not None else None
        self.airsql_extra = info.airsql_extra if info is not None else None
        self.install_hint = (
            info.install_hint
            if info is not None
            else (
                f"Register a filesystem via airflow.sdk.io.attach('{normalized}', fs=...)"
            )
        )
        message = self._build_message(info, missing_module=missing_module, cause=cause)
        super().__init__(message, name=missing_module or self.filesystem_package)

    def _build_message(
        self,
        info: StorageSchemeInfo | None,
        *,
        missing_module: str | None,
        cause: BaseException | None,
    ) -> str:
        detail = f' ({cause})' if cause is not None else ''
        if info is None:
            return (
                f'No filesystem provider is available for storage scheme '
                f"'{self.scheme}://'{detail}. {self.install_hint}"
            )
        packages = [
            pkg
            for pkg in (self.provider_package, self.filesystem_package)
            if pkg is not None
        ]
        joined = ' / '.join(packages)
        if missing_module and joined and missing_module not in joined:
            target = f"'{missing_module}' (required by {joined})"
        else:
            fallback = missing_module or joined or self.scheme
            target = f"'{fallback}'"
        return (
            f"Storage scheme '{self.scheme}://' requires {target}, "
            f'which is not available{detail}. Install with: {self.install_hint}'
        )


def is_object_storage_path(value: object) -> TypeGuard[ObjectStoragePath]:
    """Return True when ``value`` is an ``airflow.sdk.ObjectStoragePath``."""
    return isinstance(value, ObjectStoragePath)


def normalize_scheme(path: ObjectStoragePath) -> str:
    """Return the lowercased URI scheme for ``path`` (defaulting to ``'file'``)."""
    return (path.protocol or 'file').lower()


def is_gcs_path(path: ObjectStoragePath) -> bool:
    """Return True when ``path`` uses the ``gs://`` or ``gcs://`` scheme."""
    return normalize_scheme(path) in _GCS_SCHEMES


def _construct_uri_path(uri: str, scheme: str) -> ObjectStoragePath:
    try:
        return ObjectStoragePath(uri)
    except ValueError as exc:
        if any(marker in str(exc) for marker in _MISSING_FS_MARKERS):
            raise MissingStorageProviderError(scheme, cause=exc) from exc
        raise


def parse_storage_path(value: StoragePathLike) -> tuple[ObjectStoragePath, str | None]:
    """Parse ``value`` without triggering Airflow's eager ``_inject_authenticated_fs``.

    Strips any embedded ``conn_id@`` authority from URI strings before constructing
    ``ObjectStoragePath`` and returns ``(path, conn_id)`` so callers can defer
    connection/filesystem resolution until runtime via :func:`resolve_storage_path`.
    """
    if isinstance(value, ObjectStoragePath):
        return (value, value.conn_id)
    if isinstance(value, Path):
        return (ObjectStoragePath(str(value), protocol='file'), None)
    if isinstance(value, str):
        if not value.strip():
            raise ValueError('Storage path must not be empty')
        if '://' not in value:
            return (ObjectStoragePath(value, protocol='file'), None)
        parsed = urlsplit(value)
        userinfo, have_info, hostinfo = parsed.netloc.rpartition('@')
        if have_info:
            conn_id: str | None = userinfo or None
            sanitized_uri = urlunsplit(parsed._replace(netloc=hostinfo))
        else:
            conn_id = None
            sanitized_uri = value
        scheme = parsed.scheme or value.split('://', 1)[0]
        return (_construct_uri_path(sanitized_uri, scheme), conn_id)
    raise TypeError(
        f'Expected ObjectStoragePath, str, or Path, got {type(value).__name__}'
    )


def coerce_storage_path(value: StoragePathLike) -> ObjectStoragePath:
    """Coerce ``value`` to ``ObjectStoragePath`` syntactically.

    Never accesses ``.fs`` and never passes ``conn_id`` for plain strings without
    an embedded ``conn_id@`` authority. Note that passing a string containing
    ``conn_id@`` triggers Airflow's eager ``_inject_authenticated_fs``;
    DAG-parse-time callers should use :func:`parse_storage_path` and defer
    :func:`resolve_storage_path` to runtime.
    """
    if isinstance(value, ObjectStoragePath):
        return value
    if isinstance(value, Path):
        return ObjectStoragePath(str(value), protocol='file')
    if isinstance(value, str):
        if not value.strip():
            raise ValueError('Storage path must not be empty')
        if '://' not in value:
            return ObjectStoragePath(value, protocol='file')
        return _construct_uri_path(value, value.split('://', 1)[0])
    raise TypeError(
        f'Expected ObjectStoragePath, str, or Path, got {type(value).__name__}'
    )


def to_gcs_uri(path: ObjectStoragePath) -> str:
    """Normalize a GCS path to ``gs://<bucket>/<key>`` without ``conn_id@``."""
    if not is_gcs_path(path):
        raise ValueError(
            f"Expected a GCS path (gs:// or gcs://), got '{normalize_scheme(path)}://'"
        )
    bucket = path.bucket
    key = path.key
    if not bucket or not key:
        raise ValueError(f'GCS path must include both bucket and key: {path.as_uri()}')
    return f'gs://{bucket}/{key}'


def to_asset_uri(path: ObjectStoragePath) -> str:
    """Return the canonical asset URI for ``path``, stripping any ``conn_id@``."""
    if is_gcs_path(path) and path.bucket and path.key:
        return to_gcs_uri(path)
    return path.as_uri()


def _extra_storage_options(path: ObjectStoragePath) -> dict[str, Any]:
    opts = path.storage_options
    if not opts:
        return {}
    return {k: v for k, v in opts.items() if k != 'conn_id'}


def _read_store_cache() -> Mapping[str, Any] | None:
    try:
        store_mod = importlib.import_module('airflow.sdk.io.store')
    except ImportError:
        return None
    cache = getattr(store_mod, '_STORE_CACHE', None)
    return cache if isinstance(cache, Mapping) else None


def has_custom_attached_fs(
    path: ObjectStoragePath,
    *,
    conn_id: str | None = None,
) -> bool:
    """Return True when ``path`` uses non-default storage options or a custom fs.

    Performs only a read-only inspection of Airflow's ``_STORE_CACHE`` and
    never accesses ``ObjectStore.fs`` or mutates cached stores. Native
    filesystem detection is GCS-specific (``gs://``/``gcs://``).
    """
    opts = path.storage_options or {}
    if any(k != 'conn_id' and v is not None for k, v in opts.items()):
        return True
    cache = _read_store_cache()
    if cache is None:
        return False
    proto = normalize_scheme(path)
    eff_conn = path.conn_id or conn_id
    alias = f'{proto}-{eff_conn}' if eff_conn else proto
    store = cache.get(alias)
    if store is None:
        return False
    cached_fs = store.__dict__.get('fs')
    if cached_fs is None:
        return False
    fs_cls = type(cached_fs)
    is_native_gcs = fs_cls.__name__ == 'GCSFileSystem' or fs_cls.__module__.startswith(
        'gcsfs'
    )
    return not is_native_gcs


def resolve_storage_path(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
) -> ObjectStoragePath:
    """Parse ``path`` and attach ``conn_id`` only when not already embedded."""
    parsed_path, embedded_conn = parse_storage_path(path)
    eff_conn = embedded_conn or conn_id
    if eff_conn and parsed_path.conn_id != eff_conn:
        extra_opts = _extra_storage_options(parsed_path)
        return ObjectStoragePath(parsed_path.as_uri(), conn_id=eff_conn, **extra_opts)
    return parsed_path


def resolve_filesystem(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
) -> tuple[ObjectStoragePath, Any]:
    """Resolve ``path`` and its backing fsspec filesystem at runtime."""
    resolved = resolve_storage_path(path, conn_id=conn_id)
    scheme = normalize_scheme(resolved)
    try:
        fs = resolved.fs
    except MissingStorageProviderError:
        raise
    except ImportError as exc:
        raise MissingStorageProviderError(
            scheme,
            missing_module=getattr(exc, 'name', None),
            cause=exc,
        ) from exc
    except ValueError as exc:
        msg = str(exc)
        if any(marker in msg for marker in _MISSING_FS_MARKERS):
            raise MissingStorageProviderError(scheme, cause=exc) from exc
        raise
    except Exception as exc:
        if type(exc).__name__ == 'AirflowOptionalProviderFeatureException':
            raise MissingStorageProviderError(scheme, cause=exc) from exc
        raise
    return resolved, fs


def _is_directory(fs: object, raw_match: str) -> bool:
    isdir_fn = getattr(fs, 'isdir', None)
    if callable(isdir_fn):
        try:
            if isdir_fn(raw_match):
                return True
        except (FileNotFoundError, OSError):
            pass
    info_fn = getattr(fs, 'info', None)
    if callable(info_fn):
        try:
            info = info_fn(raw_match)
            if isinstance(info, Mapping) and info.get('type') == 'directory':
                return True
        except (FileNotFoundError, OSError):
            pass
    return False


def _reconstruct_match_path(
    resolved: ObjectStoragePath,
    raw_match: str,
) -> ObjectStoragePath:
    scheme = normalize_scheme(resolved)
    if scheme in {'file', 'memory'} or resolved.as_uri().startswith(f'{scheme}:///'):
        p_str = raw_match if raw_match.startswith('/') else f'/{raw_match}'
        uri = f'{scheme}://{p_str}'
    else:
        uri = f'{scheme}://{raw_match.lstrip("/")}'
    extra_opts = _extra_storage_options(resolved)
    if resolved.conn_id:
        return ObjectStoragePath(uri, conn_id=resolved.conn_id, **extra_opts)
    return ObjectStoragePath(uri, **extra_opts)


def expand_storage_paths(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
) -> list[ObjectStoragePath]:
    """Expand a wildcard storage path via ``fs.glob``, skipping directories."""
    resolved, fs = resolve_filesystem(path, conn_id=conn_id)
    if not any(ch in resolved.path for ch in _WILDCARD_CHARS):
        return [resolved]
    matches: list[ObjectStoragePath] = []
    for raw_match in fs.glob(resolved.path):
        match_str = str(raw_match)
        if _is_directory(fs, match_str):
            continue
        matches.append(_reconstruct_match_path(resolved, match_str))
    matches.sort(key=lambda item: item.as_uri())
    if not matches:
        if _fs_exists(fs, resolved) and not _is_directory(fs, resolved.path):
            return [resolved]
        raise FileNotFoundError(f'No objects matched {resolved.as_uri()}')
    return matches


def _fs_exists(fs: object, path: ObjectStoragePath) -> bool:
    exists_fn = getattr(fs, 'exists', None)
    if callable(exists_fn):
        return bool(exists_fn(path.path))
    return bool(path.exists())


def object_exists(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
) -> bool:
    """Return True if the object at ``path`` exists."""
    resolved, fs = resolve_filesystem(path, conn_id=conn_id)
    return _fs_exists(fs, resolved)


def object_size(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
) -> int:
    """Return the size in bytes of the object at ``path``."""
    resolved, fs = resolve_filesystem(path, conn_id=conn_id)
    info = fs.info(resolved.path)
    if isinstance(info, Mapping):
        size = info.get('size')
        if size is not None:
            return int(size)
    return int(resolved.stat().st_size)


def _unwrap_raw(wrapper: object) -> object:
    return getattr(wrapper, '_obj', wrapper)


def _extract_generation(info: object) -> object | None:
    if not isinstance(info, Mapping):
        return None
    for key in _GENERATION_KEYS:
        value = info.get(key)
        if value is not None:
            return value
    return None


def _safe_probe_generation(fs: object, raw_path: str) -> object | None:
    info_fn = getattr(fs, 'info', None)
    if not callable(info_fn):
        return None
    try:
        info = info_fn(raw_path)
    except (FileNotFoundError, OSError, NotImplementedError, KeyError):
        return None
    return _extract_generation(info)


def _extract_inode(raw: object) -> tuple[int, int] | None:
    fileno_fn = getattr(raw, 'fileno', None)
    if not callable(fileno_fn):
        return None
    try:
        fd = fileno_fn()
        st = os.fstat(fd)
    except (AttributeError, OSError, ValueError, io.UnsupportedOperation, TypeError):
        return None
    return (st.st_dev, st.st_ino)


def _stream_sha256_file(path_str: str) -> str:
    hasher = hashlib.sha256()
    with Path(path_str).open('rb') as handle:
        while chunk := handle.read(_HASH_CHUNK_SIZE):
            hasher.update(chunk)
    return hasher.hexdigest()


def _stream_sha256_fs(fs: object, path_str: str) -> str:
    hasher = hashlib.sha256()
    open_fn = cast('Callable[..., Any]', cast('Any', fs).open)
    with open_fn(path_str, 'rb') as handle:
        while chunk := handle.read(_HASH_CHUNK_SIZE):
            hasher.update(chunk)
    return hasher.hexdigest()


def _log_warning(log: object, msg: str, *args: object) -> None:
    target = log if log is not None else _logger
    warn_fn = getattr(target, 'warning', None)
    if callable(warn_fn):
        warn_fn(msg, *args)


class _StreamIOAdapter(io.IOBase):
    """Adapt Airflow's ``_TrackingFileWrapper`` to a real ``io.IOBase`` stream."""

    __slots__ = ('_closed_adapter', '_wrapper')

    def __init__(self, wrapper: object) -> None:
        super().__init__()
        self._wrapper = cast('Any', wrapper)
        self._closed_adapter = False

    def read(self, size: int | None = -1) -> Any:  # noqa: ANN401
        if size is None:
            return self._wrapper.read()
        return self._wrapper.read(size)

    def read1(self, size: int = -1) -> Any:  # noqa: ANN401
        read1_fn = getattr(self._wrapper, 'read1', None)
        if callable(read1_fn):
            return read1_fn(size)
        return self._wrapper.read(size)

    def readinto(self, buffer: Any) -> int:  # noqa: ANN401
        readinto_fn = getattr(self._wrapper, 'readinto', None)
        if callable(readinto_fn):
            return int(readinto_fn(buffer))
        view = memoryview(buffer).cast('B')
        data = self._wrapper.read(len(view))
        count = len(data)
        view[:count] = data
        return count

    def readline(self, size: int | None = -1) -> Any:  # noqa: ANN401
        if size is None:
            return self._wrapper.readline()
        return self._wrapper.readline(size)

    def readlines(self, hint: int = -1) -> list[Any]:
        return list(self._wrapper.readlines(hint))

    def write(self, data: Any) -> int:  # noqa: ANN401
        return int(self._wrapper.write(data))

    def writelines(self, lines: Iterable[Any]) -> None:
        writelines_fn = getattr(self._wrapper, 'writelines', None)
        if callable(writelines_fn):
            writelines_fn(lines)
            return
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        if getattr(self, '_closed_adapter', True):
            return
        flush_fn = getattr(self._wrapper, 'flush', None)
        if callable(flush_fn):
            flush_fn()

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        return int(self._wrapper.seek(offset, whence))

    def tell(self) -> int:
        return int(self._wrapper.tell())

    def seekable(self) -> bool:
        fn = getattr(self._wrapper, 'seekable', None)
        return bool(fn()) if callable(fn) else False

    def readable(self) -> bool:
        fn = getattr(self._wrapper, 'readable', None)
        return bool(fn()) if callable(fn) else False

    def writable(self) -> bool:
        fn = getattr(self._wrapper, 'writable', None)
        return bool(fn()) if callable(fn) else False

    @property
    def closed(self) -> bool:
        if getattr(self, '_closed_adapter', True):
            return True
        return bool(getattr(self._wrapper, 'closed', False))

    def close(self) -> None:
        if getattr(self, '_closed_adapter', True):
            return
        self._closed_adapter = True
        close_fn = getattr(self._wrapper, 'close', None)
        if callable(close_fn):
            close_fn()

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:  # noqa: ANN401
        line = self.readline()
        if not line:
            raise StopIteration
        return line

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()


@contextmanager
def open_read(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
) -> Generator[IO[bytes]]:
    """Open ``path`` for streaming binary reads as an ``io.IOBase`` adapter."""
    resolved, _ = resolve_filesystem(path, conn_id=conn_id)
    stream = _StreamIOAdapter(resolved.open('rb'))
    try:
        yield cast('IO[bytes]', stream)
    finally:
        stream.close()


@dataclass(frozen=True, slots=True)
class ObjectOwnershipToken:
    """Identity proof for an object created by a single write attempt."""

    uri: str
    scheme: str
    created_by_attempt: bool
    size: int | None = None
    generation: object | None = None
    inode: tuple[int, int] | None = None
    sha256: str | None = None

    def to_precondition(self) -> int | str:
        """Return a durable scalar generation/precondition receipt for this token."""
        if isinstance(self.generation, (int, str)) and not isinstance(
            self.generation, bool
        ):
            return self.generation
        if self.inode is not None:
            return (
                f'airsql-own:{self.inode[0]}:{self.inode[1]}:{self.size}:{self.sha256}'
            )
        return f'airsql-own:{self.size}:{self.sha256}'


def _verify_local_ownership(
    path: ObjectStoragePath,
    token: ObjectOwnershipToken,
    *,
    verify_content: bool = True,
) -> bool:
    if token.inode is None or (
        verify_content and (token.size is None or token.sha256 is None)
    ):
        return False
    try:
        st = Path(path.path).stat()
        if (st.st_dev, st.st_ino) != token.inode:
            return False
        if not verify_content:
            return True
        return (
            st.st_size == token.size and _stream_sha256_file(path.path) == token.sha256
        )
    except OSError:
        return False


def _verify_remote_ownership(
    path: ObjectStoragePath,
    token: ObjectOwnershipToken,
    fs: object,
) -> bool:
    try:
        info = cast('Any', fs).info(path.path)
        live_size = info.get('size') if isinstance(info, Mapping) else None
        if (
            token.size is not None
            and live_size is not None
            and int(live_size) != token.size
        ):
            return False
        if token.generation is not None:
            return _extract_generation(info) == token.generation
        if token.sha256 is None:
            return False
        return _stream_sha256_fs(fs, path.path) == token.sha256
    except OSError:
        return False


def verify_object_ownership(
    path: ObjectStoragePath,
    token: ObjectOwnershipToken,
    *,
    fs: object = None,
    conn_id: str | None = None,
    verify_content: bool = True,
) -> bool:
    """Verify that the live object at ``path`` still matches ``token``."""
    if not token.created_by_attempt:
        return False
    active_fs = fs
    if active_fs is None:
        path, active_fs = resolve_filesystem(path, conn_id=conn_id)
    if token.uri != to_asset_uri(path):
        return False
    if normalize_scheme(path) == 'file':
        return _verify_local_ownership(path, token, verify_content=verify_content)
    return _verify_remote_ownership(path, token, active_fs)


def delete_owned_object(
    path: StoragePathLike,
    token: ObjectOwnershipToken | None,
    *,
    conn_id: str | None = None,
    log: object = None,
    verify_content: bool = True,
) -> bool:
    """Delete ``path`` only if ``token`` proves this attempt created it."""
    if token is None or not token.created_by_attempt:
        target_uri = token.uri if token is not None else str(path)
        _log_warning(log, 'Skipping cleanup of %s: missing ownership token', target_uri)
        return False
    resolved, fs = resolve_filesystem(path, conn_id=conn_id)
    if not _fs_exists(fs, resolved):
        return False
    if not verify_object_ownership(
        resolved,
        token,
        fs=fs,
        verify_content=verify_content,
    ):
        _log_warning(
            log,
            'Skipping cleanup of %s: object ownership mismatch',
            resolved.as_uri(),
        )
        return False
    resolved.unlink(missing_ok=True)
    return True


def cleanup_owned_objects(
    owned: Mapping[ObjectStoragePath, ObjectOwnershipToken],
    *,
    conn_id: str | None = None,
    log: object = None,
) -> int:
    """Best-effort cleanup of attempt-owned objects, returning deleted count."""
    deleted = 0
    for path, token in owned.items():
        try:
            if delete_owned_object(path, token, conn_id=conn_id, log=log):
                deleted += 1
        except (OSError, MissingStorageProviderError) as exc:
            _log_warning(log, 'Failed to clean up %s: %s', path.as_uri(), exc)
    return deleted


class _OwnedWriteStream(_StreamIOAdapter):
    """Streaming write adapter tracking byte count, SHA-256, inode, and cleanup."""

    __slots__ = (
        '_aborted',
        '_bytes_written',
        '_created_by_attempt',
        '_finalized',
        '_fs',
        '_hasher',
        '_inode',
        '_log',
        '_on_token',
        '_receipt_out',
        '_resolved',
        '_token',
    )

    def __init__(
        self,
        wrapper: object,
        *,
        resolved: ObjectStoragePath,
        fs: object,
        created_by_attempt: bool,
        receipt_out: dict[str, ObjectOwnershipToken] | None = None,
        on_token: Callable[[ObjectOwnershipToken], None] | None = None,
        log: object = None,
    ) -> None:
        super().__init__(wrapper)
        self._resolved = resolved
        self._fs = fs
        self._created_by_attempt = created_by_attempt
        self._receipt_out = receipt_out
        self._on_token = on_token
        self._log = log
        self._hasher = hashlib.sha256()
        self._bytes_written = 0
        self._inode = (
            _extract_inode(_unwrap_raw(wrapper))
            if normalize_scheme(resolved) == 'file'
            else None
        )
        self._finalized = False
        self._aborted = False
        self._token: ObjectOwnershipToken | None = None

    @property
    def token(self) -> ObjectOwnershipToken | None:
        return self._token

    @property
    def bytes_written(self) -> int:
        return self._bytes_written

    def tell(self) -> int:
        try:
            return int(self._wrapper.tell())
        except (OSError, io.UnsupportedOperation, AttributeError):
            return self._bytes_written

    def write(self, data: Any) -> int:  # noqa: ANN401
        view = memoryview(data).cast('B')
        result = self._wrapper.write(data)
        written = len(view) if result is None else int(result)
        if written > 0:
            self._hasher.update(view[:written])
            self._bytes_written += written
        return written

    def writelines(self, lines: Iterable[Any]) -> None:
        for line in lines:
            self.write(line)

    def _build_token(self, *, probe_generation: bool = True) -> ObjectOwnershipToken:
        return ObjectOwnershipToken(
            uri=to_asset_uri(self._resolved),
            scheme=normalize_scheme(self._resolved),
            created_by_attempt=self._created_by_attempt,
            size=self._bytes_written,
            generation=(
                _safe_probe_generation(self._fs, self._resolved.path)
                if probe_generation
                else None
            ),
            inode=self._inode,
            sha256=self._hasher.hexdigest(),
        )

    def _safe_close_wrapper(self) -> None:
        self._closed_adapter = True
        close_fn = getattr(self._wrapper, 'close', None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception as exc:  # noqa: BLE001
                _log_warning(
                    self._log,
                    'Failed to close aborted write stream for %s: %s',
                    self._resolved.as_uri(),
                    exc,
                )

    def _cleanup_aborted_write(self) -> None:
        if not self._created_by_attempt:
            return
        partial = self._build_token(probe_generation=False)
        try:
            delete_owned_object(
                self._resolved,
                partial,
                log=self._log,
                verify_content=(normalize_scheme(self._resolved) != 'file'),
            )
        except Exception as exc:  # noqa: BLE001
            _log_warning(
                self._log,
                'Failed to clean up aborted write for %s: %s',
                self._resolved.as_uri(),
                exc,
            )

    def _abort(self) -> None:
        if getattr(self, '_finalized', True):
            return
        self._aborted = True
        self._finalized = True
        discard_fn = getattr(_unwrap_raw(self._wrapper), 'discard', None)
        if callable(discard_fn):
            try:
                discard_fn()
            except Exception as exc:  # noqa: BLE001
                _log_warning(
                    self._log,
                    'Failed to discard aborted write stream for %s: %s',
                    self._resolved.as_uri(),
                    exc,
                )
        self._safe_close_wrapper()
        self._cleanup_aborted_write()

    def __del__(self) -> None:
        if not getattr(self, '_finalized', True):
            with contextlib.suppress(Exception):
                self._abort()

    def close(self) -> None:
        if getattr(self, '_finalized', True):
            return
        if self._aborted:
            self._finalized = True
            self._safe_close_wrapper()
            return
        try:
            if not bool(getattr(self._wrapper, 'closed', False)):
                flush_fn = getattr(self._wrapper, 'flush', None)
                if callable(flush_fn):
                    flush_fn()
                close_fn = getattr(self._wrapper, 'close', None)
                if callable(close_fn):
                    close_fn()
        except Exception:
            self._aborted = True
            self._finalized = True
            self._safe_close_wrapper()
            self._cleanup_aborted_write()
            raise
        self._closed_adapter = True
        self._finalized = True
        token = self._build_token()
        self._token = token
        if self._receipt_out is not None:
            self._receipt_out[self._resolved.as_uri()] = token
        if self._on_token is not None:
            self._on_token(token)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            self._abort()
            return
        self.close()


def _open_write_stream(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
    create_only: bool = False,
    receipt_out: dict[str, ObjectOwnershipToken] | None = None,
    on_token: Callable[[ObjectOwnershipToken], None] | None = None,
    log: object = None,
) -> _OwnedWriteStream:
    resolved, fs = resolve_filesystem(path, conn_id=conn_id)
    scheme = normalize_scheme(resolved)
    if scheme == 'file':
        resolved.parent.mkdir(parents=True, exist_ok=True)
    existed_before = _fs_exists(fs, resolved)
    if create_only:
        if scheme == 'file':
            wrapper = resolved.open('xb')
        else:
            if existed_before:
                raise FileExistsError(
                    f'Object already exists and create_only=True: {resolved.as_uri()}'
                )
            wrapper = resolved.open('wb')
    else:
        wrapper = resolved.open('wb')
    created_by_attempt = create_only or not existed_before
    return _OwnedWriteStream(
        wrapper,
        resolved=resolved,
        fs=fs,
        created_by_attempt=created_by_attempt,
        receipt_out=receipt_out,
        on_token=on_token,
        log=log,
    )


@contextmanager
def open_write(
    path: StoragePathLike,
    *,
    conn_id: str | None = None,
    create_only: bool = False,
    receipt_out: dict[str, ObjectOwnershipToken] | None = None,
    log: object = None,
) -> Generator[IO[bytes]]:
    """Open ``path`` for direct streaming binary writes with ownership cleanup.

    On remote filesystems, ``create_only=True`` is a non-atomic pre-check
    unless the underlying provider enforces native create-only preconditions
    (e.g. GCS). Interrupting a ``create_only=False`` overwrite never deletes
    the pre-existing object, though non-resumable filesystems may leave
    partial bytes.
    """
    with _open_write_stream(
        path,
        conn_id=conn_id,
        create_only=create_only,
        receipt_out=receipt_out,
        log=log,
    ) as stream:
        yield cast('IO[bytes]', stream)


def _glob_entries(fs: object, pattern: str) -> _StrList:
    glob_fn = cast('Callable[..., Any]', cast('Any', fs).glob)
    try:
        found = glob_fn(pattern, detail=True)
    except TypeError:
        try:
            found = glob_fn(pattern)
        except (FileNotFoundError, OSError):
            return []
    except (FileNotFoundError, OSError):
        return []
    if isinstance(found, Mapping):
        return [
            str(raw_item)
            for raw_item, info in found.items()
            if not str(raw_item).endswith('/')
            and not (isinstance(info, Mapping) and info.get('type') == 'directory')
        ]
    return [str(raw_item) for raw_item in found if not str(raw_item).endswith('/')]


def _build_list_pattern(base_path: str, clean_prefix: str) -> str:
    root = '' if base_path.rstrip('/') == '' else base_path.rstrip('/')
    if '/' in clean_prefix:
        sub_dir, _, tail = clean_prefix.rpartition('/')
        return f'{root}/{sub_dir}/{tail}*'
    return f'{root}/{clean_prefix}*'


def _strip_parent_prefix(item_str: str, parent_norm: str) -> str | None:
    item_norm = item_str.strip('/')
    if not parent_norm:
        return item_norm
    if item_norm.startswith(f'{parent_norm}/'):
        return item_norm[len(parent_norm) + 1 :]
    return None


class _AdapterBlob:
    """Minimal blob shim matching the subset of google-cloud-storage used by transfers."""

    __slots__ = (
        '_adapter',
        '_conn_id',
        '_generation',
        '_key',
        '_log',
        '_ownership_token',
        '_path',
        '_size',
    )

    def __init__(
        self,
        path: ObjectStoragePath,
        *,
        conn_id: str | None = None,
        log: object = None,
        generation: object | None = None,
        size: int = 0,
        key: str | None = None,
        adapter: ObjectStorageHookAdapter | None = None,
    ) -> None:
        self._path = path
        self._conn_id = conn_id
        self._log = log
        self._generation = generation
        self._size = size
        self._key = key
        self._adapter = adapter
        self._ownership_token: ObjectOwnershipToken | None = None

    @property
    def ownership_token(self) -> ObjectOwnershipToken | None:
        return self._ownership_token

    @property
    def generation(self) -> object | None:
        return self._generation

    @property
    def size(self) -> int:
        return self._size

    def _set_generation(self, token: ObjectOwnershipToken) -> None:
        self._ownership_token = token
        if self._adapter is not None and self._key is not None:
            scalar = self._adapter.register_token(self._key, token)
        else:
            scalar = token.to_precondition()
        self._generation = scalar
        if token.size is not None:
            self._size = token.size

    def open(
        self,
        mode: str = 'rb',
        *,
        if_generation_match: int | None = None,
    ) -> io.IOBase:
        if 'r' in mode:
            resolved, _ = resolve_filesystem(self._path, conn_id=self._conn_id)
            return _StreamIOAdapter(resolved.open('rb'))
        if 'w' in mode:
            return _open_write_stream(
                self._path,
                conn_id=self._conn_id,
                create_only=if_generation_match == 0,
                on_token=self._set_generation,
                log=self._log,
            )
        raise ValueError(f'Unsupported stream mode: {mode!r}')

    def upload_from_file(
        self,
        file_obj: IO[bytes],
        *,
        content_type: str = '',
        if_generation_match: int | None = None,
    ) -> None:
        del content_type
        with _open_write_stream(
            self._path,
            conn_id=self._conn_id,
            create_only=if_generation_match == 0,
            on_token=self._set_generation,
            log=self._log,
        ) as out:
            while chunk := file_obj.read(_COPY_CHUNK_SIZE):
                out.write(chunk)

    def reload(self) -> None:
        return None

    def _delete_by_scalar(self, generation: int | str) -> None:
        if self._adapter is not None and self._key is not None:
            token = self._adapter.ownership_token_for(self._key, generation)
            if token is not None:
                delete_owned_object(
                    self._path,
                    token,
                    conn_id=self._conn_id,
                    log=self._log,
                )
                return
        resolved, fs = resolve_filesystem(self._path, conn_id=self._conn_id)
        if not _fs_exists(fs, resolved):
            return
        live_gen = _safe_probe_generation(fs, resolved.path)
        if live_gen is not None and live_gen == generation:
            resolved.unlink(missing_ok=True)
            return
        _log_warning(
            self._log,
            'Skipping delete of %s: generation mismatch',
            self._path.as_uri(),
        )

    def delete(self, *, if_generation_match: object | None = None) -> None:
        if isinstance(if_generation_match, ObjectOwnershipToken):
            delete_owned_object(
                self._path,
                if_generation_match,
                conn_id=self._conn_id,
                log=self._log,
            )
            return
        if isinstance(if_generation_match, (int, str)) and not isinstance(
            if_generation_match, bool
        ):
            self._delete_by_scalar(if_generation_match)
            return
        _log_warning(
            self._log,
            'Skipping delete of %s: valid ownership token or generation required',
            self._path.as_uri(),
        )


class _AdapterBucket:
    __slots__ = ('_adapter',)

    def __init__(self, adapter: ObjectStorageHookAdapter) -> None:
        self._adapter = adapter

    def blob(self, object_name: str) -> _AdapterBlob:
        return self._adapter._make_blob(object_name)

    def get_blob(self, object_name: str) -> _AdapterBlob | None:
        return self._adapter._get_blob(object_name)


class _AdapterConn:
    __slots__ = ('_adapter',)

    def __init__(self, adapter: ObjectStorageHookAdapter) -> None:
        self._adapter = adapter

    def bucket(self, bucket_name: str) -> _AdapterBucket:
        del bucket_name
        return _AdapterBucket(self._adapter)


class ObjectStorageHookAdapter:
    """Compatibility bridge exposing ``ObjectStoragePath`` as a GCSHook-like object."""

    __slots__ = (
        '_conn_id',
        '_explicit_paths',
        '_issued_tokens',
        '_log',
        'base_parent',
        'bucket_key',
    )

    def __init__(
        self,
        *,
        bucket_key: str = 'object-storage',
        base_parent: ObjectStoragePath | None = None,
        explicit_paths: Mapping[str, ObjectStoragePath] | None = None,
        conn_id: str | None = None,
        log: object = None,
    ) -> None:
        self.bucket_key = bucket_key
        self.base_parent = base_parent
        self._explicit_paths: dict[str, ObjectStoragePath] = (
            dict(explicit_paths) if explicit_paths else {}
        )
        self._issued_tokens: dict[tuple[str, int | str], ObjectOwnershipToken] = {}
        self._conn_id = conn_id
        self._log = log

    def register_token(self, key: str, token: ObjectOwnershipToken) -> int | str:
        """Record ``token`` under ``key`` and return its durable scalar receipt."""
        scalar = token.to_precondition()
        self._issued_tokens[(key, scalar)] = token
        return scalar

    def ownership_token_for(
        self,
        key: str,
        generation: int | str,
    ) -> ObjectOwnershipToken | None:
        """Return the recorded ownership token for ``(key, generation)``, if any."""
        return self._issued_tokens.get((key, generation))

    def _resolve_key(self, key: str) -> ObjectStoragePath:
        if key in self._explicit_paths:
            return self._explicit_paths[key]
        if self.base_parent is None:
            raise KeyError(f'Unknown object storage adapter key: {key!r}')
        return self.base_parent / key

    def _make_blob(self, object_name: str) -> _AdapterBlob:
        return _AdapterBlob(
            self._resolve_key(object_name),
            conn_id=self._conn_id,
            log=self._log,
            key=object_name,
            adapter=self,
        )

    def _get_blob(self, object_name: str) -> _AdapterBlob | None:
        resolved, fs = resolve_filesystem(
            self._resolve_key(object_name),
            conn_id=self._conn_id,
        )
        if not _fs_exists(fs, resolved):
            return None
        info = fs.info(resolved.path)
        size = (
            int(info['size'])
            if isinstance(info, Mapping) and info.get('size') is not None
            else 0
        )
        return _AdapterBlob(
            resolved,
            conn_id=self._conn_id,
            log=self._log,
            generation=_extract_generation(info),
            size=size,
            key=object_name,
            adapter=self,
        )

    def exists(self, bucket_name: str, object_name: str) -> bool:
        del bucket_name
        return object_exists(self._resolve_key(object_name), conn_id=self._conn_id)

    def _list_base_parent(self, prefix: str) -> _StrList:
        if self.base_parent is None:
            return []
        parent_resolved, fs = resolve_filesystem(
            self.base_parent,
            conn_id=self._conn_id,
        )
        base_path = parent_resolved.path
        if base_path.rstrip('/') == '' and not prefix:
            _log_warning(
                self._log,
                'Refusing unbounded root listing on %s',
                parent_resolved.as_uri(),
            )
            return []
        clean_prefix = prefix.lstrip('/')
        pattern = _build_list_pattern(base_path, clean_prefix)
        parent_norm = base_path.strip('/')
        keys: _StrList = []
        for item_str in _glob_entries(fs, pattern):
            rel = _strip_parent_prefix(item_str, parent_norm)
            if rel is not None and (not clean_prefix or rel.startswith(clean_prefix)):
                keys.append(rel)
        return keys

    def list(self, bucket_name: str, prefix: str = '') -> _StrList:
        del bucket_name
        keys = set(self._list_base_parent(prefix))
        for key in self._explicit_paths:
            if not prefix or key.startswith(prefix):
                keys.add(key)
        return sorted(keys)

    def get_size(self, bucket_name: str, object_name: str) -> int:
        del bucket_name
        return object_size(self._resolve_key(object_name), conn_id=self._conn_id)

    def get_conn(self) -> _AdapterConn:
        return _AdapterConn(self)

    def uri_for_key(self, key: str) -> str:
        if key in self._explicit_paths:
            return to_asset_uri(self._explicit_paths[key])
        if self.base_parent is None:
            raise KeyError(f'Unknown object storage adapter key: {key!r}')
        if is_gcs_path(self.base_parent):
            base_uri = 'gs://' + self.base_parent.as_uri().split('://', 1)[1]
        else:
            base_uri = self.base_parent.as_uri()
        clean_key = key.lstrip('/')
        return (
            f'{base_uri}{clean_key}'
            if base_uri.endswith('/')
            else f'{base_uri}/{clean_key}'
        )

    def map_receipts_to_uris(self, receipts: Mapping[str, object]) -> dict[str, object]:
        return {self.uri_for_key(key): value for key, value in receipts.items()}


def build_read_adapter(
    paths: Sequence[ObjectStoragePath],
    *,
    conn_id: str | None = None,
    log: object = None,
) -> tuple[ObjectStorageHookAdapter, list[str]]:
    """Build a read adapter assigning extension-preserving unique keys per path."""
    if not paths:
        raise ValueError('At least one storage path is required')
    explicit: dict[str, ObjectStoragePath] = {}
    keys: list[str] = []
    for idx, path in enumerate(paths):
        key = f'{idx:05d}_{path.name}'
        explicit[key] = path
        keys.append(key)
    adapter = ObjectStorageHookAdapter(
        bucket_key='object-storage',
        base_parent=None,
        explicit_paths=explicit,
        conn_id=conn_id,
        log=log,
    )
    return adapter, keys


def build_write_adapter(
    dest_path: ObjectStoragePath,
    *,
    schema_path: ObjectStoragePath | None = None,
    conn_id: str | None = None,
    log: object = None,
) -> tuple[ObjectStorageHookAdapter, str, str | None]:
    """Build a write adapter rooted at ``dest_path.parent`` for sharded output."""
    dest_key = dest_path.name
    explicit: dict[str, ObjectStoragePath] = {}
    schema_key: str | None = None
    if schema_path is not None:
        same_parent = (
            schema_path.parent == dest_path.parent
            and schema_path.conn_id == dest_path.conn_id
            and schema_path.name != dest_path.name
        )
        if same_parent:
            schema_key = schema_path.name
        else:
            schema_key = f'__airsql_schema__/{schema_path.name}'
            explicit[schema_key] = schema_path
    adapter = ObjectStorageHookAdapter(
        bucket_key='object-storage',
        base_parent=dest_path.parent,
        explicit_paths=explicit,
        conn_id=conn_id,
        log=log,
    )
    return adapter, dest_key, schema_key
