"""Regression tests for chunked JSONL stream reading."""

from __future__ import annotations

import io
import json
from decimal import Decimal
from typing import IO, cast

from airsql.transfers._pg_copy import (
    _JSONL_CHUNK,
    _dumps_json_lossless,
    _jsonl_records,
)


class _ReadOnlyChunkStream:
    """Stream implementing only ``read(size)`` with short reads, no line API."""

    def __init__(self, data: bytes, cap: int) -> None:
        self._data = data
        self._pos = 0
        self._cap = cap
        self.read_sizes: list[int] = []

    def read(self, size: int = -1) -> bytes:
        if size == 1:
            raise AssertionError('bytewise read detected')
        self.read_sizes.append(size)
        n = self._cap if size < 0 or size > self._cap else size
        chunk = self._data[self._pos : self._pos + n]
        self._pos += len(chunk)
        return chunk

    @property
    def consumed(self) -> int:
        return self._pos


def _legacy_jsonl_records(data: bytes) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for line in io.BytesIO(data):
        if s := line.strip():
            d = json.loads(s, parse_float=Decimal)
            if not isinstance(d, dict):
                raise ValueError('JSONL lines must be JSON objects')
            rows.append({
                k: _dumps_json_lossless(v) if isinstance(v, (dict, list)) else v
                for k, v in d.items()
            })
    return rows


def test_jsonl_records_handles_short_chunk_reads_utf8_and_unterminated_line() -> None:
    raw_lines = [
        '{"id": 1, "name": "café"}',
        '',
        '   ',
        (
            '{"id": 2, "name": "🚀 ação", "payload": {"k": [1, 2]}, '
            '"tags": ["a", "b"], "amt": 1.5}'
        ),
        '{"id": 3, "name": "linea final sin newline"}',
    ]
    data = '\n'.join(raw_lines).encode('utf-8')
    stream = _ReadOnlyChunkStream(data, cap=7)

    rows = list(_jsonl_records(cast('IO[bytes]', stream)))

    assert rows == [
        {'id': 1, 'name': 'café'},
        {
            'id': 2,
            'name': '🚀 ação',
            'payload': '{"k": [1, 2]}',
            'tags': '["a", "b"]',
            'amt': Decimal('1.5'),
        },
        {'id': 3, 'name': 'linea final sin newline'},
    ]
    assert list(rows[0]) == ['id', 'name']
    assert stream.consumed == len(data)
    assert stream.read_sizes
    assert min(stream.read_sizes) >= 1024
    assert max(stream.read_sizes) <= 8 * 1024 * 1024


def test_jsonl_records_handles_line_longer_than_read_chunk() -> None:
    long_value = 'x' * (_JSONL_CHUNK + 37)
    data = (
        json.dumps({'id': 1, 'blob': long_value})
        + '\n'
        + json.dumps({'id': 2, 'blob': 'short'})
    ).encode('utf-8')
    stream = _ReadOnlyChunkStream(data, cap=64 * 1024)

    rows = list(_jsonl_records(cast('IO[bytes]', stream)))

    assert [row['id'] for row in rows] == [1, 2]
    assert rows[0]['blob'] == long_value
    assert rows[1]['blob'] == 'short'
    assert min(stream.read_sizes) >= 1024
    assert stream.consumed == len(data)


def test_jsonl_records_matches_prior_line_iteration_across_many_rows() -> None:
    lines: list[str] = []
    for i in range(200):
        if i % 17 == 0:
            lines.append('')
        row = {
            'id': i,
            'name': f'café-ação-{i % 7}',
            'nested': {'i': i, 'items': [i, i + 1]},
            'amt': i / 10,
        }
        lines.append(json.dumps(row, ensure_ascii=False))
    data = ('\n'.join(lines) + '\n').encode('utf-8')

    expected = _legacy_jsonl_records(data)
    actual = list(
        _jsonl_records(cast('IO[bytes]', _ReadOnlyChunkStream(data, cap=257)))
    )

    assert actual == expected
    assert [row['id'] for row in actual] == list(range(200))


def test_jsonl_records_empty_and_blank_input() -> None:
    for data in (b'', b'\n\n', b'   ', b'\r\n'):
        stream = cast('IO[bytes]', _ReadOnlyChunkStream(data, cap=2))
        assert list(_jsonl_records(stream)) == []
