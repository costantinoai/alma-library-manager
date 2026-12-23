"""The JSON snapshot behind ``GET /settings/export``, produced one row at a time.

The snapshot used to be one dict holding every row of every table, handed to the
JSON response. For a library whose export is 125 MB that was about 600 MB of
Python objects, and half of the request's time went into ``jsonable_encoder``
walking them. Written row by row, the same bytes need the memory of one row.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence
from typing import Any

from fastapi.encoders import jsonable_encoder

from alma.core.sql_helpers import table_exists


def _json(value: Any) -> bytes:
    """``value`` as the bytes FastAPI's JSON response would send for it.

    Same separators, same refusal of NaN; ``jsonable_encoder`` is asked only
    about a value ``json`` cannot write by itself, so plain rows skip it.
    """
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        default=jsonable_encoder,
    ).encode("utf-8")


def _rows(db: sqlite3.Connection, table: str) -> Iterator[bytes]:
    """Each row of ``table`` as a JSON object, with the commas between them.

    A table this database does not have (an add-on never enabled) has no rows.
    Any other read error raises: an unreadable table must not export as empty.
    """
    if not table_exists(db, table):
        return
    for index, row in enumerate(db.execute(f"SELECT * FROM {table}")):
        yield (b"," if index else b"") + _json(dict(row))


def snapshot_parts(
    db: sqlite3.Connection, head: dict[str, Any], tables: Sequence[str]
) -> Iterator[bytes]:
    """The snapshot ``{**head, "data": {table: [row, ...]}}`` as JSON, in pieces.

    Joined, the pieces are byte for byte the JSON response of that dict. ``head``
    holds the snapshot's other keys and is never empty. A read error raises from
    the iterator, so a caller that collects the pieces before it answers never
    sends half a snapshot.
    """
    yield _json(head)[:-1] + b',"data":{'
    for index, table in enumerate(tables):
        yield (b"," if index else b"") + _json(table) + b":["
        yield from _rows(db, table)
        yield b"]"
    yield b"}}"
