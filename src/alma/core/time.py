"""UTC time helpers with the project's SQLite-compatible semantics.

Also the one owner of a *publication* date of known precision
(:class:`PartialDate`). Sources publish dates at year, month or day
precision; ALMa must never round a coarser date up to a fabricated day
(``YYYY-01-01``), because every date filter and "recent" sort then reads a
guess as a fact (``tasks/lessons.md`` → "Don't fabricate missing timestamps").
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Literal

DatePrecision = Literal["year", "month", "day"]


@dataclass(frozen=True)
class PartialDate:
    """A publication date at the precision the source actually gave.

    ``month`` and ``day`` are ``None`` when the source did not state them.
    A real 1 January is ``PartialDate(2024, 1, 1)`` (precision ``"day"``);
    a year-only date is ``PartialDate(2024)`` (precision ``"year"``). The two
    are different facts and stay different.
    """

    year: int
    month: int | None = None
    day: int | None = None

    @property
    def precision(self) -> DatePrecision:
        """``"day"``, ``"month"`` or ``"year"``: the finest part the source stated."""
        if self.day is not None:
            return "day"
        if self.month is not None:
            return "month"
        return "year"

    def iso(self) -> str:
        """ISO 8601 at the stated precision: ``YYYY``, ``YYYY-MM`` or ``YYYY-MM-DD``."""
        if self.day is not None and self.month is not None:
            return f"{self.year:04d}-{self.month:02d}-{self.day:02d}"
        if self.month is not None:
            return f"{self.year:04d}-{self.month:02d}"
        return f"{self.year:04d}"

    def iso_day(self) -> str | None:
        """``YYYY-MM-DD`` only when the day is known, else ``None``.

        This is what a ``publication_date`` column takes today: a full day or
        nothing (the year lives in its own column; readers fall back to the
        fetch time for chronology).
        """
        return self.iso() if self.precision == "day" else None


def _valid_partial(year: int, month: int | None, day: int | None) -> PartialDate | None:
    """Build a :class:`PartialDate`, or ``None`` when the year is not plausible.

    A day without a month is dropped to year precision; an impossible month or
    day (13, 31 February) drops that part rather than inventing a correction.
    """
    if not 1000 <= year <= 9999:
        return None
    if month is None or not 1 <= month <= 12:
        return PartialDate(year)
    if day is None:
        return PartialDate(year, month)
    try:
        date(year, month, day)
    except ValueError:
        return PartialDate(year, month)
    return PartialDate(year, month, day)


def partial_date_from_parts(parts: object) -> PartialDate | None:
    """Read a Crossref-style ``date-parts`` value (``[[2024, 5, 17]]`` or ``[2024, 5]``)."""
    if isinstance(parts, list) and parts and isinstance(parts[0], list):
        parts = parts[0]
    if not isinstance(parts, list) or not parts:
        return None
    numbers: list[int] = []
    for raw in parts[:3]:
        try:
            numbers.append(int(raw))
        except (TypeError, ValueError):
            break
    if not numbers:
        return None
    month = numbers[1] if len(numbers) > 1 else None
    day = numbers[2] if len(numbers) > 2 else None
    return _valid_partial(numbers[0], month, day)


_ISO_PARTIAL = re.compile(r"^(\d{4})(?:[-/](\d{1,2})(?:[-/](\d{1,2}))?)?(?:$|[T\s])")


def partial_date_from_text(text: object) -> PartialDate | None:
    """Read ``2024``, ``2024-05``, ``2024-05-17`` (``/`` also accepted; a time part is ignored)."""
    match = _ISO_PARTIAL.match(str(text or "").strip())
    if not match:
        return None
    year, month, day = match.groups()
    return _valid_partial(int(year), int(month) if month else None, int(day) if day else None)


def utcnow() -> datetime:
    """Return the current UTC time as a timezone-naive ``datetime``.

    ALMa persists UTC timestamps in SQLite ``DATETIME`` columns without an
    offset. Constructing an aware value first avoids the deprecated stdlib
    constructor while preserving that storage contract.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_utc(stamp: object) -> datetime | None:
    """Parse one of ALMa's stored timestamps as aware UTC, or None.

    Stored values are UTC-naive ISO text (the project's SQLite convention) but
    a few carry an offset; both are accepted rather than one being trusted.
    """
    text = str(stamp or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def utcnow_iso() -> str:
    """Return the current naive-UTC time in ISO-8601 form."""
    return utcnow().isoformat()
