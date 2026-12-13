"""UTC time helpers with the project's SQLite-compatible semantics.

The one owner of "now". Every date ALMa stores or compares reads
:func:`utcnow` (or a helper built on it), and :func:`utcnow` reads the
process-wide clock held here. A test or the simulator moves that clock in one
place (:func:`frozen`, :func:`running_from`); a module that imported
``utcnow`` by name still follows, because the function looks the clock up at
call time. The machine clock (:func:`machine_now`) never moves: APScheduler
runs jobs on it.

Also the one owner of a *publication* date of known precision
(:class:`PartialDate`). Sources publish dates at year, month or day
precision; ALMa must never round a coarser date up to a fabricated day
(``YYYY-01-01``), because every date filter and "recent" sort then reads a
guess as a fact (``tasks/lessons.md`` → "Don't fabricate missing timestamps").
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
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


def year_from_date_text(value: object) -> int | None:
    """The year of a source's date text: an ISO timestamp, else its first four digits.

    Returns ``None`` when the text is empty or carries no year: an unknown year
    stays unknown and is never guessed.
    """
    raw = str(value or "").strip()
    if not raw:
        return None
    # A full ISO timestamp, a trailing "Z" read as UTC.
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).year
    except ValueError:
        pass
    # A partial date ("2024", "2024-05") or another text that leads with the year.
    try:
        return int(raw[:4])
    except ValueError:
        return None


def machine_now() -> datetime:
    """Return the machine's own clock as an aware UTC ``datetime``.

    Only for what runs in real time: APScheduler run dates and delays. A date
    ALMa stores or compares reads :func:`utcnow`, which a test or the
    simulator may move; this one never moves.
    """
    return datetime.now(timezone.utc)


def _machine_naive() -> datetime:
    """The machine clock as naive UTC: the default reading of :func:`utcnow`."""
    return machine_now().replace(tzinfo=None)


# The process-wide clock every date read goes through. One global, not a
# context variable: background threads started inside a moved clock must see it.
_clock: Callable[[], datetime] = _machine_naive


def utcnow() -> datetime:
    """Return the current UTC time as a timezone-naive ``datetime``.

    ALMa persists UTC timestamps in SQLite ``DATETIME`` columns without an
    offset. The value comes from the process-wide clock, which is the machine
    clock unless :func:`frozen` or :func:`running_from` moved it.
    """
    return _clock()


def utcnow_aware() -> datetime:
    """Return :func:`utcnow` as an aware UTC ``datetime`` (for offset-aware arithmetic)."""
    return utcnow().replace(tzinfo=timezone.utc)


def localnow() -> datetime:
    """Return :func:`utcnow` in the machine's local time zone, naive.

    For what a person reads as local time: backup file names, the default
    "from year" of a search.
    """
    return utcnow_aware().astimezone().replace(tzinfo=None)


def _naive_utc(at: datetime) -> datetime:
    """``at`` as naive UTC: an aware value is converted, a naive one is taken as UTC."""
    return at.astimezone(timezone.utc).replace(tzinfo=None) if at.tzinfo else at


@contextmanager
def _clock_in_use(clock: Callable[[], datetime]) -> Iterator[None]:
    """Make ``clock`` the process-wide clock for the block, then restore the previous one."""
    global _clock
    previous = _clock
    _clock = clock
    try:
        yield
    finally:
        _clock = previous


@contextmanager
def frozen(at: datetime) -> Iterator[None]:
    """Every date read in the block (all threads) returns ``at``, as naive UTC."""
    instant = _naive_utc(at)
    with _clock_in_use(lambda: instant):
        yield


@contextmanager
def running_from(at: datetime) -> Iterator[None]:
    """The clock starts at ``at`` when the block opens and runs at the machine's pace.

    Writes in the block keep their order (time still advances), shifted to the
    chosen start: how the simulator places each round in its own week.
    """
    start = _naive_utc(at)
    opened = time.monotonic()
    with _clock_in_use(lambda: start + timedelta(seconds=time.monotonic() - opened)):
        yield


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
    """Return the current naive-UTC time in ISO-8601 form.

    Also what a SQL statement binds for "now" (``datetime(?)``,
    ``strftime('%Y-%m-%dT%H:%M:%f', ?)``): SQLite's own ``'now'`` reads a
    clock this module cannot move.
    """
    return utcnow().isoformat()


def utcnow_sql() -> str:
    """:func:`utcnow_iso` as a quoted SQL literal, read when called.

    Only for a parameter-free SQL fragment that callers splice into their own
    statement (a selector's ``EXISTS`` predicate), where a bound value would
    shift the caller's parameter order. The fragment must be built per query,
    never kept in a module constant. A statement that owns its parameters binds
    :func:`utcnow_iso` instead.
    """
    return f"'{utcnow_iso()}'"
