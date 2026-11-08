"""The vocabulary every ingest record shares: presence, provenance, fields.

Moved here from ``application/ingest.py`` (ledger 106 step 6b) so a record can
be built where the provider clients and the identity resolver live, below the
application layer: the paper record and the author record use the same four
presence states. ``application.ingest`` re-exports these names.

- ``NOT_REQUESTED``: the projection did not ask; says nothing.
- ``ABSENT``: asked and answered "none" (a real, final answer for now).
- ``PRESENT``: asked and answered with a value.
- ``INCOMPLETE``: asked, but the answer is partial: retry, never final.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum
from typing import Any, Generic, TypeVar

T = TypeVar("T")


class Presence(str, Enum):
    """What a source said about one field (see the module docstring)."""

    NOT_REQUESTED = "not_requested"
    ABSENT = "absent"
    PRESENT = "present"
    INCOMPLETE = "incomplete"


@dataclass(frozen=True)
class Provenance:
    """Where a field value came from: enough to re-ask the same question."""

    source: str  # "openalex", "semantic_scholar", "crossref", ...
    lookup: str  # the identifier asked for, e.g. "doi:10.1/x" or "W123"
    observed_at: str  # ISO UTC time of the answer


@dataclass(frozen=True)
class Field(Generic[T]):
    """One field of a record: its presence state, value and provenance."""

    state: Presence = Presence.NOT_REQUESTED
    value: T | None = None
    provenance: Provenance | None = None

    @property
    def is_final(self) -> bool:
        """True when the source settled the field (a value, or a real "none")."""
        return self.state in (Presence.PRESENT, Presence.ABSENT)


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, (str, list, tuple, dict)) and not value)


def _field(asked: bool, value: Any, prov: Provenance) -> Field[Any]:
    """PRESENT with a value, ABSENT when asked and empty, NOT_REQUESTED otherwise."""
    if not asked:
        return Field()
    if _blank(value):
        return Field(Presence.ABSENT, None, prov)
    return Field(Presence.PRESENT, value, prov)


def _top_level(projection: Iterable[str]) -> frozenset[str]:
    """``"authors.name"`` and ``"embedding.specter_v2"`` ask for ``authors`` / ``embedding``."""
    return frozenset(name.split(".", 1)[0] for name in projection)
