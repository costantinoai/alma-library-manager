"""Single-responsibility author profile writer.

After a deep refresh we want to persist *every* field OpenAlex returns
about an author — canonical display name, institutional history,
affiliation, citations, works count, h-index, topics, cited-by-year
series, ORCID — plus recompute the SPECTER2 centroid from their works.

Before this helper, different callers wrote overlapping subsets with
different overwrite semantics:
- `_apply_author_resolution_result` used `COALESCE(NULLIF(...))` for
  string fields and `MAX(COALESCE(..., 0), ?)` for numerics.
- The inline block in `_refresh_author_cache_impl` blindly overwrote
  citedby / h_index / works_count with whatever OpenAlex returned
  (including `0` on a transient miss) and didn't touch
  `display_name`, `orcid`, `cited_by_year`, `institutions`.

This module centralises the contract so a deep refresh actually
refreshes everything and a partial / failed OpenAlex response never
zeroes out existing data.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from typing import Any

from alma.core.author_record import OPENALEX, AuthorRecord
from alma.core.db_write import commit_unless_gated
from alma.core.time import utcnow

logger = logging.getLogger(__name__)


def _json_or_none(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return json.dumps(value, ensure_ascii=False)
    except (TypeError, ValueError):
        return None


#: The author columns that hold an external identity (one owner each).
IDENTIFIER_COLUMNS = frozenset({"openalex_id", "orcid", "semantic_scholar_id", "scholar_id"})


def identifier_owner(db: sqlite3.Connection, column: str, value: str, author_id: str) -> str | None:
    """The OTHER author row that already holds this identifier, if any (case-insensitive).

    THE ownership rule for every identifier write (ledger 106 step 6d): an id
    another author holds is never copied, the way out is a merge. Before, the
    resolution writer, the identity writer, the profile writer and two route
    callers each had their own copy of this check.
    """
    if column not in IDENTIFIER_COLUMNS:
        raise ValueError(f"not an identifier column: {column}")
    row = db.execute(
        f"SELECT id FROM authors WHERE lower(trim({column})) = lower(?) AND id != ? LIMIT 1",  # noqa: S608 (fixed set)
        (value, author_id),
    ).fetchone()
    return (row["id"] if isinstance(row, sqlite3.Row) else row[0]) if row else None


#: Record id namespace → author column, for the identifiers a provider record carries.
_RECORD_ID_COLUMNS = (("orcid", "orcid"), ("scholar", "scholar_id"))


def _record_identifier_fields(db: sqlite3.Connection, author_id: str, record: AuthorRecord) -> list[tuple[str, str]]:
    """``(column, value)`` for each identifier the record carries that no other author holds."""
    from alma.core.utils import normalize_orcid

    out: list[tuple[str, str]] = []
    for key, column in _RECORD_ID_COLUMNS:
        raw = str(record.ids.get(key) or "").strip()
        value = (normalize_orcid(raw) or "") if key == "orcid" else raw
        if not value:
            continue
        owner = identifier_owner(db, column, value, author_id)
        if owner:
            logger.warning("Skipping %s %s for %s; already held by author %s", column, value, author_id, owner)
            continue
        out.append((column, value))
    return out


def claim_record_identifiers(db: sqlite3.Connection, author_id: str, record: AuthorRecord) -> list[str]:
    """Fill the identifiers a provider record carries (ORCID, Google Scholar) on the author row.

    Each only when the row has none and no other author holds it. No commit:
    the caller's write section owns it. Returns the columns offered.
    """
    fields = _record_identifier_fields(db, author_id, record)
    if fields:
        sets = ", ".join(f"{column} = COALESCE(NULLIF(TRIM({column}), ''), ?)" for column, _ in fields)
        db.execute(f"UPDATE authors SET {sets} WHERE id = ?", [v for _, v in fields] + [author_id])  # noqa: S608
    return [column for column, _ in fields]


def apply_author_profile_update(
    db: sqlite3.Connection,
    author_id: str,
    profile: AuthorRecord | None,
) -> dict[str, Any]:
    """Persist an author record (any source), field by field.

    THE author profile writer for every source (ledger 106 step 6b): OpenAlex,
    S2 and a resolved identity candidate all hand it an `AuthorRecord`. Only
    fields the source answered with a value are written; a field it was not
    asked for, or answered "none", leaves the column alone.

    Semantics:

    * **Strings** (name, affiliation, orcid) — COALESCE-based:
      incoming value only overwrites when the current row is NULL or
      empty. Prevents a transient OpenAlex miss from blanking a name
      we already have.
    * **Numerics** (citedby, h_index, works_count) — owned by OpenAlex for
      any author with an OpenAlex id, MAX-based within it (its counters can
      dip during rebuild windows). Another source only fills an empty
      counter, and only for an author OpenAlex does not know.
    * **Topics / interests** — COALESCE, formatted as JSON.
    * **Institutions / cited_by_year** — replaced wholesale when
      OpenAlex returned a non-empty payload; left alone otherwise.
    * **last_refreshed_at** — always stamped.

    Returns a summary dict listing which fields changed so the caller
    can surface them in Activity logs.
    """
    author_key = str(author_id or "").strip()
    if not author_key:
        return {"updated": [], "skipped_reason": "empty_author_id"}
    if not profile:
        db.execute(
            "UPDATE authors SET last_fetched_at = ? WHERE id = ?",
            (utcnow().isoformat(), author_key),
        )
        return {"updated": ["last_fetched_at"], "skipped_reason": "empty_profile"}

    fields: list[str] = []
    params: list[Any] = []
    changed: list[str] = []

    # Canonical name — OpenAlex's display_name is authoritative when we
    # currently have either the placeholder (id string) or an empty row,
    # but we never clobber a user-curated override. "Canonical" here =
    # upgrade-only.
    display_name = str(profile.value("name") or "").strip()
    if display_name:
        fields.append("name = CASE WHEN COALESCE(NULLIF(TRIM(name), ''), '') IN ('', ?) THEN ? ELSE name END")
        params.extend([author_key, display_name])
        changed.append("name")

    affiliation = profile.affiliation
    if affiliation:
        fields.append("affiliation = COALESCE(NULLIF(TRIM(affiliation), ''), ?)")
        params.append(affiliation)
        changed.append("affiliation")
    else:
        # Nothing new — preserve existing.
        pass

    # The identifiers the record carries (ORCID, Google Scholar), each only when
    # no other author holds it: the one rule, shared with the ORCID lane.
    for column, value in _record_identifier_fields(db, author_key, profile):
        fields.append(f"{column} = COALESCE(NULLIF(TRIM({column}), ''), ?)")
        params.append(value)
        changed.append(column)

    # Counters belong to ONE source (ledger 106 step 6c). OpenAlex owns them for
    # any author it has a profile for: its numbers only go up (MAX), so a dip
    # during its rebuild windows cannot zero them. Another source (S2) counts a
    # different corpus: taking the larger of the two would mix them, and a
    # wrong match would stick, so it only fills a counter that is still empty,
    # and only for an author OpenAlex does not know.
    owned_by_openalex = profile.source == OPENALEX or bool(
        (db.execute("SELECT openalex_id FROM authors WHERE id = ?", (author_key,)).fetchone() or [""])[0]
    )
    for column, name in (("citedby", "cited_by"), ("h_index", "h_index"), ("works_count", "works_count")):
        value = profile.value(name)
        if not isinstance(value, int):
            continue
        if profile.source == OPENALEX:
            fields.append(f"{column} = MAX(COALESCE({column}, 0), ?)")
        elif not owned_by_openalex:
            fields.append(f"{column} = COALESCE(NULLIF({column}, 0), ?)")
        else:
            continue
        params.append(value)
        changed.append(column)

    # Topics — overwrite with fresh JSON when non-empty, preserve otherwise.
    interests = list(profile.value("topics") or ())
    if interests:
        serialised = _json_or_none(interests)
        if serialised:
            fields.append("interests = ?")
            params.append(serialised)
            changed.append("interests")

    # Institution history — replace wholesale when fresh list is non-empty.
    institutions = [inst.as_json() for inst in profile.value("institution_history") or ()]
    if institutions:
        serialised = _json_or_none(institutions)
        if serialised:
            fields.append("institutions = ?")
            params.append(serialised)
            changed.append("institutions")

    # Cited-by-year time series — same pattern.
    cited_by_year = profile.value("cited_by_year")
    if cited_by_year:
        serialised = _json_or_none(cited_by_year)
        if serialised:
            fields.append("cited_by_year = ?")
            params.append(serialised)
            changed.append("cited_by_year")

    fields.append("last_fetched_at = ?")
    params.append(utcnow().isoformat())

    if not fields:
        return {"updated": [], "skipped_reason": "no_changes"}

    params.append(author_key)
    sql = f"UPDATE authors SET {', '.join(fields)} WHERE id = ?"
    try:
        db.execute(sql, params)
        # Caller-owns-transaction: no-op inside a gated refresh unit (caller
        # commits), commit standalone for the maintenance-due hydration path.
        commit_unless_gated(db, label="apply_author_profile_update")
    except (sqlite3.IntegrityError, sqlite3.OperationalError) as exc:
        logger.warning("apply_author_profile_update failed for %s: %s", author_key, exc)
        return {"updated": [], "error": str(exc)}

    return {"updated": changed}


def refresh_author_centroid_safe(
    db: sqlite3.Connection,
    openalex_id: str | None,
) -> bool:
    """Convenience wrapper that swallows import/DB errors.

    Call this at the end of a deep refresh whether or not the refresh
    went through the modern OpenAlex backfill — the centroid should
    always reflect whatever embeddings we currently have for this
    author, and the helper is cheap when the embedding table is small
    or missing.
    """
    oid = str(openalex_id or "").strip()
    if not oid:
        return False
    try:
        from alma.application.author_backfill import refresh_author_centroid

        return bool(refresh_author_centroid(db, oid))
    except Exception as exc:
        logger.debug("centroid refresh failed for %s: %s", oid, exc)
        return False
