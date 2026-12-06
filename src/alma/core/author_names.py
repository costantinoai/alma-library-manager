"""Personal-name parsing + fuzzy compatibility for author deduplication.

The dedup scan flags two author rows as a possible duplicate when their names are
*compatible* — same surname, and given names that line up allowing for initials.
This is what catches "E. van Hove" ≈ "Emily van Hove" (and "González" ≈
"Gonzalez"), which neither the exact-normalized-name deduper nor the ORCID sweep
sees. It is deliberately diacritic- and format-insensitive.

Kept in `core` (no DB, no I/O) so it is unit-testable in isolation. The matcher
is intentionally a *recall* tool — false positives are expected and handled by
the user-facing reject system (`author_merge_rejections`), not by trying to be
clever here.
"""

from __future__ import annotations

import re
import unicodedata
from difflib import SequenceMatcher
from typing import NamedTuple

from alma.core.utils import normalize_text

# Surname particles (tussenvoegsels / nobiliary particles) that bind to the
# surname rather than standing as a given name. Lower-cased, diacritics stripped.
# Not exhaustive, but covers the common European + transliterated-Arabic cases.
_PARTICLES: frozenset[str] = frozenset(
    {
        "van", "von", "der", "den", "de", "del", "della", "di", "da", "dos", "das",
        "du", "la", "le", "el", "lo", "ter", "ten", "te", "bin", "ibn", "al",
        "abu", "mac", "mc", "st", "saint", "san", "santa", "vander", "vande",
        "op", "ut", "zur", "zum", "av", "af",
    }
)


class ParsedName(NamedTuple):
    given: tuple[str, ...]  # given-name tokens, in order (initials are 1 char)
    surname: str            # normalized surname, particles included (space-joined)


def _strip_diacritics(value: str) -> str:
    """NFKD-decompose and drop combining marks so "González" == "Gonzalez"."""
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def _normalize(value: str) -> str:
    """Lower-case, strip diacritics, drop periods, collapse separators."""
    text = _strip_diacritics(value or "").lower()
    # Periods/dashes/apostrophes inside names are noise for matching
    # ("J.-P." -> "j p", "O'Brien" -> "obrien" via the apostrophe drop below).
    for ch in (".", "’"):
        text = text.replace(ch, "" if ch == "’" else " ")
    text = text.replace("-", " ")
    return " ".join(text.split())


def parse_person_name(name: str) -> ParsedName | None:
    """Parse a display name into (given tokens, surname).

    Handles "Given Surname", "Surname, Given", multi-token surnames with
    particles ("van Hove", "de la Cruz"), and initials ("E.", "J-P"). Returns
    None when there's no usable surname (e.g. a single mononym or empty).
    """
    raw = (name or "").strip()
    if not raw:
        return None

    # "Surname, Given" form — the part before the first comma is the surname.
    if "," in raw:
        surname_part, _, given_part = raw.partition(",")
        surname_tokens = _normalize(surname_part).split()
        given_tokens = _normalize(given_part).split()
        if not surname_tokens:
            return None
        return ParsedName(tuple(given_tokens), " ".join(surname_tokens))

    tokens = _normalize(raw).split()
    if not tokens:
        return None
    if len(tokens) == 1:
        # A mononym — no given/surname split to match on. Treat as surname-only;
        # the matcher requires given tokens on both sides, so this won't match.
        return ParsedName((), tokens[0])

    # Surname = the last token plus any preceding run of particles
    # ("emily van hove" -> surname "van hove", given ["emily"]).
    i = len(tokens) - 1
    surname_parts = [tokens[i]]
    while i - 1 >= 1 and tokens[i - 1] in _PARTICLES:
        i -= 1
        surname_parts.insert(0, tokens[i])
    given = tokens[: i]
    return ParsedName(tuple(given), " ".join(surname_parts))


def _token_compatible(a: str, b: str) -> bool:
    """Two given-name tokens line up: equal, or one is an initial that prefixes
    the other ("e" ~ "emily", "j" ~ "john"). Empty never matches."""
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) == 1:
        return b.startswith(a)
    if len(b) == 1:
        return a.startswith(b)
    return False


# Confidence tiers, strongest first — the merge-review badge shows these.
CONFIDENCE_HIGH = "high"      # full first names equal (format/diacritic variant)
CONFIDENCE_MEDIUM = "medium"  # initial ↔ full first name (E. ↔ Emily)
CONFIDENCE_LOW = "low"        # initials only / weak


def name_match_confidence(name_a: str, name_b: str) -> str | None:
    """Confidence that two display names are the same person, or None if not a
    candidate at all.

    Rule (aggressive / max-recall): surnames must be equal and every aligned
    given token compatible (allowing initials); both names must carry at least
    one given token (a bare surname is too weak to propose). The tier reflects
    the strength of the FIRST given name:
      - high   : both full and equal           (emily ~ emily)
      - medium : one initial, one full          (e ~ emily)
      - low    : both initials                  (e ~ e)
    """
    pa = parse_person_name(name_a)
    pb = parse_person_name(name_b)
    if pa is None or pb is None:
        return None
    if not pa.surname or pa.surname != pb.surname:
        return None
    if not pa.given or not pb.given:
        return None
    # Every overlapping given position must be compatible (extra trailing middle
    # names on the longer one are fine).
    for ta, tb in zip(pa.given, pb.given):
        if not _token_compatible(ta, tb):
            return None
    fa, fb = pa.given[0], pb.given[0]
    a_initial, b_initial = len(fa) == 1, len(fb) == 1
    if not a_initial and not b_initial:
        return CONFIDENCE_HIGH  # both full and (compatible →) equal
    if a_initial and b_initial:
        return CONFIDENCE_LOW
    return CONFIDENCE_MEDIUM


# Generic institution words that carry no discriminating power — two unrelated
# affiliations both contain "University" / "Department", so a shared one of these
# is NOT corroboration. Diacritics already stripped by `_normalize`.
_AFFILIATION_STOPWORDS: frozenset[str] = frozenset(
    {
        "university", "universiteit", "universite", "universidad", "universitat",
        "universita", "college", "institute", "institut", "instituto",
        "department", "dept", "school", "faculty", "lab", "labs", "laboratory",
        "center", "centre", "research", "group", "division", "unit", "section",
        "hospital", "medical", "clinic", "national", "international", "state",
        "academy", "foundation", "society", "council", "and", "the", "for", "of",
        "des", "der", "von", "van", "di", "da",
    }
)


def _significant_tokens(affiliation: str | None) -> set[str]:
    """Discriminating affiliation tokens (≥3 chars, not a generic institution
    word). "KU Leuven" → {leuven}; "Katholieke Universiteit Leuven" → {katholieke,
    leuven}; "Department of Physics, MIT" → {physics, mit}."""
    norm = _normalize(affiliation or "")
    tokens = re.findall(r"[a-z0-9]+", norm)
    return {t for t in tokens if len(t) >= 3 and t not in _AFFILIATION_STOPWORDS}


def affiliations_corroborate(aff_a: str | None, aff_b: str | None) -> bool:
    """Do two affiliations share a discriminating token? Used to gate AUTO-merging
    a name·high match: "María González" and "Maria Gonzalez" both at "KU Leuven"
    are safe to auto-merge; two "John Smith" at different (or unknown) institutions
    are not. Empty/unknown on either side → not corroborated (→ manual review)."""
    ta = _significant_tokens(aff_a)
    tb = _significant_tokens(aff_b)
    if not ta or not tb:
        return False
    return bool(ta & tb)


# ---------------------------------------------------------------------------
# Author-LIST strings (``papers.authors``) and display surnames
# ---------------------------------------------------------------------------
# ``papers.authors`` arrives in several shapes depending on where a paper came
# from — OpenAlex display lists ("Jane Q. Doe, John Roe"), BibTeX ("Doe, Jane
# and Roe, John"), semicolon lists, and BibTeX-style "Last, First, Last,
# First". Enrichment (author matching) and the PDF store (a readable file
# name) read the individual names through here.

_NAME_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv", "v", "phd", "md", "msc", "ms", "ma"})


def is_name_suffix(value: str) -> bool:
    """True for a generational/degree suffix token ("Jr.", "III", "PhD")."""
    token = re.sub(r"[^a-z0-9]+", "", (value or "").lower())
    return bool(token) and token in _NAME_SUFFIXES


def first_last_name(name: str) -> str:
    """"Last, First[, Suffix]" as "First Last[ Suffix]"; any other name unchanged."""
    text = " ".join((name or "").split()).strip(" ,;")
    parts = [p.strip() for p in text.split(",") if p.strip()]
    if len(parts) < 2:
        return text
    flipped = f"{parts[1]} {parts[0]}"
    suffix = " ".join(parts[2:])
    return f"{flipped} {suffix}" if suffix and is_name_suffix(suffix) else flipped


def _is_given_name(segment: str) -> bool:
    """A comma segment that can only be the given-name half of "Last, First".

    One bare word, or nothing but initials ("J. K."). "Jane Doe" is a whole
    person, because the stored comma form is mostly "First Last, First Last".
    """
    words = segment.split()
    return len(words) == 1 or all(re.fullmatch(r"\w\.?", word) for word in words)


def _pair_comma_segments(segments: list[str]) -> list[str]:
    """Rebuild the people in a comma-only author list, left to right.

    Three stored forms meet here: "First Last, First Last" from OpenAlex,
    "Last, First, Last, First" from a Zotero RDF import, and a mix of the two
    where only some names were inverted. A bare surname joins the given name
    after it. A word left alone is a one-word author ("Daneault", "Eurohaptics").
    """
    if len(segments) == 2 and " " not in segments[0]:
        return [first_last_name(", ".join(segments))]
    names: list[str] = []
    idx = 0
    while idx < len(segments):
        segment = segments[idx]
        following = segments[idx + 1] if idx + 1 < len(segments) else ""
        if (
            " " not in segment
            and following
            and _is_given_name(following)
            and not is_name_suffix(following)
        ):
            name = f"{following} {segment}"
            idx += 2
            if idx < len(segments) and is_name_suffix(segments[idx]):
                name = f"{name} {segments[idx]}"
                idx += 1
            names.append(name)
            continue
        names.append(segment)
        idx += 1
    return names


def parse_author_names(authors: str) -> list[str]:
    """Split a stored ``papers.authors`` string into "First Last" names, in order.

    THE parser of the stored form. ``frontend/src/lib/authorNames.ts`` holds the
    same rule, and both run the cases in
    ``frontend/src/lib/authorNames.cases.json``, so change them together.

    - Semicolons (a BibTeX import) separate people, each possibly "Last, First".
    - Otherwise commas separate, see :func:`_pair_comma_segments`.
    - "and" and "&" separate only in a string with no comma, because a list
      with commas holds consortia such as "Health and Aging Brain Study".
    - "et al." is not a person.
    """
    text = " ".join((authors or "").split())
    if not text:
        return []

    if ";" in text:
        names = [first_last_name(p) for p in text.split(";")]
    elif "," in text:
        segments = [re.sub(r"^(and|&)\s+", "", p.strip(), flags=re.IGNORECASE) for p in text.split(",")]
        names = _pair_comma_segments([s for s in segments if s])
    else:
        names = [p.strip() for p in re.split(r"\s+(?:and|&)\s+", text, flags=re.IGNORECASE)]
    return [n for n in names if n and n.lower().rstrip(".") != "et al"]


def surname(name: str) -> str:
    """The DISPLAY family name of one "First Last" (or "Last, First") name.

    Unlike :func:`parse_person_name` (a normalized matching key), this keeps
    the name as written — case and diacritics — for human-facing uses such as
    a file name. Trailing suffixes are skipped ("Martin Luther King Jr." →
    "King"); a "Last, First" form returns the part before the comma.
    Particles (the shared ``_PARTICLES`` set) stay with the family name: a
    lowercase particle always ("Ludwig van Beethoven" → "van Beethoven"), a
    capitalised one only when another particle follows it ("Hans Op de
    Beeck" → "Op de Beeck"; "Vincent Van Gogh" → "Gogh" is the accepted
    ambiguity).
    """
    clean = " ".join((name or "").split())
    if not clean:
        return ""
    if "," in clean:
        return clean.split(",", 1)[0].strip()
    tokens = clean.split(" ")
    while len(tokens) > 1 and is_name_suffix(tokens[-1]):
        tokens.pop()

    def _is_particle(token: str) -> bool:
        return _normalize(token) in _PARTICLES

    start = len(tokens) - 1
    while start > 1:  # never swallow the given name
        prev = tokens[start - 1]
        if not _is_particle(prev):
            break
        follows_particle = _is_particle(tokens[start]) and start < len(tokens) - 1
        if prev == prev.lower() or follows_particle:
            start -= 1
            continue
        break
    return " ".join(tokens[start:])


#: The lowest alignment at which two spellings may name one person: a shared
#: surname with the same first name, a first initial, or a first-name prefix of
#: three letters or more ("Jon" / "Jonathan"), or a compound surname of which
#: the other spelling keeps a part ("Maria Garcia" / "Maria Garcia Lopez").
#: The same tokens in another order ("Doe Jane" / "Jane Doe") reach it too.
#: Two full first names that only share an initial ("John" / "Jane",
#: 0.62-0.72) are below it.
_SAME_PERSON_ALIGNMENT = 0.74


def _person_name_tokens(name: str) -> list[str]:
    """Lower-case name tokens in "First Last" order ("Doe, Jane" reads as "Jane Doe")."""
    return [token for token in normalize_text(first_last_name(name)).split() if token]


def _compound_surname_match(a: list[str], b: list[str]) -> bool:
    """True when one spelling keeps part of the other's compound surname.

    "Maria Garcia" / "Maria Garcia Lopez", "M. Garcia" / "Maria Garcia Lopez":
    the given names agree (equal, or an initial and a full name) and every
    surname token of the shorter name appears, in order, in the longer name's
    surname part. "John Doe" / "Jane Doe" never gets here (same last token).
    """
    shorter, longer = sorted((a, b), key=len)
    if len(shorter) < 2:
        return False
    given_short, given_long = shorter[0], longer[0]
    if not (
        given_short == given_long
        or (min(len(given_short), len(given_long)) == 1 and given_short[0] == given_long[0])
    ):
        return False
    surname = iter(longer[1:])
    return all(token in surname for token in shorter[1:])  # in order: `in` consumes the iterator


def _author_name_alignment(author_name: str, candidate_name: str) -> float:
    """Return a conservative 0..1 alignment score for person-name matching."""
    source_tokens = _person_name_tokens(author_name)
    candidate_tokens = _person_name_tokens(candidate_name)
    if not source_tokens or not candidate_tokens:
        return 0.0
    if source_tokens == candidate_tokens:
        return 1.0
    if sorted(source_tokens) == sorted(candidate_tokens):
        # The same tokens in another order ("Doe Jane" / "Jane Doe": surname
        # first, no comma) name one person; never more than the bar.
        return _SAME_PERSON_ALIGNMENT

    source_first = source_tokens[0]
    candidate_first = candidate_tokens[0]
    source_last = source_tokens[-1]
    candidate_last = candidate_tokens[-1]
    if source_last != candidate_last:
        # A compound surname one spelling shortened ("Garcia" in "Garcia Lopez").
        return (
            _SAME_PERSON_ALIGNMENT
            if _compound_surname_match(source_tokens, candidate_tokens)
            else 0.0
        )

    seq_ratio = SequenceMatcher(None, " ".join(source_tokens), " ".join(candidate_tokens)).ratio()
    if source_first == candidate_first:
        return max(0.9, seq_ratio)
    if source_first[:1] and source_first[:1] == candidate_first[:1]:
        if len(source_first) == 1 or len(candidate_first) == 1:
            return max(0.84, min(0.92, seq_ratio))
        shorter = min(len(source_first), len(candidate_first))
        if shorter >= 3 and (
            source_first.startswith(candidate_first) or candidate_first.startswith(source_first)
        ):
            return max(0.86, min(0.94, seq_ratio))
        return max(0.62, min(0.72, seq_ratio))
    return 0.0


def same_person_name(author_name: str, candidate_name: str) -> bool:
    """THE yes/no form of the person-name rule (`_author_name_alignment`).

    The one "same person?" rule (ledger 125, G31: measured against the
    parse-based rule on real author pairs, fewer errors, and it reads reversed
    and compound-surname spellings).
    """
    return _author_name_alignment(author_name, candidate_name) >= _SAME_PERSON_ALIGNMENT
