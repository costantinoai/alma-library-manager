"""Logic version stamps for materialized views whose payload depends on code, not only on data.

A materialized view rebuilds when its fingerprint changes, and the fingerprint hashes the
input data (row counts, latest timestamps). A change to how a payload is computed leaves
those inputs identical, so the stale payload would keep being served. A version literal
stamped into the fingerprint fixes that: bump it whenever the build logic of its views
changes, and every dependent view rebuilds in the background on its next read.

Usage, when a view is registered::

    from alma.ai.graph_versions import INSIGHTS_LOGIC_VERSION, with_version
    mv.register(mv.View(
        key="insights:overview",
        fingerprint_sql=with_version(overview_fingerprint_sql, INSIGHTS_LOGIC_VERSION),
        ...
    ))
"""

from __future__ import annotations

# The Insights overview and diagnostics payloads.
# 2026.12-1: a paper's outcome reads one current verdict, not a sum of sources.
# 2026.12-2: a plain Save is a small positive verdict in a paper's outcome.
INSIGHTS_LOGIC_VERSION = "2026.12-2"


def with_version(fingerprint_sql: str, *versions: str) -> str:
    """Append logic-version literal(s) to a fingerprint SELECT.

    Wraps the original fingerprint SQL as a subquery and adds the version
    strings as extra selected columns, so a logic change (not just a data
    change) shifts the hashed fingerprint row and forces a rebuild. Robust to
    the original's shape (with or without FROM/WHERE). No-op-safe: passing no
    versions returns the original unchanged.
    """
    if not versions:
        return fingerprint_sql
    literals = ", ".join(f"'{v}'" for v in versions)
    return f"SELECT *, {literals} AS _logic_version FROM (\n{fingerprint_sql.strip()}\n)"
