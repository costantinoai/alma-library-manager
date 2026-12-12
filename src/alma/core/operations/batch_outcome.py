"""What a batch job actually achieved, for its terminal Activity row.

A sweep walks many items and keeps going past one that fails, so returning
normally proves nothing about how the batch went. A runner states it by putting
``batch_outcome(...)`` in its result under the key ``"batch"``;
``set_job_status`` then settles the terminal row from it, so a self-stamping
sweep and one finalized by ``schedule_immediate`` cross the same rule:

* nothing failed: ``completed``.
* some failed: still ``completed``, with a message that opens ``Partial:`` and
  gives the counts, and ``result.batch.state == "partial"`` for the UI. There is
  no ``partial`` status on purpose: every reader of the ledger (Home's pills,
  ``last_success_at``, Health's failed-job count) treats ``completed`` as "ran",
  and a partial sweep is routine, its failures are retried by a later run.
* every attempted item failed: ``failed``.

A job whose result is nested per part (``authors.suggestions_periodic`` keeps
one summary per source) puts a ``batch`` in each part instead. The parts are
then combined into one batch under ``result["batch"]`` with the same rule over
the summed counts, so the run fails only when no part achieved anything, and the
headline gives the counts of each part.
"""

from __future__ import annotations

from typing import Any, Literal

BatchState = Literal["clean", "partial", "failed"]


def batch_outcome(
    *,
    attempted: int,
    failed: int,
    noun: str,
    incomplete: int = 0,
) -> dict[str, Any]:
    """Describe one batch. Goes in the job's result as ``result["batch"]``.

    ``attempted`` counts items the run actually tried, not what it planned to
    reach, so a cancelled run is not reported against its whole backlog.
    ``failed`` items achieved nothing. ``incomplete`` items did their main work
    and missed a later step: they make the batch partial, never failed.
    """
    state: BatchState = "clean"
    if attempted > 0 and failed >= attempted:
        state = "failed"
    elif failed or incomplete:
        state = "partial"
    return {
        "attempted": attempted,
        "succeeded": max(0, attempted - failed),
        "failed": failed,
        "incomplete": incomplete,
        "noun": noun,
        "state": state,
    }


def _counts(batch: dict[str, Any]) -> str:
    """The counts of one batch: done of attempted, then failed and incomplete if any."""
    parts = [f"{batch['succeeded']} of {batch['attempted']} {batch['noun']} done"]
    if batch["failed"]:
        parts.append(f"{batch['failed']} failed")
    if batch["incomplete"]:
        parts.append(f"{batch['incomplete']} incomplete")
    return ", ".join(parts)


def _headline(batch: dict[str, Any]) -> str:
    """The one line that says how the batch went."""
    parts = batch.get("parts")
    if parts:
        # A combined batch: each part's counts, under the state of the whole.
        body = "; ".join(f"{name} {_counts(part)}" for name, part in parts.items())
        prefix = {"clean": "", "partial": "Partial: ", "failed": "Failed: "}[batch["state"]]
        return prefix + body
    if batch["state"] == "failed":
        return f"All {batch['attempted']} {batch['noun']} failed"
    if batch["state"] == "clean":
        return f"{batch['succeeded']} of {batch['attempted']} {batch['noun']} done"
    return "Partial: " + _counts(batch)


def _combined_batch(result: dict[str, Any]) -> dict[str, Any] | None:
    """One batch for a result nested per part, or None when no part carries one.

    The counts are summed, so the whole is failed only when every attempted
    item of every part failed, and partial when any part had a failure.
    """
    parts = {
        name: value["batch"]
        for name, value in result.items()
        if isinstance(value, dict) and isinstance(value.get("batch"), dict)
    }
    if not parts:
        return None
    combined = batch_outcome(
        attempted=sum(part["attempted"] for part in parts.values()),
        failed=sum(part["failed"] for part in parts.values()),
        incomplete=sum(part["incomplete"] for part in parts.values()),
        noun="items",
    )
    return {**combined, "parts": parts}


def settle_batch_fields(fields: dict[str, Any]) -> dict[str, Any]:
    """Apply a batch outcome to the fields of a terminal ``completed`` write.

    Only ``completed`` is settled: a run that was cancelled or raised has already
    said what happened to it. Fields without a batch pass through unchanged. A
    result nested per part gets the combined batch under ``result["batch"]``,
    where the UI and Health read it.
    """
    result = fields.get("result")
    if fields.get("status") != "completed" or not isinstance(result, dict):
        return fields
    batch = result.get("batch")
    if not isinstance(batch, dict):
        batch = _combined_batch(result)
        if batch is None:
            return fields
        fields = {**fields, "result": {**result, "batch": batch}}

    settled = dict(fields)
    headline = _headline(batch)
    message = str(fields.get("message") or "").strip()
    if batch["state"] == "clean":
        settled["message"] = message or headline
        return settled
    settled["message"] = f"{headline} · {message}" if message else headline
    if batch["state"] == "failed":
        settled["status"] = "failed"
        settled["error"] = headline
    return settled
