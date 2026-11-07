#!/usr/bin/env python3
"""Read a `py-spy record --format raw --threads --idle` profile and check the backend's write discipline.

From ledger 104, session alma-library-manager-9a (versioned in v0.25.2).

Usage: python -I scripts/pyspy_check.py <profile.txt> [focus_substring]

Reports, from sampled stacks (25 Hz):
- samples per thread (by its outermost meaningful frame);
- NETWORK UNDER WRITE: stacks holding a write unit (write_section / run_write_unit) while inside an
  HTTP client or socket call. Golden rule 1 says this must be zero;
- waits on the writer gate (a thread blocked acquiring it) and their durations in samples;
- the top frames of the focus operation (default: the Feed monitor refresh).

How to record a profile: docs/operations/performance.md, "Profiling the backend with py-spy".
"""

from __future__ import annotations

import re
import sys
from collections import Counter
from dataclasses import dataclass, field

RATE = 25.0
WRITE_MARKERS = ("write_section (alma/core/db_write.py", "run_write_unit (alma/core/db_write.py")
NET_MARKERS = ("httpx/", "httpcore/", "requests/", "urllib3/", "socket.py", "ssl.py", "http/client.py")
# A thread blocked acquiring the process writer gate (`with _WRITER_GATE:` inside `_writer_gate`) has that
# frame INNERMOST; a thread already inside the gated block has deeper frames below it. (An earlier
# pattern matching `acquire|wait` never fired.)
GATE_WAIT = re.compile(r";_writer_gate \(alma/core/db_write\.py:\d+\)$")


@dataclass
class Report:
    total: int = 0
    threads: Counter = field(default_factory=Counter)
    net_under_write: Counter = field(default_factory=Counter)
    gate_waits: Counter = field(default_factory=Counter)
    focus_frames: Counter = field(default_factory=Counter)
    focus_total: int = 0


def analyse(lines, focus: str = "refresh_feed_monitor") -> Report:
    """Fold raw py-spy lines (`frame;frame;... <count>`) into a :class:`Report`."""
    report = Report()
    for line in lines:
        line = line.rstrip("\n")
        if not line:
            continue
        stack, _, count = line.rpartition(" ")
        try:
            n = int(count)
        except ValueError:
            continue
        report.total += n
        frames = stack.split(";")
        thread = frames[0]
        report.threads[thread.split(":", 1)[-1].strip() or thread] += n
        in_write = any(m in stack for m in WRITE_MARKERS)
        in_net = any(m in stack for m in NET_MARKERS)
        if in_write and in_net:
            # name the alma frame closest to the network call
            alma = [f for f in frames if "(alma/" in f]
            report.net_under_write[alma[-1] if alma else frames[-1]] += n
        if GATE_WAIT.search(stack):
            alma = [f for f in frames if "(alma/" in f and "db_write.py" not in f]
            report.gate_waits[alma[-1] if alma else "?"] += n
        if focus in stack:
            report.focus_total += n
            alma = [f for f in frames if "(alma/" in f]
            if alma:
                report.focus_frames[alma[-1]] += n
    return report


def render(path: str, focus: str, report: Report) -> str:
    out = [
        f"profile: {path}",
        f"total samples: {report.total} (~{report.total / RATE:.0f} thread-seconds at {RATE:.0f} Hz)",
        "\nsamples by thread (top 8):",
        *(f"  {n:7d}  {name}" for name, n in report.threads.most_common(8)),
        f"\nNETWORK UNDER WRITE (must be 0): {sum(report.net_under_write.values())} samples",
        *(f"  {n:7d}  {frame}" for frame, n in report.net_under_write.most_common(10)),
        f"\nwaits on the writer gate: {sum(report.gate_waits.values())} samples "
        f"(~{sum(report.gate_waits.values()) / RATE:.1f} s)",
        *(f"  {n:7d}  {frame}" for frame, n in report.gate_waits.most_common(10)),
        f"\nfocus '{focus}': {report.focus_total} samples (~{report.focus_total / RATE:.1f} s); innermost alma frames:",
        *(f"  {n:7d}  {frame}" for frame, n in report.focus_frames.most_common(12)),
    ]
    return "\n".join(out)


def main() -> None:
    path = sys.argv[1]
    focus = sys.argv[2] if len(sys.argv) > 2 else "refresh_feed_monitor"
    with open(path, encoding="utf-8", errors="replace") as handle:
        report = analyse(handle, focus)
    print(render(path, focus, report))


if __name__ == "__main__":
    main()
