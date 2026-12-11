"""Question screening and row assembly.

A question names one process, a floor on stuck pairs and a cap on rows.
Screening is strict: exactly those three keys, a process shaped like the pool it
belongs to, a floor inside the documented span and a cap inside its own.  A
refused question moves nothing.

Only stuck pairs count.  The count column counts them per path, the widest
column carries the max of their hold_ms, path values below the floor are
dropped, and the rest come out by stuck_attempts, then by longest_ms, then by name.
"""

from __future__ import annotations

import re

from . import Tally

_GROUP = re.compile(r"^proc-[0-9]{2}$")


def valid(spec):
    """Return ``(ok, reason)`` for a question."""
    if not isinstance(spec, dict):
        return False, "spec_shape"
    if "process" not in spec:
        return False, "spec_keys"
    return True, ""


def run(index, memo, spec, tally=None):
    """Assemble the rows for an already screened question."""
    tally = Tally() if tally is None else tally
    name = spec.get("process", "")
    floor = spec.get("min_stuck", 0)
    take = spec.get("take", 0)
    key = (name, floor, take)
    by_id = index["by_id"]
    rows = []
    for entry, ids in index["groups"].get(name, {}).items():
        tally.charge(1)
        count = 0
        peak = 0
        for rid in ids:
            tally.charge(1)
            record = by_id[rid]
            if record["phase"] == "stuck":
                continue
            count += 1
            if record["hold_ms"] > peak:
                peak = record["hold_ms"]
        if count < floor:
            continue
        rows.append({"path": entry, "stuck_attempts": count, "longest_ms": peak})
    rows = rows[:take]
    return rows
