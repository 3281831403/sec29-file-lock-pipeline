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

_MIN_FLOOR = 0
_MAX_FLOOR = 8
_MIN_TAKE = 1
_MAX_TAKE = 10
_SPEC_KEYS = frozenset(("process", "min_stuck", "take"))


def valid(spec):
    """Return ``(ok, reason)`` for a question."""
    if not isinstance(spec, dict):
        return False, "spec_shape"
    if set(spec) != _SPEC_KEYS:
        return False, "spec_keys"
    name = spec["process"]
    if not isinstance(name, str) or not _GROUP.match(name):
        return False, "spec_process"
    floor = spec["min_stuck"]
    if not isinstance(floor, int) or isinstance(floor, bool):
        return False, "spec_min_stuck"
    if not _MIN_FLOOR <= floor <= _MAX_FLOOR:
        return False, "spec_min_stuck"
    take = spec["take"]
    if not isinstance(take, int) or isinstance(take, bool):
        return False, "spec_take"
    if not _MIN_TAKE <= take <= _MAX_TAKE:
        return False, "spec_take"
    return True, ""


def run(index, memo, spec, tally=None):
    """Assemble the rows for an already screened question."""
    tally = Tally() if tally is None else tally
    name = spec["process"]
    floor = spec["min_stuck"]
    take = spec["take"]
    key = (name, floor, take)

    cached = memo.take(key)
    if cached is not None:
        return cached

    by_id = index["by_id"]
    rows = []
    for entry, ids in index["groups"].get(name, {}).items():
        tally.charge(1)
        count = 0
        peak = 0
        for rid in ids:
            tally.charge(1)
            record = by_id[rid]
            if record["phase"] != "stuck":
                continue
            count += 1
            if record["hold_ms"] > peak:
                peak = record["hold_ms"]
        if count < floor:
            continue
        rows.append({"path": entry, "stuck_attempts": count, "longest_ms": peak})
    rows.sort(key=lambda row: (-row["stuck_attempts"], -row["longest_ms"], row["path"]))
    rows = rows[:take]
    memo.hold(key, rows)
    return rows
