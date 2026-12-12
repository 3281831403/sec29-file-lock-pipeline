"""Intake for one batch.

Each line carries four tab separated facts and is taken whole or refused under
the first rule it broke.  A refused line never reaches the table, and every
refusal is counted under its own code so the nightly summary can explain a short
batch.  Nothing downstream ever sees a half-read line.
"""

from __future__ import annotations

import re

from . import Tally, PHASES

_GROUP = re.compile(r"^proc-[0-9]{2}$")
_ITEM = re.compile(r"^/var/lock/[a-z]{3,8}/[a-z0-9._-]{3,20}\.lock$")


def read(lines, tally=None):
    """Split raw lines into records; returns ``(records, refused)``."""
    tally = Tally() if tally is None else tally
    records = []
    refused = {}

    def refuse(code):
        refused[code] = refused.get(code, 0) + 1

    for line in lines:
        tally.charge(1)
        parts = line.strip().split("\t")
        if len(parts) != 4:
            refuse("bad_shape")
            continue
        name, entry, metric_text, flag = parts
        if not _GROUP.match(name):
            refuse("bad_process")
            continue
        if not _ITEM.match(entry):
            refuse("bad_path")
            continue
        if not metric_text.isdigit():
            refuse("bad_hold_ms")
            continue
        metric = int(metric_text)
        if not 1 <= metric <= 240:
            refuse("bad_hold_ms")
            continue
        if flag not in PHASES:
            refuse("bad_phase")
            continue
        tally.charge(2)
        records.append(
            {
                "id": len(records),
                "process": name,
                "path": entry,
                "hold_ms": metric,
                "phase": flag,
            }
        )
    return records, refused
