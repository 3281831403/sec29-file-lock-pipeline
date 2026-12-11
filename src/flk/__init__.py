"""Lock hold audit for a batch box.  Every process that takes a lock reports how long it held it and whether the release actually happened or the lock was left stuck.

Stages exchange plain dicts; these shapes are the frozen contract:

    Record = {"id": int, "process": str, "path": str, "hold_ms": int,
              "phase": str}
    Row    = {"path": str, "stuck_attempts": int, "longest_ms": int}
    Spec   = {"process": str, "min_stuck": int, "take": int}

One line is one lock attempt: which process took it, which file it guarded, how long the hold lasted in milliseconds and whether the lock was released or left stuck.  A row is one file on one process: how many attempts were left stuck and the longest hold behind them.

Every stage charges abstract work units for what it touches.  A caller may hand
in a :class:`Tally`; without one the stage keeps a throw-away counter.
"""

from __future__ import annotations

__all__ = ["Tally", "PHASES", "__version__"]

__version__ = "1"

PHASES = ("released", "stuck")


class Tally:
    """Counts abstract work units charged by the stages that touch a line."""

    __slots__ = ("units",)

    def __init__(self):
        self.units = 0

    def charge(self, amount=1):
        amount = int(amount)
        if amount > 0:
            self.units += amount

    def reset(self):
        self.units = 0

    def __repr__(self):  # pragma: no cover - debugging aid
        return "Tally(units=%d)" % self.units
