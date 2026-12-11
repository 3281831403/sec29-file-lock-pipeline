"""Public checks for sec29-file-lock-pipeline.

The batch is generated deterministically, so a failure is reproducible.  These
checks pin what a batch reports about itself, what a row looks like, how the
floor trims a row list, and that a broken line never reaches the table.
"""

from __future__ import annotations

import json
import random
import re

from flk import PHASES, pipeline

SEED = 51
CORPUS = 280
BAD = 20
QUERIES = 28
CAPACITY = 3

LARGE_CORPUS = 2800
LARGE_BAD = 200
LARGE_QUERIES = 280

ACCEPTED = CORPUS - BAD
LARGE_ACCEPTED = LARGE_CORPUS - LARGE_BAD

GROUPS = (
    "proc-01",
    "proc-02",
    "proc-03",
    "proc-04",
    "proc-05",
    "proc-06",
    "proc-07",
    "proc-08",
    "proc-09",
    "proc-10",
    "proc-11",
    "proc-12",
)
ITEMS = (
    "/var/lock/jobs/queue.lock",
    "/var/lock/jobs/index.lock",
    "/var/lock/state/wal.lock",
    "/var/lock/state/meta.lock",
    "/var/lock/export/batch.lock",
    "/var/lock/export/trace.lock",
    "/var/lock/agent/lease.lock",
    "/var/lock/agent/probe.lock",
    "/var/lock/queue/retry.lock",
)
FLOORS = (0, 1, 2, 4, 6)
TAKES = (1, 2, 3, 4, 6)
CAPACITIES = (0, 1, 2, 3)

EXPECTED_FIELDS = {
    "accepted",
    "rejected",
    "reject_reasons",
    "records",
    "processes",
    "requests",
    "served",
    "store_hits",
    "store_misses",
    "busiest_processes",
    "version",
}

_GROUP_RE = re.compile(r"^proc-[0-9]{2}$")
_ITEM_RE = re.compile(r"^/var/lock/[a-z]{3,8}/[a-z0-9._-]{3,20}\.lock$")


def bad_lines():
    """20 broken lines, spread over the five refusal codes."""
    return [
        "proc-01\t/var/lock/jobs/queue.lock\t1",
        "proc-01\t/var/lock/jobs/queue.lock\t1\tstuck\textra",
        "",
        "   ",
        "PROC-01\t/var/lock/jobs/queue.lock\t1\tstuck",
        "proc-0\t/var/lock/jobs/queue.lock\t1\tstuck",
        "proc_01\t/var/lock/jobs/queue.lock\t1\tstuck",
        "runner\t/var/lock/jobs/queue.lock\t1\tstuck",
        "proc-01\tvar/lock/jobs/queue.lock\t1\tstuck",
        "proc-01\t/VAR/LOCK/JOBS/QUEUE.LOCK\t1\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock!\t1\tstuck",
        "proc-01\t\t1\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock\t\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock\t0\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock\t241\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock\tx\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock\t-3\tstuck",
        "proc-01\t/var/lock/jobs/queue.lock\t1\tSTUCK",
        "proc-01\t/var/lock/jobs/queue.lock\t1\tdirty",
        "proc-01\t/var/lock/jobs/queue.lock\t1\t",
    ]


def malformed_24():
    """Twenty four broken lines spread over the five refusal codes."""
    return [
        "proc-02\t/var/lock/jobs/index.lock\t1",
        "proc-02\t/var/lock/jobs/index.lock\t1\treleased\textra",
        "",
        "  ",
        "PROC-02\t/var/lock/jobs/index.lock\t1\treleased",
        "proc-0\t/var/lock/jobs/index.lock\t1\treleased",
        "proc_02\t/var/lock/jobs/index.lock\t1\treleased",
        "*\t/var/lock/jobs/index.lock\t1\treleased",
        "proc-02\tvar/lock/jobs/index.lock\t1\treleased",
        "proc-02\t/VAR/LOCK/JOBS/INDEX.LOCK\t1\treleased",
        "proc-02\t/var/lock/jobs/index.lock!\t1\treleased",
        "proc-02\t\t1\treleased",
        "proc-02\t/var/lock/jobs/index.lock\t\treleased",
        "proc-02\t/var/lock/jobs/index.lock\t0\treleased",
        "proc-02\t/var/lock/jobs/index.lock\t241\treleased",
        "proc-02\t/var/lock/jobs/index.lock\tx\treleased",
        "proc-02\t/var/lock/jobs/index.lock\t-3\treleased",
        "proc-02\t/var/lock/jobs/index.lock\t 12\treleased",
        "proc-02\t/var/lock/jobs/index.lock\t1\tRELEASED",
        "proc-02\t/var/lock/jobs/index.lock\t1\tstale",
        "proc-02\t/var/lock/jobs/index.lock\t1\t",
        "proc-02\t/var/lock/jobs/index.lock\t+12\treleased",
        "pro\t/var/lock/jobs/index.lock\t1\treleased",
        "proc-02\t/var/lock/jobs/index.lock/x\t1\treleased",
    ]

def make_lines(seed, n):
    """Deterministic batch: one line per process first, then a seeded spread."""
    rng = random.Random(seed)
    out = []
    for position in range(n):
        if position < len(GROUPS):
            name = GROUPS[position]
        else:
            name = rng.choice(GROUPS)
        entry = rng.choice(ITEMS)
        flag = "stuck" if rng.random() < 0.55 else "released"
        out.append("\t".join([
            name,
            entry,
            str(rng.randint(1, 240)),
            flag,
        ]))
    return out


def batch_with_rejects(seed, total, bad):
    good = make_lines(seed, total - bad)
    half = len(good) // 2
    broken = bad_lines()
    noisy = [broken[position % len(broken)] for position in range(bad)]
    return good[:half] + noisy + good[half:]


def parse_reference(lines):
    """Independent reading of a batch, used as ground truth."""
    records = []
    for line in lines:
        parts = line.strip().split("\t")
        if len(parts) != 4:
            continue
        name, entry, metric_text, flag = parts
        if not _GROUP_RE.match(name):
            continue
        if not _ITEM_RE.match(entry):
            continue
        if not metric_text.isdigit():
            continue
        metric = int(metric_text)
        if metric < 1 or metric > 240:
            continue
        if flag not in PHASES:
            continue
        records.append(
            {
                "id": len(records),
                "process": name,
                "path": entry,
                "hold_ms": metric,
                "phase": flag,
            }
        )
    return records


def reference_rows(records, spec):
    """Independent answer to one question, from records only."""
    groups = {}
    for record in records:
        if record["process"] != spec["process"]:
            continue
        slot = groups.setdefault(record["path"], {"count": 0, "peak": 0})
        if record["phase"] != "stuck":
            continue
        slot["count"] += 1
        if record["hold_ms"] > slot["peak"]:
            slot["peak"] = record["hold_ms"]

    rows = [
        {"path": entry, "stuck_attempts": slot["count"], "longest_ms": slot["peak"]}
        for entry, slot in groups.items()
        if slot["count"] >= spec["min_stuck"]
    ]
    rows.sort(key=lambda row: (-row["stuck_attempts"], -row["longest_ms"], row["path"]))
    return rows[: spec["take"]]


def spec_at(name, floor, take):
    return {"process": name, "min_stuck": floor, "take": take}


def make_specs(seed, n, take=None):
    rng = random.Random(seed)
    out = []
    for _ in range(n):
        out.append(spec_at(rng.choice(GROUPS), rng.choice(FLOORS),
                           take if take is not None else rng.choice(TAKES)))
    return out


def f1(got, want):
    got_items = {row["path"] for row in got}
    want_items = {row["path"] for row in want}
    if not want_items:
        return 1.0 if not got_items else 0.0
    if not got_items:
        return 0.0
    common = len(got_items & want_items)
    if not common:
        return 0.0
    precision = common / len(got_items)
    recall = common / len(want_items)
    return 2 * precision * recall / (precision + recall)


BAD_SPECS = [
    "not a question",
    None,
    9,
    {},
    {"process": GROUPS[0], "min_stuck": 1},
    {"process": GROUPS[0], "min_stuck": 1, "take": 3, "path": 1},
    {"process": "", "min_stuck": 1, "take": 3},
    {"path": GROUPS[0], "min_stuck": 1, "take": 3},
    {"process": GROUPS[0].upper(), "min_stuck": 1, "take": 3},
    {"process": GROUPS[0], "min_stuck": -1, "take": 3},
    {"process": GROUPS[0], "min_stuck": 9, "take": 3},
    {"process": GROUPS[0], "min_stuck": 1, "take": 0},
    {"process": GROUPS[0], "min_stuck": 1, "take": 11},
    {"process": GROUPS[0], "min_stuck": True, "take": 3},
]


def test_batch_counts_taken_and_refused_lines():
    lines = make_lines(SEED + 21, 48) + bad_lines()
    state = pipeline.open_batch(lines)
    report = pipeline.summary(state)
    assert report["accepted"] == 48
    assert report["rejected"] == BAD
    assert report["records"] == 48
    assert sum(report["reject_reasons"].values()) == BAD


def test_row_shape_and_ranking():
    lines = make_lines(SEED + 22, 240)
    reference = parse_reference(lines)
    state = pipeline.open_batch(lines)
    spec = spec_at(GROUPS[0], 1, 5)
    answer = pipeline.ask(state, spec)
    assert answer["ok"] is True
    rows = answer["rows"]
    assert isinstance(rows, list)
    assert rows
    assert len(rows) <= 5
    for row in rows:
        assert set(row) == {"path", "stuck_attempts", "longest_ms"}
        assert isinstance(row["stuck_attempts"], int) and not isinstance(row["stuck_attempts"], bool)
        assert isinstance(row["longest_ms"], int)
        assert row["stuck_attempts"] >= 1
    assert [(row["path"], row["stuck_attempts"], row["longest_ms"]) for row in rows] == [
        (row["path"], row["stuck_attempts"], row["longest_ms"]) for row in reference_rows(reference, spec)
    ]
    order = [(-row["stuck_attempts"], -row["longest_ms"], row["path"]) for row in rows]
    assert order == sorted(order)


def test_floor_narrows_the_row_list():
    lines = make_lines(SEED + 23, 200)
    reference = parse_reference(lines)
    state = pipeline.open_batch(lines)
    for floor in FLOORS:
        spec = spec_at(GROUPS[1], floor, 10)
        got = pipeline.ask(state, spec)["rows"]
        assert got == reference_rows(reference, spec), floor
        assert all(row["stuck_attempts"] >= floor for row in got), floor


def test_refused_lines_stay_out_of_the_table():
    good = make_lines(SEED + 24, 32)
    lines = good[:16] + bad_lines() + good[16:]
    state = pipeline.open_batch(lines)
    report = pipeline.summary(state)
    assert report["accepted"] == 32
    assert report["rejected"] == BAD
    assert report["records"] == 32
    assert len(state["index"]["records"]) == 32


def test_summary_columns():
    lines = make_lines(SEED + 25, 64)
    state = pipeline.open_batch(lines)
    report = pipeline.summary(state)
    assert set(report) == EXPECTED_FIELDS
    assert report["version"] == "1"
    assert report["accepted"] == 64
    assert isinstance(report["busiest_processes"], list)
    assert len(report["busiest_processes"]) <= 3
    assert json.loads(pipeline.text(state)) == report
