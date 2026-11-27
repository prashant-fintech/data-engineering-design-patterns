"""Shared pieces for part 4: the source events, the daily runs, the two ways
to pick one event per transaction from a batch, and the recorder that
compares the target with the latest version of every transaction after
every step."""
import csv
import os
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

OUT_DIR = Path("out")
PG_DSN = os.environ.get("PG_DSN", "postgresql://dedp:dedp@localhost:5432/dedp")

ONE_DAY = timedelta(days=1)


def day(month: int, day_of_month: int) -> datetime:
    return datetime(2026, month, day_of_month, tzinfo=timezone.utc)


def at(month: int, day_of_month: int, hh_mm: str) -> datetime:
    hour, minute = (int(part) for part in hh_mm.split(":"))
    return datetime(2026, month, day_of_month, hour, minute, tzinfo=timezone.utc)


# --- the timeline ------------------------------------------------------------

# Five scheduled daily runs, 1 to 5 October
SERIES_START = day(10, 1)
SERIES_END = day(10, 6)
# The day that gets rerun after all five have loaded once
RERUN_DAY = day(10, 1)
# The day whose run is interrupted in the two-commit scenarios
CRASH_DAY = day(10, 4)


@dataclass(frozen=True)
class Run:
    """One daily run of the pipeline and the day it is handed."""

    interval_start: datetime
    interval_end: datetime

    @property
    def label(self) -> str:
        return f"{self.interval_start:%d %b}"


def daily_run(start: datetime) -> Run:
    return Run(start, start + ONE_DAY)


def daily_runs(start: datetime, end: datetime) -> list[Run]:
    """One daily run for every day in [start, end)."""
    runs = []
    cursor = start
    while cursor < end:
        runs.append(daily_run(cursor))
        cursor += ONE_DAY
    return runs


# --- the source events -------------------------------------------------------

# The source keeps every version of a card transaction as a new row: an
# authorisation, sometimes an incremental authorisation, then a settlement,
# whose amount can differ (a tip, a currency conversion, a minibar bill).
# event_seq is the order the source committed them in. Each event is a full
# copy of the transaction as it stood, not a change to apply.
EVENT_COLUMNS = ["event_seq", "txn_id", "account_id", "status", "amount", "event_at"]
TARGET_COLUMNS = ["txn_id", "account_id", "status", "amount", "event_at", "event_seq", "loaded_at"]
# loaded_at is wall-clock time, so it is left out when two tables are compared
REPRODUCIBLE_COLUMNS = ["txn_id", "account_id", "status", "amount", "event_at", "event_seq"]

SOURCE_EVENTS = [
    # event_seq, txn_id, account_id, status, amount, event_at
    (1, "T-01", "A-001", "AUTHORISED", "120.00", at(10, 1, "09:15")),
    (2, "T-02", "A-002", "AUTHORISED", "45.00", at(10, 1, "10:30")),
    (3, "T-03", "A-003", "AUTHORISED", "80.00", at(10, 1, "12:00")),
    # T-03 settles the same day, so the 1 October batch has it twice
    (4, "T-03", "A-003", "SETTLED", "80.00", at(10, 1, "18:00")),
    (5, "T-04", "A-001", "AUTHORISED", "60.00", at(10, 1, "20:10")),
    # T-01 settles with a tip, a day after it was first loaded
    (6, "T-01", "A-001", "SETTLED", "126.00", at(10, 2, "08:00")),
    (7, "T-05", "A-002", "AUTHORISED", "200.00", at(10, 2, "11:20")),
    (8, "T-02", "A-002", "SETTLED", "45.00", at(10, 2, "15:00")),
    # T-04 settles after a currency conversion
    (9, "T-04", "A-001", "SETTLED", "62.40", at(10, 3, "07:30")),
    # T-05 is a hotel: an incremental authorisation, then the bill. Both
    # arrive on 3 October for a transaction the target already holds.
    (10, "T-05", "A-002", "AUTHORISED", "230.00", at(10, 3, "09:00")),
    (11, "T-06", "A-003", "AUTHORISED", "35.00", at(10, 3, "13:10")),
    (12, "T-05", "A-002", "SETTLED", "236.50", at(10, 3, "16:45")),
    (13, "T-06", "A-003", "SETTLED", "35.00", at(10, 4, "10:00")),
    # T-07 is authorised and captured in the same second
    (14, "T-07", "A-002", "AUTHORISED", "15.00", at(10, 4, "12:30")),
    (15, "T-07", "A-002", "SETTLED", "15.00", at(10, 4, "12:30")),
    (16, "T-08", "A-001", "AUTHORISED", "90.00", at(10, 4, "19:00")),
    (17, "T-08", "A-001", "SETTLED", "90.00", at(10, 5, "09:40")),
    (18, "T-09", "A-003", "AUTHORISED", "55.00", at(10, 5, "14:00")),
]


def source_event(event_seq: int, txn_id: str, account_id: str, status: str, amount: str, event_at: datetime) -> dict:
    return {
        "event_seq": event_seq,
        "txn_id": txn_id,
        "account_id": account_id,
        "status": status,
        "amount": Decimal(amount),
        "event_at": event_at,
    }


SOURCE_ROWS = [source_event(*event) for event in SOURCE_EVENTS]


# --- the Postgres source, shared by both engines ----------------------------

CREATE_SOURCE = """
create table src_transaction_events (
    event_seq  bigint         primary key,
    txn_id     text           not null,
    account_id text           not null,
    status     text           not null,
    amount     numeric(12, 2) not null,
    event_at   timestamptz    not null
)
"""

INSERT_SOURCE_ROW = """
insert into src_transaction_events (event_seq, txn_id, account_id, status, amount, event_at)
values (%(event_seq)s, %(txn_id)s, %(account_id)s, %(status)s, %(amount)s, %(event_at)s)
"""


def connect() -> psycopg.Connection:
    # autocommit, so each `with conn.transaction()` is a real BEGIN ... COMMIT
    return psycopg.connect(PG_DSN, autocommit=True, row_factory=dict_row)


def reset_source(conn: psycopg.Connection) -> None:
    with conn.transaction():
        conn.execute("drop table if exists src_transaction_events")
        conn.execute(CREATE_SOURCE)


def commit_source(conn: psycopg.Connection, run: Run) -> None:
    """Commit the events of the run's day: what the application wrote that day."""
    arrived = [row for row in SOURCE_ROWS if run.interval_start <= row["event_at"] < run.interval_end]
    with conn.transaction():
        with conn.cursor() as cur:
            cur.executemany(INSERT_SOURCE_ROW, arrived)


def read_source(conn: psycopg.Connection) -> list[dict]:
    return conn.execute("select * from src_transaction_events order by event_seq").fetchall()


def extract_interval(conn: psycopg.Connection, run: Run) -> list[dict]:
    """Part 2's half-open interval read, in the order the source committed
    the events."""
    return conn.execute(
        "select * from src_transaction_events where event_at >= %s and event_at < %s order by event_seq",
        (run.interval_start, run.interval_end),
    ).fetchall()


# --- one event per transaction ----------------------------------------------


def latest_per_key_by_seq(rows: list[dict]) -> list[dict]:
    """Keep each transaction's event with the highest event_seq. Two events
    never share an event_seq, so the choice never depends on row order."""
    latest: dict[str, dict] = {}
    for row in rows:
        kept = latest.get(row["txn_id"])
        if kept is None or row["event_seq"] > kept["event_seq"]:
            latest[row["txn_id"]] = row
    return sorted(latest.values(), key=lambda r: r["event_seq"])


def latest_per_key_by_event_at(rows: list[dict]) -> list[dict]:
    """Keep each transaction's event with the latest event_at. Only a later
    event_at replaces the kept row, so of two events in the same second the
    one that came first in the batch is kept."""
    latest: dict[str, dict] = {}
    for row in rows:
        kept = latest.get(row["txn_id"])
        if kept is None or row["event_at"] > kept["event_at"]:
            latest[row["txn_id"]] = row
    return sorted(latest.values(), key=lambda r: r["event_seq"])


# --- the recorder ------------------------------------------------------------


def expected_table(source: list[dict]) -> list[dict]:
    """What the target should hold: one row per transaction, its latest event."""
    return latest_per_key_by_seq(source)


def reproducible(rows: list[dict]) -> list[tuple]:
    return sorted(tuple(str(row[c]) for c in REPRODUCIBLE_COLUMNS) for row in rows)


def compare_with_expected(expected: list[dict], target: list[dict]) -> dict:
    """What a reader of the target would find wrong, by txn_id. A transaction
    with more than one row is reported as duplicated only; one with a single
    row that is not its latest event is reported as not the latest."""
    expected_seq = {row["txn_id"]: row["event_seq"] for row in expected}
    target_count = Counter(row["txn_id"] for row in target)
    not_latest = {
        row["txn_id"]
        for row in target
        if target_count[row["txn_id"]] == 1
        and row["txn_id"] in expected_seq
        and row["event_seq"] != expected_seq[row["txn_id"]]
    }
    return {
        "missing_txn_ids": sorted(set(expected_seq) - set(target_count)),
        "duplicated_txn_ids": sorted(txn_id for txn_id, n in target_count.items() if n > 1),
        "unexpected_txn_ids": sorted(set(target_count) - set(expected_seq)),
        "not_latest_txn_ids": sorted(not_latest),
    }


class Recorder:
    """Writes the target table after each step to out/<engine>/<scenario>/
    and keeps a one-line comparison of it with the expected table: the latest
    event of every transaction the source has committed so far."""

    def __init__(self, engine: str, scenario: str, description: str):
        self.engine = engine
        self.scenario = scenario
        self.description = description
        self.folder = OUT_DIR / engine / scenario
        self.folder.mkdir(parents=True, exist_ok=True)
        for old in self.folder.glob("*.csv"):
            old.unlink()
        self.steps: list[dict] = []
        self.pipeline_runs = 0
        self.last_outcome = "ok"
        self.final_rows: list[tuple] = []

    def step(self, label: str, source: list[dict], target: list[dict], costs: dict) -> dict:
        index = len(self.steps) + 1
        self.write_rows(f"{index:02d}-{slug(label)}.csv", target)
        expected = expected_table(source)
        differences = compare_with_expected(expected, target)
        summary = {
            "step": label,
            "outcome": self.last_outcome,
            "pipeline_runs": self.pipeline_runs,
            "source_events": len(source),
            "expected_rows": len(expected),
            "target_rows": len(target),
            **differences,
            "target_total": sum((row["amount"] for row in target), Decimal("0.00")),
            "expected_total": sum((row["amount"] for row in expected), Decimal("0.00")),
            "matches_expected": not any(differences.values()),
            "costs": costs,
        }
        self.steps.append(summary)
        self.last_outcome = "ok"
        self.final_rows = reproducible(target)
        return summary

    def write_rows(self, name: str, rows: list[dict]) -> None:
        ordered = sorted(rows, key=lambda r: (str(r["txn_id"]), r["event_seq"]))
        with (self.folder / name).open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=TARGET_COLUMNS)
            writer.writeheader()
            for row in ordered:
                writer.writerow({c: row[c] for c in TARGET_COLUMNS})

    def result(self) -> dict:
        return {
            "scenario": self.scenario,
            "description": self.description,
            "steps": self.steps,
            "final_rows": self.final_rows,
        }


def slug(text: str) -> str:
    kept = "".join(ch if ch.isalnum() else "-" for ch in text.lower())
    return "-".join(part for part in kept.split("-") if part)


def ids_text(txn_ids: list[str]) -> str:
    if not txn_ids:
        return "none"
    return ", ".join(txn_ids)


def write_report(engine: str, results: list[dict]) -> Path:
    lines = [f"# Part 4 results: {engine}", ""]
    for result in results:
        cost_columns = list(result["steps"][0]["costs"])
        lines += [f"## {result['scenario']}", "", result["description"], ""]
        header = [
            "Step",
            "Run outcome",
            "Pipeline runs so far",
            *cost_columns,
            "Source events",
            "Expected rows",
            "Target rows",
            "Missing from target",
            "Duplicated txn_id",
            "Not the latest event",
            "Should not be there",
            "Target total",
            "Expected total",
            "Matches expected",
        ]
        lines += ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
        for s in result["steps"]:
            cells = [
                s["step"],
                s["outcome"],
                str(s["pipeline_runs"]),
                *[str(s["costs"][c]) for c in cost_columns],
                str(s["source_events"]),
                str(s["expected_rows"]),
                str(s["target_rows"]),
                ids_text(s["missing_txn_ids"]),
                ids_text(s["duplicated_txn_ids"]),
                ids_text(s["not_latest_txn_ids"]),
                ids_text(s["unexpected_txn_ids"]),
                f"{s['target_total']:.2f}",
                f"{s['expected_total']:.2f}",
                "yes" if s["matches_expected"] else "**no**",
            ]
            lines.append("| " + " | ".join(cells) + " |")
        lines.append("")
    path = OUT_DIR / engine / "report.md"
    path.write_text("\n".join(lines))
    return path
