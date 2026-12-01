"""Shared pieces for part 5: the source trades, the daily runs, the steps
that decide which partitions a run touches and what goes in them, and the
recorder that compares the target with every trade booked so far after
every step."""
import csv
import os
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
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

# Five scheduled daily runs, Monday 5 to Friday 9 October
SERIES_START = day(10, 5)
SERIES_END = day(10, 10)
# The day that gets rerun after all five have loaded once. Its batch holds a
# trade for the day before, and its own partition later gets a late trade.
RERUN_DAY = day(10, 6)
# The day the Delta job moves to a session without the dynamic setting
SESSION_CHANGE_DAY = day(10, 9)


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


# --- the source trades -------------------------------------------------------

# Each trade is written once and never changes. trade_date is the business
# day it belongs to, and the target is partitioned by it. booked_at is when
# the source committed the row, and the daily read is on booked_at, so a
# trade booked late arrives in a later day's batch than its trade_date.
TARGET_COLUMNS = ["trade_date", "trade_id", "desk", "notional", "booked_at", "loaded_at"]
# loaded_at is wall-clock time, so it is left out when two tables are compared
REPRODUCIBLE_COLUMNS = ["trade_date", "trade_id", "desk", "notional", "booked_at"]

SOURCE_TRADES = [
    # trade_id, desk, trade_date, notional, booked_at
    ("TR-01", "RATES", date(2026, 10, 5), "1000000.00", at(10, 5, "09:05")),
    ("TR-02", "FX", date(2026, 10, 5), "250000.00", at(10, 5, "11:40")),
    ("TR-03", "CREDIT", date(2026, 10, 5), "500000.00", at(10, 5, "16:20")),
    ("TR-04", "RATES", date(2026, 10, 6), "750000.00", at(10, 6, "10:15")),
    ("TR-05", "FX", date(2026, 10, 6), "300000.00", at(10, 6, "14:30")),
    # Traded on Monday, booked on Tuesday morning: Tuesday's batch holds a
    # row for Monday's partition
    ("TR-06", "CREDIT", date(2026, 10, 5), "400000.00", at(10, 6, "08:10")),
    ("TR-07", "RATES", date(2026, 10, 7), "2000000.00", at(10, 7, "09:30")),
    ("TR-08", "FX", date(2026, 10, 7), "150000.00", at(10, 7, "12:00")),
    ("TR-09", "CREDIT", date(2026, 10, 7), "600000.00", at(10, 7, "15:45")),
    ("TR-10", "RATES", date(2026, 10, 8), "900000.00", at(10, 8, "10:00")),
    ("TR-11", "FX", date(2026, 10, 8), "200000.00", at(10, 8, "13:20")),
    # Traded on Tuesday, found in a break report and booked on Thursday
    ("TR-12", "RATES", date(2026, 10, 6), "350000.00", at(10, 8, "17:05")),
    ("TR-13", "CREDIT", date(2026, 10, 9), "800000.00", at(10, 9, "09:50")),
    ("TR-14", "FX", date(2026, 10, 9), "450000.00", at(10, 9, "11:15")),
    # Traded on Thursday evening, booked on Friday morning
    ("TR-15", "CREDIT", date(2026, 10, 8), "550000.00", at(10, 9, "07:45")),
]


def source_trade(trade_id: str, desk: str, trade_date: date, notional: str, booked_at: datetime) -> dict:
    return {
        "trade_id": trade_id,
        "desk": desk,
        "trade_date": trade_date,
        "notional": Decimal(notional),
        "booked_at": booked_at,
    }


SOURCE_ROWS = [source_trade(*trade) for trade in SOURCE_TRADES]


# --- the Postgres source, shared by both engines ----------------------------

CREATE_SOURCE = """
create table src_trades (
    trade_id   text           primary key,
    desk       text           not null,
    trade_date date           not null,
    notional   numeric(14, 2) not null,
    booked_at  timestamptz    not null
)
"""

INSERT_SOURCE_ROW = """
insert into src_trades (trade_id, desk, trade_date, notional, booked_at)
values (%(trade_id)s, %(desk)s, %(trade_date)s, %(notional)s, %(booked_at)s)
"""


def connect() -> psycopg.Connection:
    # autocommit, so each `with conn.transaction()` is a real BEGIN ... COMMIT
    return psycopg.connect(PG_DSN, autocommit=True, row_factory=dict_row)


def reset_source(conn: psycopg.Connection) -> None:
    with conn.transaction():
        conn.execute("drop table if exists src_trades")
        conn.execute(CREATE_SOURCE)


def commit_source(conn: psycopg.Connection, run: Run) -> None:
    """Commit the trades booked on the run's day: what the booking system
    wrote that day."""
    booked = [row for row in SOURCE_ROWS if run.interval_start <= row["booked_at"] < run.interval_end]
    with conn.transaction():
        with conn.cursor() as cur:
            cur.executemany(INSERT_SOURCE_ROW, booked)


def read_source(conn: psycopg.Connection) -> list[dict]:
    return conn.execute("select * from src_trades order by booked_at").fetchall()


def extract_interval(conn: psycopg.Connection, run: Run) -> list[dict]:
    """Part 2's half-open interval read on booked_at: the run's batch."""
    return conn.execute(
        "select * from src_trades where booked_at >= %s and booked_at < %s order by booked_at",
        (run.interval_start, run.interval_end),
    ).fetchall()


# --- which partitions, and what goes in them --------------------------------


def partitions_in_batch(batch: list[dict]) -> list[date]:
    """The partitions the run touches: every trade_date its batch holds."""
    return sorted({row["trade_date"] for row in batch})


def extract_partitions(conn: psycopg.Connection, trade_dates: list[date]) -> list[dict]:
    """Every trade the source holds for the given partitions, whenever it
    was booked. This is the full content of each partition."""
    return conn.execute(
        "select * from src_trades where trade_date = any(%s) order by booked_at",
        (trade_dates,),
    ).fetchall()


def extract_partitions_as_of(conn: psycopg.Connection, trade_dates: list[date], booked_before: datetime) -> list[dict]:
    """The same partitions, but only the trades booked before the run's
    interval ended: the partition as it stood when the run first ran."""
    return conn.execute(
        "select * from src_trades where trade_date = any(%s) and booked_at < %s order by booked_at",
        (trade_dates, booked_before),
    ).fetchall()


class RebuildCheckFailed(Exception):
    """The rows about to replace the partitions do not fit them."""


def check_rebuild(batch: list[dict], partitions: list[date], rebuild: list[dict]) -> None:
    """Before anything is replaced: every row of the rebuild belongs to one
    of the named partitions, every named partition has rows, and every
    trade in the batch is in the rebuild."""
    outside = sorted({str(row["trade_date"]) for row in rebuild} - {str(d) for d in partitions})
    if outside:
        raise RebuildCheckFailed(f"rows for partitions not named: {', '.join(outside)}")
    empty = sorted({str(d) for d in partitions} - {str(row["trade_date"]) for row in rebuild})
    if empty:
        raise RebuildCheckFailed(f"named partitions with no rows: {', '.join(empty)}")
    lost = sorted({row["trade_id"] for row in batch} - {row["trade_id"] for row in rebuild})
    if lost:
        raise RebuildCheckFailed(f"batch trades missing from the rebuild: {', '.join(lost)}")


# --- the recorder ------------------------------------------------------------


def reproducible(rows: list[dict]) -> list[tuple]:
    return sorted(tuple(str(row[c]) for c in REPRODUCIBLE_COLUMNS) for row in rows)


def partition_text(trade_date) -> str:
    return f"{trade_date:%d %b}"


def compare_with_expected(expected: list[dict], target: list[dict]) -> dict:
    """What a reader of the target would find wrong, by trade_id and by
    partition. A partition differs if its set of rows is not the expected one."""
    expected_ids = {row["trade_id"] for row in expected}
    target_count = Counter(row["trade_id"] for row in target)
    expected_by_partition: dict[str, list] = {}
    target_by_partition: dict[str, list] = {}
    for row in expected:
        expected_by_partition.setdefault(str(row["trade_date"]), []).append(row)
    for row in target:
        target_by_partition.setdefault(str(row["trade_date"]), []).append(row)
    differing = sorted(
        partition
        for partition in set(expected_by_partition) | set(target_by_partition)
        if reproducible(expected_by_partition.get(partition, [])) != reproducible(target_by_partition.get(partition, []))
    )
    return {
        "missing_trade_ids": sorted(expected_ids - set(target_count)),
        "duplicated_trade_ids": sorted(trade_id for trade_id, n in target_count.items() if n > 1),
        "unexpected_trade_ids": sorted(set(target_count) - expected_ids),
        "partitions_that_differ": [partition_text(date.fromisoformat(p)) for p in differing],
    }


class Recorder:
    """Writes the target table after each step to out/<engine>/<scenario>/
    and keeps a one-line comparison of it with the expected table: every
    trade the source has booked so far, once."""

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
        differences = compare_with_expected(source, target)
        summary = {
            "step": label,
            "outcome": self.last_outcome,
            "pipeline_runs": self.pipeline_runs,
            "expected_rows": len(source),
            "target_rows": len(target),
            "expected_partitions": len({row["trade_date"] for row in source}),
            "target_partitions": len({row["trade_date"] for row in target}),
            **differences,
            "target_total": sum((row["notional"] for row in target), Decimal("0.00")),
            "expected_total": sum((row["notional"] for row in source), Decimal("0.00")),
            "matches_expected": not any(differences.values()),
            "costs": costs,
        }
        self.steps.append(summary)
        self.last_outcome = "ok"
        self.final_rows = reproducible(target)
        return summary

    def write_rows(self, name: str, rows: list[dict]) -> None:
        ordered = sorted(rows, key=lambda r: (str(r["trade_date"]), r["trade_id"]))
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


def list_text(items: list[str]) -> str:
    if not items:
        return "none"
    return ", ".join(items)


def write_report(engine: str, results: list[dict]) -> Path:
    lines = [f"# Part 5 results: {engine}", ""]
    for result in results:
        cost_columns = list(result["steps"][0]["costs"])
        lines += [f"## {result['scenario']}", "", result["description"], ""]
        header = [
            "Step",
            "Run outcome",
            "Pipeline runs so far",
            *cost_columns,
            "Expected rows",
            "Target rows",
            "Expected partitions",
            "Target partitions",
            "Partitions that differ",
            "Missing from target",
            "Duplicated trade_id",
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
                str(s["expected_rows"]),
                str(s["target_rows"]),
                str(s["expected_partitions"]),
                str(s["target_partitions"]),
                list_text(s["partitions_that_differ"]),
                list_text(s["missing_trade_ids"]),
                list_text(s["duplicated_trade_ids"]),
                list_text(s["unexpected_trade_ids"]),
                f"{s['target_total']:.2f}",
                f"{s['expected_total']:.2f}",
                "yes" if s["matches_expected"] else "**no**",
            ]
            lines.append("| " + " | ".join(cells) + " |")
        lines.append("")
    path = OUT_DIR / engine / "report.md"
    path.write_text("\n".join(lines))
    return path
