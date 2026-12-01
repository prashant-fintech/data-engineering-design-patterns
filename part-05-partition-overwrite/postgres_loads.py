"""Part 5 on Postgres: a target partitioned by trade_date, loaded by daily
runs whose batches can hold trades for earlier days.

Scenario 01 empties the whole table and writes the batch. Scenario 02
empties the partitions the batch has rows for. Scenario 03 empties only the
run's own day. Scenario 04 is the pattern: name the partitions the batch
touches, rebuild each one from everything the source holds for it, check
the rebuild, then replace exactly those partitions in one transaction.
Scenario 05 rebuilds them only from what was booked before the run's
interval ended. The target is written to out/postgres/ after each step,
next to a comparison with every trade booked so far.
"""
from datetime import date

import psycopg

from common import (
    RERUN_DAY,
    SERIES_END,
    SERIES_START,
    RebuildCheckFailed,
    Recorder,
    Run,
    check_rebuild,
    commit_source,
    connect,
    daily_run,
    daily_runs,
    extract_interval,
    extract_partitions,
    extract_partitions_as_of,
    partitions_in_batch,
    read_source,
    reset_source,
    write_report,
)

ENGINE = "postgres"

CREATE_TARGET = """
create table fact_trades (
    trade_date date           not null,
    trade_id   text           not null,
    desk       text           not null,
    notional   numeric(14, 2) not null,
    booked_at  timestamptz    not null,
    loaded_at  timestamptz    not null
) partition by list (trade_date)
"""

INSERT_ROW = """
insert into fact_trades (trade_date, trade_id, desk, notional, booked_at, loaded_at)
values (%(trade_date)s, %(trade_id)s, %(desk)s, %(notional)s, %(booked_at)s, now())
"""


def partition_name(trade_date: date) -> str:
    return f"fact_trades_p{trade_date:%Y%m%d}"


def reset_all(conn: psycopg.Connection) -> None:
    reset_source(conn)
    with conn.transaction():
        conn.execute("drop table if exists fact_trades")
        conn.execute(CREATE_TARGET)


def read_target(conn: psycopg.Connection) -> list[dict]:
    return conn.execute("select * from fact_trades").fetchall()


def existing_partitions(conn: psycopg.Connection) -> list[str]:
    rows = conn.execute(
        "select c.relname from pg_inherits i join pg_class c on c.oid = i.inhrelid "
        "where i.inhparent = 'fact_trades'::regclass order by c.relname"
    ).fetchall()
    return [row["relname"] for row in rows]


def create_partitions(conn: psycopg.Connection, trade_dates: list[date]) -> None:
    """A list partition per trade_date, created the first time a row needs it."""
    for trade_date in trade_dates:
        conn.execute(
            f"create table if not exists {partition_name(trade_date)} "
            f"partition of fact_trades for values in ('{trade_date:%Y-%m-%d}')"
        )


def empty_partitions(conn: psycopg.Connection, trade_dates: list[date]) -> int:
    for trade_date in trade_dates:
        conn.execute(f"truncate {partition_name(trade_date)}")
    return len(trade_dates)


def insert_rows(conn: psycopg.Connection, rows: list[dict]) -> int:
    """Insert through the parent, so every row is routed to its own
    trade_date's partition, whichever partitions were emptied."""
    with conn.cursor() as cur:
        cur.executemany(INSERT_ROW, rows)
    return len(rows)


# --- the loads ---------------------------------------------------------------
# Each returns how many partitions it emptied and how many rows it wrote.


def load_overwrite_table(conn: psycopg.Connection, run: Run) -> dict:
    """Empty the whole table, then write the batch, in one transaction."""
    batch = extract_interval(conn, run)
    with conn.transaction():
        create_partitions(conn, partitions_in_batch(batch))
        emptied = len(existing_partitions(conn))
        conn.execute("truncate fact_trades")
        written = insert_rows(conn, batch)
    return {"Partitions emptied": emptied, "Rows written": written}


def load_overwrite_batch_partitions(conn: psycopg.Connection, run: Run) -> dict:
    """Empty every partition the batch has rows for, then write the batch."""
    batch = extract_interval(conn, run)
    partitions = partitions_in_batch(batch)
    with conn.transaction():
        create_partitions(conn, partitions)
        emptied = empty_partitions(conn, partitions)
        written = insert_rows(conn, batch)
    return {"Partitions emptied": emptied, "Rows written": written}


def load_replace_run_day_partition(conn: psycopg.Connection, run: Run) -> dict:
    """Empty the partition for the run's own day, then write the batch. A
    batch row for another day lands in that day's partition, which was not
    emptied."""
    batch = extract_interval(conn, run)
    run_day = run.interval_start.date()
    with conn.transaction():
        create_partitions(conn, partitions_in_batch(batch) + [run_day])
        emptied = empty_partitions(conn, [run_day])
        written = insert_rows(conn, batch)
    return {"Partitions emptied": emptied, "Rows written": written}


def load_rebuild_named_partitions(conn: psycopg.Connection, run: Run) -> dict:
    """The pattern, one step at a time: read the batch, name the partitions
    it touches, rebuild each from everything the source holds for it, check
    the rebuild, then replace exactly those partitions in one transaction."""
    batch = extract_interval(conn, run)
    partitions = partitions_in_batch(batch)
    rebuild = extract_partitions(conn, partitions)
    check_rebuild(batch, partitions, rebuild)
    with conn.transaction():
        create_partitions(conn, partitions)
        emptied = empty_partitions(conn, partitions)
        written = insert_rows(conn, rebuild)
    return {"Partitions emptied": emptied, "Rows written": written}


def load_rebuild_as_of_run_end(conn: psycopg.Connection, run: Run) -> dict:
    """As the pattern, but each partition is rebuilt only from the trades
    booked before the run's interval ended."""
    batch = extract_interval(conn, run)
    partitions = partitions_in_batch(batch)
    rebuild = extract_partitions_as_of(conn, partitions, run.interval_end)
    check_rebuild(batch, partitions, rebuild)
    with conn.transaction():
        create_partitions(conn, partitions)
        emptied = empty_partitions(conn, partitions)
        written = insert_rows(conn, rebuild)
    return {"Partitions emptied": emptied, "Rows written": written}


# --- helpers for the scenarios ----------------------------------------------

NOTHING_WRITTEN = {"Partitions emptied": 0, "Rows written": 0}


def record(rec: Recorder, conn: psycopg.Connection, label: str, costs: dict) -> None:
    rec.step(label, read_source(conn), read_target(conn), costs)


def add_costs(total: dict, more: dict) -> dict:
    return {name: total[name] + more[name] for name in total}


def run_pipeline(rec: Recorder, conn: psycopg.Connection, load, run: Run) -> dict:
    """Run one load. A failed run is recorded as its error class."""
    rec.pipeline_runs += 1
    try:
        return load(conn, run)
    except RebuildCheckFailed as failed:
        rec.last_outcome = f"check failed: {failed}"
    except psycopg.Error as error:
        rec.last_outcome = f"failed: {type(error).__name__}"
    return NOTHING_WRITTEN


def run_day(rec: Recorder, conn: psycopg.Connection, load, run: Run) -> None:
    """Commit the day's source trades, run the pipeline for the day, record."""
    commit_source(conn, run)
    costs = run_pipeline(rec, conn, load, run)
    record(rec, conn, run.label, costs)


def run_all_days(rec: Recorder, conn: psycopg.Connection, load) -> None:
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, conn, load, run)


def rerun(rec: Recorder, conn: psycopg.Connection, load, runs: list[Run], label: str) -> None:
    """Run past days again; their source trades are already committed."""
    costs = NOTHING_WRITTEN
    for run in runs:
        costs = add_costs(costs, run_pipeline(rec, conn, load, run))
    record(rec, conn, label, costs)


RERUN_LABEL = f"rerun {daily_run(RERUN_DAY).label}"


# --- the scenarios -----------------------------------------------------------


def scenario_overwrite_table(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "01-overwrite-table",
        "Each run empties the whole table and writes its batch, in one transaction.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_overwrite_table)
    return rec.result()


def scenario_overwrite_batch_partitions(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "02-overwrite-batch-partitions",
        "Each run empties every partition its batch has rows for and writes the batch, in one "
        "transaction.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_overwrite_batch_partitions)
    return rec.result()


def scenario_replace_run_day_partition(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "03-replace-run-day-partition",
        "Each run empties the partition for its own day and writes the batch, in one "
        "transaction. Then 06 Oct is rerun.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_replace_run_day_partition)
    rerun(rec, conn, load_replace_run_day_partition, [daily_run(RERUN_DAY)], RERUN_LABEL)
    return rec.result()


def scenario_rebuild_named_partitions(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "04-rebuild-named-partitions",
        "The pattern: each run names the partitions its batch touches, rebuilds each from every "
        "trade the source holds for it, checks the rebuild, and replaces exactly those "
        "partitions in one transaction. Then 06 Oct is rerun, and then all five days.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_rebuild_named_partitions)
    rerun(rec, conn, load_rebuild_named_partitions, [daily_run(RERUN_DAY)], RERUN_LABEL)
    rerun(rec, conn, load_rebuild_named_partitions, daily_runs(SERIES_START, SERIES_END), "rerun 05 Oct to 09 Oct")
    return rec.result()


def scenario_rebuild_as_of_run_end(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "05-rebuild-as-of-run-end",
        "As 04, but each partition is rebuilt only from the trades booked before the run's "
        "interval ended. Then 06 Oct is rerun.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_rebuild_as_of_run_end)
    rerun(rec, conn, load_rebuild_as_of_run_end, [daily_run(RERUN_DAY)], RERUN_LABEL)
    return rec.result()


SCENARIOS = [
    scenario_overwrite_table,
    scenario_overwrite_batch_partitions,
    scenario_replace_run_day_partition,
    scenario_rebuild_named_partitions,
    scenario_rebuild_as_of_run_end,
]


def main() -> None:
    with connect() as conn:
        results = [scenario(conn) for scenario in SCENARIOS]
    print(f"wrote {write_report(ENGINE, results)}")


if __name__ == "__main__":
    main()
