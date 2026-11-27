"""Part 4 on Postgres: loading transactions whose later versions arrive on
later days, so the target has to replace a row by its key wherever it was
first loaded.

Scenario 01 is part 3's load, which replaces a day by its rows' own day.
Scenarios 02 and 03 apply the batch as a separate UPDATE and INSERT.
Scenario 04 is the pattern: one event per key, then one guarded MERGE.
Scenarios 05 to 08 drop one piece of the pattern each. The target is
written to out/postgres/ after each step, next to a comparison with the
latest event of every transaction committed so far.
"""
import psycopg

from common import (
    CRASH_DAY,
    RERUN_DAY,
    SERIES_END,
    SERIES_START,
    Recorder,
    Run,
    commit_source,
    connect,
    daily_run,
    daily_runs,
    extract_interval,
    latest_per_key_by_event_at,
    latest_per_key_by_seq,
    read_source,
    reset_source,
    write_report,
)

ENGINE = "postgres"


class SimulatedCrash(Exception):
    """The process dies between two commits of one run."""


CREATE_TARGET = """
create table fact_transactions (
    txn_id     text           not null,
    account_id text           not null,
    status     text           not null,
    amount     numeric(12, 2) not null,
    event_at   timestamptz    not null,
    event_seq  bigint         not null,
    loaded_at  timestamptz    not null
)
"""

CREATE_TARGET_WITH_PRIMARY_KEY = CREATE_TARGET.replace(
    "txn_id     text           not null,", "txn_id     text           primary key,"
)

# The batch is staged in a temporary table so that the writes below are
# plain SQL joins against it.
CREATE_BATCH = """
create temporary table batch (
    event_seq  bigint,
    txn_id     text,
    account_id text,
    status     text,
    amount     numeric(12, 2),
    event_at   timestamptz
)
"""

INSERT_BATCH_ROW = """
insert into batch (event_seq, txn_id, account_id, status, amount, event_at)
values (%(event_seq)s, %(txn_id)s, %(account_id)s, %(status)s, %(amount)s, %(event_at)s)
"""

# --- the writes --------------------------------------------------------------

# Part 3's load: replace the run's day, matched on each row's own day
DELETE_DAY = "delete from fact_transactions where event_at >= %s and event_at < %s"

INSERT_ALL_FROM_BATCH = """
insert into fact_transactions (txn_id, account_id, status, amount, event_at, event_seq, loaded_at)
select txn_id, account_id, status, amount, event_at, event_seq, now()
from batch
"""

# Separate steps: update the keys the target has, then insert the rest
UPDATE_FROM_BATCH = """
update fact_transactions t
set account_id = b.account_id,
    status     = b.status,
    amount     = b.amount,
    event_at   = b.event_at,
    event_seq  = b.event_seq,
    loaded_at  = now()
from batch b
where t.txn_id = b.txn_id
"""

INSERT_NEW_FROM_BATCH = """
insert into fact_transactions (txn_id, account_id, status, amount, event_at, event_seq, loaded_at)
select b.txn_id, b.account_id, b.status, b.amount, b.event_at, b.event_seq, now()
from batch b
where not exists (select 1 from fact_transactions t where t.txn_id = b.txn_id)
"""

# One statement. The guard on WHEN MATCHED lets a row be replaced only by a
# later event of the same transaction.
MERGE_GUARDED = """
merge into fact_transactions t
using batch b
on t.txn_id = b.txn_id
when matched and b.event_seq > t.event_seq then
    update set account_id = b.account_id,
               status     = b.status,
               amount     = b.amount,
               event_at   = b.event_at,
               event_seq  = b.event_seq,
               loaded_at  = now()
when not matched then
    insert (txn_id, account_id, status, amount, event_at, event_seq, loaded_at)
    values (b.txn_id, b.account_id, b.status, b.amount, b.event_at, b.event_seq, now())
"""

MERGE_UNGUARDED = MERGE_GUARDED.replace("when matched and b.event_seq > t.event_seq then", "when matched then")

# The same guard, written with the timestamp instead of the sequence
MERGE_GUARDED_BY_EVENT_AT = MERGE_GUARDED.replace(
    "when matched and b.event_seq > t.event_seq then", "when matched and b.event_at > t.event_at then"
)


def reset_all(conn: psycopg.Connection, create_target: str = CREATE_TARGET) -> None:
    reset_source(conn)
    with conn.transaction():
        conn.execute("drop table if exists fact_transactions")
        conn.execute(create_target)


def read_target(conn: psycopg.Connection) -> list[dict]:
    return conn.execute("select * from fact_transactions").fetchall()


def stage_batch(conn: psycopg.Connection, rows: list[dict]) -> None:
    """Replace the temporary batch table with `rows`, inserted in the order given."""
    with conn.transaction():
        conn.execute("drop table if exists batch")
        conn.execute(CREATE_BATCH)
        with conn.cursor() as cur:
            cur.executemany(INSERT_BATCH_ROW, rows)


# --- the loads ---------------------------------------------------------------
# Each returns the number of target rows it inserted or updated.


def load_replace_day(conn: psycopg.Connection, run: Run) -> int:
    """Part 3's load: delete the rows whose event_at falls in the run's day,
    insert every event of the day, in one transaction."""
    extracted = extract_interval(conn, run)
    stage_batch(conn, extracted)
    with conn.transaction():
        conn.execute(DELETE_DAY, (run.interval_start, run.interval_end))
        inserted = conn.execute(INSERT_ALL_FROM_BATCH).rowcount
    return inserted


def load_update_then_insert_two_commits(conn: psycopg.Connection, run: Run, crash_between: bool = False) -> int:
    """Keep each transaction's latest event, then UPDATE the keys the target
    has and INSERT the rest, each in its own transaction."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_seq(extracted)
    stage_batch(conn, latest)
    with conn.transaction():
        updated = conn.execute(UPDATE_FROM_BATCH).rowcount
    if crash_between:
        raise SimulatedCrash(f"after the UPDATE committed {updated} rows")
    with conn.transaction():
        inserted = conn.execute(INSERT_NEW_FROM_BATCH).rowcount
    return updated + inserted


def load_update_then_insert_raw_batch(conn: psycopg.Connection, run: Run, reverse_batch: bool) -> int:
    """UPDATE then INSERT in one transaction, with every event of the day in
    the batch. `reverse_batch` stages the same rows in the opposite order."""
    extracted = extract_interval(conn, run)
    batch = list(reversed(extracted)) if reverse_batch else extracted
    stage_batch(conn, batch)
    with conn.transaction():
        updated = conn.execute(UPDATE_FROM_BATCH).rowcount
        inserted = conn.execute(INSERT_NEW_FROM_BATCH).rowcount
    return updated + inserted


def load_merge_latest_guarded(conn: psycopg.Connection, run: Run) -> int:
    """The pattern: keep each transaction's latest event by event_seq, then
    one MERGE that replaces a row only with a later event."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_seq(extracted)
    stage_batch(conn, latest)
    with conn.transaction():
        written = conn.execute(MERGE_GUARDED).rowcount
    return written


def load_merge_raw_batch(conn: psycopg.Connection, run: Run) -> int:
    """The guarded MERGE with every event of the day in the batch."""
    extracted = extract_interval(conn, run)
    stage_batch(conn, extracted)
    with conn.transaction():
        written = conn.execute(MERGE_GUARDED).rowcount
    return written


def load_merge_latest_unguarded(conn: psycopg.Connection, run: Run) -> int:
    """One event per key by event_seq, then a MERGE that updates every match."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_seq(extracted)
    stage_batch(conn, latest)
    with conn.transaction():
        written = conn.execute(MERGE_UNGUARDED).rowcount
    return written


def load_merge_latest_by_event_at(conn: psycopg.Connection, run: Run) -> int:
    """The pattern with the timestamp in place of the sequence, both to pick
    one event per key and in the guard."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_event_at(extracted)
    stage_batch(conn, latest)
    with conn.transaction():
        written = conn.execute(MERGE_GUARDED_BY_EVENT_AT).rowcount
    return written


# --- helpers for the scenarios ----------------------------------------------


def record(rec: Recorder, conn: psycopg.Connection, label: str, rows_written: int) -> None:
    rec.step(label, read_source(conn), read_target(conn), {"Rows written": rows_written})


def run_pipeline(rec: Recorder, conn: psycopg.Connection, load, run: Run, **options) -> int:
    """Run one load. A failed run is recorded as its error class and writes
    what it committed before failing, which the target then shows."""
    rec.pipeline_runs += 1
    try:
        return load(conn, run, **options)
    except SimulatedCrash as crash:
        rec.last_outcome = f"crashed {crash}"
        return 0
    except psycopg.Error as error:
        rec.last_outcome = f"failed: {type(error).__name__}"
        return 0


def run_day(rec: Recorder, conn: psycopg.Connection, load, run: Run, label: str = "", **options) -> None:
    """Commit the day's source events, run the pipeline for the day, record."""
    commit_source(conn, run)
    written = run_pipeline(rec, conn, load, run, **options)
    record(rec, conn, label or run.label, written)


def run_all_days(rec: Recorder, conn: psycopg.Connection, load, **options) -> None:
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, conn, load, run, **options)


def rerun(rec: Recorder, conn: psycopg.Connection, load, runs: list[Run], label: str) -> None:
    """Run past days again; their source events are already committed."""
    written = 0
    for run in runs:
        written += run_pipeline(rec, conn, load, run)
    record(rec, conn, label, written)


# --- scenario 01: part 3's load ---------------------------------------------


def scenario_replace_day(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "01-replace-day",
        "Part 3's load: each run deletes the rows whose event_at falls in its day and inserts "
        "every event of the day.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_replace_day)
    return rec.result()


# --- scenarios 02 and 03: separate UPDATE and INSERT -------------------------


def scenario_update_then_insert_two_commits(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "02-update-then-insert-two-commits",
        "Each run keeps every transaction's latest event, updates the keys the target has and "
        "inserts the rest, as two commits. The 04 Oct run dies between them and is retried.",
    )
    reset_all(conn)
    for run in daily_runs(SERIES_START, SERIES_END):
        if run.interval_start == CRASH_DAY:
            run_day(rec, conn, load_update_then_insert_two_commits, run, f"{run.label}, crash between commits", crash_between=True)
            rerun(rec, conn, load_update_then_insert_two_commits, [run], f"retry {run.label}")
        else:
            run_day(rec, conn, load_update_then_insert_two_commits, run)
    return rec.result()


def scenario_update_then_insert_raw_batch(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "03-update-then-insert-raw-batch",
        "UPDATE then INSERT in one transaction, with every event of the day in the batch. The "
        "five days are loaded twice from empty: once with the batch staged in event_seq order, "
        "once with the same rows staged in reverse.",
    )
    for reverse_batch, order in [(False, "event_seq order"), (True, "reverse order")]:
        reset_all(conn)
        for run in daily_runs(SERIES_START, SERIES_END):
            run_day(rec, conn, load_update_then_insert_raw_batch, run, f"{run.label}, {order}", reverse_batch=reverse_batch)
    return rec.result()


# --- scenario 04: the pattern -------------------------------------------------


def scenario_merge_latest_guarded(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "04-merge-latest-guarded",
        "Each run keeps every transaction's latest event by event_seq and applies the batch "
        "with one MERGE whose update needs a higher event_seq. Then 01 Oct is rerun, and then "
        "all five days.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_merge_latest_guarded)
    rerun(rec, conn, load_merge_latest_guarded, [daily_run(RERUN_DAY)], f"rerun {daily_run(RERUN_DAY).label}")
    rerun(rec, conn, load_merge_latest_guarded, daily_runs(SERIES_START, SERIES_END), "rerun 01 Oct to 05 Oct")
    return rec.result()


# --- scenarios 05 to 08: the pattern missing one piece ------------------------


def scenario_merge_raw_batch(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "05-merge-raw-batch",
        "The guarded MERGE with every event of the day in the batch. The target has no "
        "primary key. A failed day is retried once.",
    )
    reset_all(conn)
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, conn, load_merge_raw_batch, run)
        if rec.steps[-1]["outcome"] != "ok":
            rerun(rec, conn, load_merge_raw_batch, [run], f"retry {run.label}")
            break
    return rec.result()


def scenario_merge_raw_batch_primary_key(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "06-merge-raw-batch-primary-key",
        "As 05, with a primary key on txn_id in the target.",
    )
    reset_all(conn, CREATE_TARGET_WITH_PRIMARY_KEY)
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, conn, load_merge_raw_batch, run)
        if rec.steps[-1]["outcome"] != "ok":
            break
    return rec.result()


def scenario_merge_latest_unguarded(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "07-merge-latest-unguarded",
        "One event per key by event_seq, then a MERGE that updates every matched row. Then "
        "01 Oct is rerun.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_merge_latest_unguarded)
    rerun(rec, conn, load_merge_latest_unguarded, [daily_run(RERUN_DAY)], f"rerun {daily_run(RERUN_DAY).label}")
    return rec.result()


def scenario_merge_latest_by_event_at(conn: psycopg.Connection) -> dict:
    rec = Recorder(
        ENGINE,
        "08-merge-latest-by-event-at",
        "As 04, with event_at in place of event_seq, to pick one event per key and in the "
        "guard. Then all five days are rerun.",
    )
    reset_all(conn)
    run_all_days(rec, conn, load_merge_latest_by_event_at)
    rerun(rec, conn, load_merge_latest_by_event_at, daily_runs(SERIES_START, SERIES_END), "rerun 01 Oct to 05 Oct")
    return rec.result()


SCENARIOS = [
    scenario_replace_day,
    scenario_update_then_insert_two_commits,
    scenario_update_then_insert_raw_batch,
    scenario_merge_latest_guarded,
    scenario_merge_raw_batch,
    scenario_merge_raw_batch_primary_key,
    scenario_merge_latest_unguarded,
    scenario_merge_latest_by_event_at,
]


def main() -> None:
    with connect() as conn:
        results = [scenario(conn) for scenario in SCENARIOS]
    print(f"wrote {write_report(ENGINE, results)}")


if __name__ == "__main__":
    main()
