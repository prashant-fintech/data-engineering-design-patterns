"""Part 4 on Spark and Delta Lake: the source stays in Postgres and the
target is a Delta table.

Scenario 01 is part 3's replaceWhere load. Delta has no UPDATE with a join,
so scenario 02's separate steps are a DELETE of the batch's keys and an
append. Scenario 03 picks one row per key with Spark's dropDuplicates.
Scenario 04 is the pattern, and 05 and 06 drop one piece of it each. After
each step the target is written to out/delta/ with the number of commits
and data files the table has reached.
"""
import csv
import re
import shutil
from datetime import timezone
from pathlib import Path

import psycopg
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType, TimestampType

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
    latest_per_key_by_seq,
    read_source,
    reset_source,
    write_report,
)

ENGINE = "delta"
TABLE_PATH = Path("data/delta/fact_transactions")


class SimulatedCrash(Exception):
    """The process dies between two commits of one run."""


BATCH_SCHEMA = StructType(
    [
        StructField("txn_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("status", StringType(), False),
        StructField("amount", DecimalType(12, 2), False),
        StructField("event_at", TimestampType(), False),
        StructField("event_seq", LongType(), False),
    ]
)

TARGET_SCHEMA = StructType(BATCH_SCHEMA.fields + [StructField("loaded_at", TimestampType(), False)])

# The same guard as on Postgres: a row is replaced only by a later event
GUARD = "b.event_seq > t.event_seq"


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("dedp-part-04")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.ivy", str(Path(".cache/ivy").resolve()))
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def reset_all(spark: SparkSession, conn: psycopg.Connection) -> None:
    """Empty source, and an empty target table as commit 0."""
    reset_source(conn)
    shutil.rmtree(TABLE_PATH, ignore_errors=True)
    spark.createDataFrame([], TARGET_SCHEMA).write.format("delta").save(str(TABLE_PATH))


def target_table(spark: SparkSession) -> DeltaTable:
    return DeltaTable.forPath(spark, str(TABLE_PATH))


def read_target(spark: SparkSession) -> list[dict]:
    rows = [row.asDict() for row in spark.read.format("delta").load(str(TABLE_PATH)).collect()]
    # collect() returns naive datetimes; the container runs in UTC, so mark
    # them as UTC to compare them with the timestamptz values from Postgres
    for row in rows:
        row["event_at"] = row["event_at"].replace(tzinfo=timezone.utc)
    return rows


def table_costs(spark: SparkSession) -> dict:
    """Commits in the table's log so far, and data files a reader of the
    current version has to open."""
    table = target_table(spark)
    commits = table.history().count()
    data_files = table.detail().select("numFiles").first()[0]
    return {"Commits": commits, "Data files": data_files}


def write_history(spark: SparkSession, rec: Recorder) -> None:
    metrics = F.col("operationMetrics")
    history = (
        target_table(spark)
        .history()
        .select(
            "version",
            "operation",
            F.col("operationParameters")["predicate"].alias("predicate"),
            F.coalesce(metrics["numFiles"], metrics["numTargetFilesAdded"], metrics["numAddedFiles"]).alias("files_added"),
            F.coalesce(metrics["numRemovedFiles"], metrics["numTargetFilesRemoved"]).alias("files_removed"),
            F.coalesce(metrics["numTargetRowsInserted"], metrics["numOutputRows"]).alias("rows_inserted"),
            metrics["numTargetRowsUpdated"].alias("rows_updated"),
            F.coalesce(metrics["numDeletedRows"], metrics["numTargetRowsDeleted"]).alias("rows_deleted"),
        )
        .orderBy("version")
        .collect()
    )
    columns = ["version", "operation", "predicate", "files_added", "files_removed", "rows_inserted", "rows_updated", "rows_deleted"]
    with (rec.folder / "history.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for h in history:
            writer.writerow([h[c] for c in columns])


# --- the batch ---------------------------------------------------------------


def batch_frame(spark: SparkSession, rows: list[dict]) -> DataFrame:
    """The batch as a DataFrame, in the order given, stamped with loaded_at."""
    tuples = [tuple(row[c] for c in BATCH_SCHEMA.names) for row in rows]
    return spark.createDataFrame(tuples, BATCH_SCHEMA).withColumn("loaded_at", F.current_timestamp())


def timestamp_literal(moment) -> str:
    return f"'{moment:%Y-%m-%d %H:%M:%S}'"


# --- the loads ---------------------------------------------------------------


def load_replace_day(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """Part 3's load: one commit that replaces the rows whose event_at falls
    in the run's day with every event of the day."""
    extracted = extract_interval(conn, run)
    batch = batch_frame(spark, extracted)
    predicate = (
        f"event_at >= {timestamp_literal(run.interval_start)} "
        f"AND event_at < {timestamp_literal(run.interval_end)}"
    )
    batch.write.format("delta").mode("overwrite").option("replaceWhere", predicate).save(str(TABLE_PATH))


def load_delete_then_append_two_commits(spark: SparkSession, conn: psycopg.Connection, run: Run, crash_between: bool = False) -> None:
    """Keep each transaction's latest event, delete the batch's keys from the
    target, then append the batch: two commits."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_seq(extracted)
    keys = [row["txn_id"] for row in latest]
    target_table(spark).delete(F.col("txn_id").isin(keys))
    if crash_between:
        raise SimulatedCrash("after the DELETE committed")
    batch_frame(spark, latest).write.format("delta").mode("append").save(str(TABLE_PATH))


def merge_guarded(spark: SparkSession, batch: DataFrame) -> None:
    (
        target_table(spark)
        .alias("t")
        .merge(batch.alias("b"), "t.txn_id = b.txn_id")
        .whenMatchedUpdateAll(condition=GUARD)
        .whenNotMatchedInsertAll()
        .execute()
    )


def load_drop_duplicates(spark: SparkSession, conn: psycopg.Connection, run: Run, reverse_batch: bool) -> None:
    """Spark's dropDuplicates on txn_id picks one row per key, then the
    guarded MERGE. `reverse_batch` builds the same batch in the opposite order."""
    extracted = extract_interval(conn, run)
    ordered = list(reversed(extracted)) if reverse_batch else extracted
    one_per_key = batch_frame(spark, ordered).dropDuplicates(["txn_id"])
    merge_guarded(spark, one_per_key)


def load_merge_latest_guarded(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """The pattern: keep each transaction's latest event by event_seq, then
    one MERGE that replaces a row only with a later event."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_seq(extracted)
    merge_guarded(spark, batch_frame(spark, latest))


def load_merge_raw_batch(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """The guarded MERGE with every event of the day in the batch."""
    extracted = extract_interval(conn, run)
    merge_guarded(spark, batch_frame(spark, extracted))


def load_merge_latest_unguarded(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """One event per key by event_seq, then a MERGE that updates every match."""
    extracted = extract_interval(conn, run)
    latest = latest_per_key_by_seq(extracted)
    (
        target_table(spark)
        .alias("t")
        .merge(batch_frame(spark, latest).alias("b"), "t.txn_id = b.txn_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


# --- helpers for the scenarios ----------------------------------------------


def error_class(error: Exception) -> str:
    """Spark puts the error class in square brackets at the start of the message."""
    found = re.search(r"\[([A-Z_]+)\]", str(error))
    return found.group(1) if found else type(error).__name__


def record(rec: Recorder, spark, conn, label: str) -> None:
    rec.step(label, read_source(conn), read_target(spark), table_costs(spark))


def run_pipeline(rec: Recorder, spark, conn, load, run: Run, **options) -> None:
    rec.pipeline_runs += 1
    try:
        load(spark, conn, run, **options)
    except SimulatedCrash as crash:
        rec.last_outcome = f"crashed {crash}"
    except Exception as error:  # Spark raises Py4J and Analysis errors alike
        rec.last_outcome = f"failed: {error_class(error)}"


def run_day(rec: Recorder, spark, conn, load, run: Run, label: str = "", **options) -> None:
    commit_source(conn, run)
    run_pipeline(rec, spark, conn, load, run, **options)
    record(rec, spark, conn, label or run.label)


def run_all_days(rec: Recorder, spark, conn, load, **options) -> None:
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, spark, conn, load, run, **options)


def rerun(rec: Recorder, spark, conn, load, runs: list[Run], label: str) -> None:
    for run in runs:
        run_pipeline(rec, spark, conn, load, run)
    record(rec, spark, conn, label)


# --- the scenarios -----------------------------------------------------------


def scenario_replace_day(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "01-replace-day",
        "Part 3's load: each run replaces the rows whose event_at falls in its day with every "
        "event of the day, using replaceWhere.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_replace_day)
    write_history(spark, rec)
    return rec.result()


def scenario_delete_then_append_two_commits(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "02-delete-then-append-two-commits",
        "Each run keeps every transaction's latest event, deletes the batch's keys and appends "
        "the batch, as two commits. The 04 Oct run dies between them and is retried.",
    )
    reset_all(spark, conn)
    for run in daily_runs(SERIES_START, SERIES_END):
        if run.interval_start == CRASH_DAY:
            run_day(rec, spark, conn, load_delete_then_append_two_commits, run, f"{run.label}, crash between commits", crash_between=True)
            rerun(rec, spark, conn, load_delete_then_append_two_commits, [run], f"retry {run.label}")
        else:
            run_day(rec, spark, conn, load_delete_then_append_two_commits, run)
    write_history(spark, rec)
    return rec.result()


def scenario_drop_duplicates(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "03-drop-duplicates",
        "dropDuplicates on txn_id picks one row per key, then the guarded MERGE. The five days "
        "are loaded twice from empty: once with the batch in event_seq order, once reversed.",
    )
    for reverse_batch, order in [(False, "event_seq order"), (True, "reverse order")]:
        reset_all(spark, conn)
        for run in daily_runs(SERIES_START, SERIES_END):
            run_day(rec, spark, conn, load_drop_duplicates, run, f"{run.label}, {order}", reverse_batch=reverse_batch)
    write_history(spark, rec)
    return rec.result()


def scenario_merge_latest_guarded(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "04-merge-latest-guarded",
        "Each run keeps every transaction's latest event by event_seq and applies the batch "
        "with one MERGE whose update needs a higher event_seq. Then 01 Oct is rerun, and then "
        "all five days.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_merge_latest_guarded)
    rerun(rec, spark, conn, load_merge_latest_guarded, [daily_run(RERUN_DAY)], f"rerun {daily_run(RERUN_DAY).label}")
    rerun(rec, spark, conn, load_merge_latest_guarded, daily_runs(SERIES_START, SERIES_END), "rerun 01 Oct to 05 Oct")
    write_history(spark, rec)
    return rec.result()


def scenario_merge_raw_batch(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "05-merge-raw-batch",
        "The guarded MERGE with every event of the day in the batch. A failed day is retried once.",
    )
    reset_all(spark, conn)
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, spark, conn, load_merge_raw_batch, run)
        if rec.steps[-1]["outcome"] != "ok":
            rerun(rec, spark, conn, load_merge_raw_batch, [run], f"retry {run.label}")
            break
    write_history(spark, rec)
    return rec.result()


def scenario_merge_latest_unguarded(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "06-merge-latest-unguarded",
        "One event per key by event_seq, then a MERGE that updates every matched row. Then "
        "01 Oct is rerun.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_merge_latest_unguarded)
    rerun(rec, spark, conn, load_merge_latest_unguarded, [daily_run(RERUN_DAY)], f"rerun {daily_run(RERUN_DAY).label}")
    write_history(spark, rec)
    return rec.result()


SCENARIOS = [
    scenario_replace_day,
    scenario_delete_then_append_two_commits,
    scenario_drop_duplicates,
    scenario_merge_latest_guarded,
    scenario_merge_raw_batch,
    scenario_merge_latest_unguarded,
]


def main() -> None:
    spark = build_spark()
    try:
        with connect() as conn:
            results = [scenario(spark, conn) for scenario in SCENARIOS]
    finally:
        spark.stop()
    print(f"wrote {write_report(ENGINE, results)}")


if __name__ == "__main__":
    main()
