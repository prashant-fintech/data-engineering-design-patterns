"""Part 5 on Spark and Delta Lake: the source stays in Postgres and the
target is a Delta table partitioned by trade_date.

Scenario 01 is an overwrite with partitionBy in Spark's default static
mode. Scenario 02 writes the batch with partitionOverwriteMode=dynamic.
Scenario 03 replaces the run's own day with replaceWhere. Scenario 04 is
the pattern: the partitions the batch touches are named in a replaceWhere
predicate and filled with everything the source holds for them. Scenario
05 fills them only from what was booked before the run's interval ended.
Scenario 06 writes the pattern's rows with dynamic mode taken from the
session's configuration, and the 09 Oct run gets a session without it.
After each step the target is written to out/delta/ with the number of
commits and data files the table has reached.
"""
import csv
import re
import shutil
from datetime import date, timezone
from pathlib import Path

import psycopg
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType, TimestampType

from common import (
    RERUN_DAY,
    SERIES_END,
    SERIES_START,
    SESSION_CHANGE_DAY,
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

ENGINE = "delta"
TABLE_PATH = Path("data/delta/fact_trades")
PARTITION_MODE_SETTING = "spark.sql.sources.partitionOverwriteMode"

BATCH_SCHEMA = StructType(
    [
        StructField("trade_date", DateType(), False),
        StructField("trade_id", StringType(), False),
        StructField("desk", StringType(), False),
        StructField("notional", DecimalType(14, 2), False),
        StructField("booked_at", TimestampType(), False),
    ]
)

TARGET_SCHEMA = StructType(BATCH_SCHEMA.fields + [StructField("loaded_at", TimestampType(), False)])


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("dedp-part-05")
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
    """Empty source, and an empty target partitioned by trade_date as commit 0.
    The session starts in Spark's default static mode."""
    reset_source(conn)
    spark.conf.set(PARTITION_MODE_SETTING, "static")
    shutil.rmtree(TABLE_PATH, ignore_errors=True)
    (
        spark.createDataFrame([], TARGET_SCHEMA)
        .write.format("delta")
        .partitionBy("trade_date")
        .save(str(TABLE_PATH))
    )


def target_table(spark: SparkSession) -> DeltaTable:
    return DeltaTable.forPath(spark, str(TABLE_PATH))


def read_target(spark: SparkSession) -> list[dict]:
    rows = [row.asDict() for row in spark.read.format("delta").load(str(TABLE_PATH)).collect()]
    # collect() returns naive datetimes; the container runs in UTC, so mark
    # them as UTC to compare them with the timestamptz values from Postgres
    for row in rows:
        row["booked_at"] = row["booked_at"].replace(tzinfo=timezone.utc)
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
    parameters = F.col("operationParameters")
    history = (
        target_table(spark)
        .history()
        .select(
            "version",
            "operation",
            parameters["mode"].alias("mode"),
            parameters["predicate"].alias("predicate"),
            parameters["partitionBy"].alias("partition_by"),
            metrics["numFiles"].alias("files_added"),
            metrics["numRemovedFiles"].alias("files_removed"),
            metrics["numOutputRows"].alias("rows_written"),
            metrics["numDeletedRows"].alias("rows_deleted"),
        )
        .orderBy("version")
        .collect()
    )
    columns = ["version", "operation", "mode", "predicate", "partition_by", "files_added", "files_removed", "rows_written", "rows_deleted"]
    with (rec.folder / "history.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for h in history:
            writer.writerow([h[c] for c in columns])


# --- the batch ---------------------------------------------------------------


def batch_frame(spark: SparkSession, rows: list[dict]) -> DataFrame:
    """The rows as a DataFrame, stamped with loaded_at."""
    tuples = [tuple(row[c] for c in BATCH_SCHEMA.names) for row in rows]
    return spark.createDataFrame(tuples, BATCH_SCHEMA).withColumn("loaded_at", F.current_timestamp())


def date_literal(trade_date: date) -> str:
    return f"DATE'{trade_date:%Y-%m-%d}'"


def named_partitions_predicate(partitions: list[date]) -> str:
    """The partitions to replace, written out where the commit log keeps them."""
    return f"trade_date IN ({', '.join(date_literal(d) for d in partitions)})"


# --- the loads ---------------------------------------------------------------


def load_overwrite_table(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """Overwrite with partitionBy, in the session's default static mode."""
    batch = extract_interval(conn, run)
    (
        batch_frame(spark, batch)
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("trade_date")
        .save(str(TABLE_PATH))
    )


def load_dynamic_overwrite_batch(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """Overwrite in dynamic mode: Delta replaces every partition the batch
    has rows for, and only those."""
    batch = extract_interval(conn, run)
    (
        batch_frame(spark, batch)
        .write.format("delta")
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .save(str(TABLE_PATH))
    )


def load_replace_run_day_partition(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """replaceWhere on the run's own day, written with the whole batch."""
    batch = extract_interval(conn, run)
    predicate = f"trade_date = {date_literal(run.interval_start.date())}"
    (
        batch_frame(spark, batch)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .save(str(TABLE_PATH))
    )


def replace_named_partitions(spark: SparkSession, partitions: list[date], rebuild: list[dict]) -> None:
    (
        batch_frame(spark, rebuild)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", named_partitions_predicate(partitions))
        .save(str(TABLE_PATH))
    )


def load_rebuild_named_partitions(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """The pattern, one step at a time: read the batch, name the partitions
    it touches, rebuild each from everything the source holds for it, check
    the rebuild, then replace exactly the named partitions in one commit."""
    batch = extract_interval(conn, run)
    partitions = partitions_in_batch(batch)
    rebuild = extract_partitions(conn, partitions)
    check_rebuild(batch, partitions, rebuild)
    replace_named_partitions(spark, partitions, rebuild)


def load_rebuild_as_of_run_end(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """As the pattern, but each partition is rebuilt only from the trades
    booked before the run's interval ended."""
    batch = extract_interval(conn, run)
    partitions = partitions_in_batch(batch)
    rebuild = extract_partitions_as_of(conn, partitions, run.interval_end)
    check_rebuild(batch, partitions, rebuild)
    replace_named_partitions(spark, partitions, rebuild)


def load_rebuild_mode_from_session(spark: SparkSession, conn: psycopg.Connection, run: Run) -> None:
    """The pattern's rows, written with a plain overwrite. Which partitions
    it replaces is left to the session's partitionOverwriteMode setting."""
    batch = extract_interval(conn, run)
    partitions = partitions_in_batch(batch)
    rebuild = extract_partitions(conn, partitions)
    check_rebuild(batch, partitions, rebuild)
    (
        batch_frame(spark, rebuild)
        .write.format("delta")
        .mode("overwrite")
        .save(str(TABLE_PATH))
    )


# --- helpers for the scenarios ----------------------------------------------


def error_class(error: Exception) -> str:
    """Spark puts the error class in square brackets at the start of the message."""
    found = re.search(r"\[([A-Z_]+)\]", str(error))
    return found.group(1) if found else type(error).__name__


def record(rec: Recorder, spark, conn, label: str) -> None:
    rec.step(label, read_source(conn), read_target(spark), table_costs(spark))


def run_pipeline(rec: Recorder, spark, conn, load, run: Run) -> None:
    rec.pipeline_runs += 1
    try:
        load(spark, conn, run)
    except RebuildCheckFailed as failed:
        rec.last_outcome = f"check failed: {failed}"
    except Exception as error:  # Spark raises Py4J and Analysis errors alike
        rec.last_outcome = f"failed: {error_class(error)}"


def run_day(rec: Recorder, spark, conn, load, run: Run, label: str = "") -> None:
    commit_source(conn, run)
    run_pipeline(rec, spark, conn, load, run)
    record(rec, spark, conn, label or run.label)


def run_all_days(rec: Recorder, spark, conn, load) -> None:
    for run in daily_runs(SERIES_START, SERIES_END):
        run_day(rec, spark, conn, load, run)


def rerun(rec: Recorder, spark, conn, load, runs: list[Run], label: str) -> None:
    for run in runs:
        run_pipeline(rec, spark, conn, load, run)
    record(rec, spark, conn, label)


RERUN_LABEL = f"rerun {daily_run(RERUN_DAY).label}"


# --- the scenarios -----------------------------------------------------------


def scenario_overwrite_table(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "01-overwrite-table",
        "Each run writes its batch with mode overwrite and partitionBy trade_date, in Spark's "
        "default static partitionOverwriteMode.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_overwrite_table)
    write_history(spark, rec)
    return rec.result()


def scenario_dynamic_overwrite_batch(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "02-dynamic-overwrite-batch",
        "Each run writes its batch with mode overwrite and partitionOverwriteMode dynamic.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_dynamic_overwrite_batch)
    write_history(spark, rec)
    return rec.result()


def scenario_replace_run_day_partition(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "03-replace-run-day-partition",
        "Each run writes its batch with replaceWhere on its own day. Then 06 Oct is rerun.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_replace_run_day_partition)
    rerun(rec, spark, conn, load_replace_run_day_partition, [daily_run(RERUN_DAY)], RERUN_LABEL)
    write_history(spark, rec)
    return rec.result()


def scenario_rebuild_named_partitions(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "04-rebuild-named-partitions",
        "The pattern: each run names the partitions its batch touches, rebuilds each from every "
        "trade the source holds for it, checks the rebuild, and replaces exactly those "
        "partitions with replaceWhere. Then 06 Oct is rerun, and then all five days.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_rebuild_named_partitions)
    rerun(rec, spark, conn, load_rebuild_named_partitions, [daily_run(RERUN_DAY)], RERUN_LABEL)
    rerun(rec, spark, conn, load_rebuild_named_partitions, daily_runs(SERIES_START, SERIES_END), "rerun 05 Oct to 09 Oct")
    write_history(spark, rec)
    return rec.result()


def scenario_rebuild_as_of_run_end(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "05-rebuild-as-of-run-end",
        "As 04, but each partition is rebuilt only from the trades booked before the run's "
        "interval ended. Then 06 Oct is rerun.",
    )
    reset_all(spark, conn)
    run_all_days(rec, spark, conn, load_rebuild_as_of_run_end)
    rerun(rec, spark, conn, load_rebuild_as_of_run_end, [daily_run(RERUN_DAY)], RERUN_LABEL)
    write_history(spark, rec)
    return rec.result()


def scenario_dynamic_mode_from_session(spark, conn) -> dict:
    rec = Recorder(
        ENGINE,
        "06-dynamic-mode-from-session",
        "The pattern's rows, written with a plain overwrite that takes its mode from the "
        "session setting spark.sql.sources.partitionOverwriteMode. The setting is dynamic "
        "until the 09 Oct run, which gets a session with Spark's default, static.",
    )
    reset_all(spark, conn)
    for run in daily_runs(SERIES_START, SERIES_END):
        mode = "static" if run.interval_start == SESSION_CHANGE_DAY else "dynamic"
        spark.conf.set(PARTITION_MODE_SETTING, mode)
        run_day(rec, spark, conn, load_rebuild_mode_from_session, run, f"{run.label}, session {mode}")
    spark.conf.set(PARTITION_MODE_SETTING, "static")
    write_history(spark, rec)
    return rec.result()


SCENARIOS = [
    scenario_overwrite_table,
    scenario_dynamic_overwrite_batch,
    scenario_replace_run_day_partition,
    scenario_rebuild_named_partitions,
    scenario_rebuild_as_of_run_end,
    scenario_dynamic_mode_from_session,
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
