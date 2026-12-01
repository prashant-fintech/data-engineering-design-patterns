# Part 5: Partition Overwrite

Companion code for [Data Engineering Design Patterns: Partition Overwrite](https://singhprashant.in/writing/data-engineering-design-patterns-05-partition-overwrite).

A Postgres source table holds trades, each written once and never
changed. The target is partitioned by `trade_date`, the business day a
trade belongs to, and a daily pipeline reads the trades booked that day.
Some trades are booked a day or two after they were made, so a day's
batch can hold rows for earlier partitions. The scenarios load five
business days, Monday 5 to Friday 9 October, by overwriting the whole
table, the partitions the batch has rows for, the run's own day, and
with the pattern and two variants of it. The target is Postgres in one
script and Delta Lake in the other, and it is written out after each
step next to a comparison with every trade booked so far.

## Setup

You need Docker. Everything else (Python 3.11, Java 17, Spark 3.5,
Delta Lake 3.2, Postgres 16) runs in containers. From this folder:

```bash
docker compose build
docker compose up -d postgres
```

The first Spark run downloads the Delta Lake jars into `.cache/ivy`, so it
needs network access once and takes a minute longer.

## Run in order

```bash
docker compose run --rm lab python postgres_loads.py
docker compose run --rm lab python delta_loads.py
docker compose run --rm lab python -m unittest -v test_partition_overwrite
```

On Docker Desktop for Windows, with the table on a bind mount, the Delta
script and the tests each take several minutes.

Then stop Postgres:

```bash
docker compose down
```

## What each script writes

| Path | Contents |
|---|---|
| `out/postgres/<scenario>/NN-<step>.csv` | The whole Postgres target after each step of a scenario. |
| `out/delta/<scenario>/NN-<step>.csv` | The same for the Delta target. |
| `out/delta/<scenario>/history.csv` | The Delta commit log for that scenario: one row per commit, with its mode, `replaceWhere` predicate, partition columns, files added and removed, and rows written and deleted. |
| `out/<engine>/report.md` | One line per step: how the run ended, pipeline runs so far, rows and partitions in the target against the expected ones, the partitions whose rows differ, `trade_id`s missing, duplicated or not supposed to be there, and the target's total notional against the expected total. Postgres adds the partitions each run emptied and the rows it wrote; Delta adds commits and data files. |

`example-results/` holds the two reports and the Delta commit histories
from the run used in the post.

## The source trades

Trades are in `common.py`. Twelve of the fifteen are booked on their
trade date. Three are booked late:

| `trade_id` | `trade_date` | `booked_at` | What it shows |
|---|---|---|---|
| `TR-06` | Mon 5 Oct | Tue 6 Oct 08:10 | Tuesday's batch holds a row for Monday's partition |
| `TR-12` | Tue 6 Oct | Thu 8 Oct 17:05 | Booked two days late, after a break report |
| `TR-15` | Thu 8 Oct | Fri 9 Oct 07:45 | Friday's batch holds a row for Thursday's partition |

"Matches expected" means the target holds every trade the source has
booked so far, once, in its own `trade_date` partition.

## Scenarios

| Engine | Scenario | Load |
|---|---|---|
| Both | `01-overwrite-table` | Postgres truncates the whole table; Delta writes with `mode("overwrite")` and `partitionBy`, in Spark's default static mode |
| Both | `02-overwrite-batch-partitions` / `02-dynamic-overwrite-batch` | Replace every partition the batch has rows for with the batch; on Delta, `partitionOverwriteMode=dynamic` |
| Both | `03-replace-run-day-partition` | Replace only the run's own day; on Delta, `replaceWhere` on that day. Then 6 October is rerun |
| Both | `04-rebuild-named-partitions` | The pattern: name the partitions the batch touches, rebuild each from every trade the source holds for it, check the rebuild, and replace exactly those partitions in one transaction or one `replaceWhere` commit. Then 6 October is rerun, then all five days |
| Both | `05-rebuild-as-of-run-end` | As 04, with each partition rebuilt only from trades booked before the run's interval ended. Then 6 October is rerun |
| Delta | `06-dynamic-mode-from-session` | The pattern's rows, written with a plain overwrite whose mode comes from `spark.sql.sources.partitionOverwriteMode`. The 9 October run gets a session without the setting |
