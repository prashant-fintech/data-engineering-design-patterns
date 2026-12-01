# Part 5 results: delta

## 01-overwrite-table

Each run writes its batch with mode overwrite and partitionBy trade_date, in Spark's default static partitionOverwriteMode.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 2 | 1 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 3 | 2 | 6 | 3 | 2 | 2 | 05 Oct | TR-01, TR-02, TR-03 | none | none | 1450000.00 | 3200000.00 | **no** |
| 07 Oct | ok | 3 | 4 | 1 | 9 | 3 | 3 | 1 | 05 Oct, 06 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06 | none | none | 2750000.00 | 5950000.00 | **no** |
| 08 Oct | ok | 4 | 5 | 2 | 12 | 3 | 4 | 2 | 05 Oct, 06 Oct, 07 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06, TR-07, TR-08, TR-09 | none | none | 1450000.00 | 7400000.00 | **no** |
| 09 Oct | ok | 5 | 6 | 2 | 15 | 3 | 5 | 2 | 05 Oct, 06 Oct, 07 Oct, 08 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06, TR-07, TR-08, TR-09, TR-10, TR-11, TR-12 | none | none | 1800000.00 | 9200000.00 | **no** |

## 02-dynamic-overwrite-batch

Each run writes its batch with mode overwrite and partitionOverwriteMode dynamic.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 2 | 1 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 3 | 2 | 6 | 3 | 2 | 2 | 05 Oct | TR-01, TR-02, TR-03 | none | none | 1450000.00 | 3200000.00 | **no** |
| 07 Oct | ok | 3 | 4 | 3 | 9 | 6 | 3 | 3 | 05 Oct | TR-01, TR-02, TR-03 | none | none | 4200000.00 | 5950000.00 | **no** |
| 08 Oct | ok | 4 | 5 | 4 | 12 | 7 | 4 | 4 | 05 Oct, 06 Oct | TR-01, TR-02, TR-03, TR-04, TR-05 | none | none | 4600000.00 | 7400000.00 | **no** |
| 09 Oct | ok | 5 | 6 | 5 | 15 | 8 | 5 | 5 | 05 Oct, 06 Oct, 08 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-10, TR-11 | none | none | 5300000.00 | 9200000.00 | **no** |

## 03-replace-run-day-partition

Each run writes its batch with replaceWhere on its own day. Then 06 Oct is rerun.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 2 | 1 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | failed: DELTA_REPLACE_WHERE_MISMATCH | 2 | 2 | 1 | 6 | 3 | 2 | 1 | 05 Oct, 06 Oct | TR-04, TR-05, TR-06 | none | none | 1750000.00 | 3200000.00 | **no** |
| 07 Oct | ok | 3 | 3 | 2 | 9 | 6 | 3 | 2 | 05 Oct, 06 Oct | TR-04, TR-05, TR-06 | none | none | 4500000.00 | 5950000.00 | **no** |
| 08 Oct | failed: DELTA_REPLACE_WHERE_MISMATCH | 4 | 3 | 2 | 12 | 6 | 4 | 2 | 05 Oct, 06 Oct, 08 Oct | TR-04, TR-05, TR-06, TR-10, TR-11, TR-12 | none | none | 4500000.00 | 7400000.00 | **no** |
| 09 Oct | failed: DELTA_REPLACE_WHERE_MISMATCH | 5 | 3 | 2 | 15 | 6 | 5 | 2 | 05 Oct, 06 Oct, 08 Oct, 09 Oct | TR-04, TR-05, TR-06, TR-10, TR-11, TR-12, TR-13, TR-14, TR-15 | none | none | 4500000.00 | 9200000.00 | **no** |
| rerun 06 Oct | failed: DELTA_REPLACE_WHERE_MISMATCH | 6 | 3 | 2 | 15 | 6 | 5 | 2 | 05 Oct, 06 Oct, 08 Oct, 09 Oct | TR-04, TR-05, TR-06, TR-10, TR-11, TR-12, TR-13, TR-14, TR-15 | none | none | 4500000.00 | 9200000.00 | **no** |

## 04-rebuild-named-partitions

The pattern: each run names the partitions its batch touches, rebuilds each from every trade the source holds for it, checks the rebuild, and replaces exactly those partitions with replaceWhere. Then 06 Oct is rerun, and then all five days.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 2 | 1 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 3 | 2 | 6 | 6 | 2 | 2 | none | none | none | none | 3200000.00 | 3200000.00 | yes |
| 07 Oct | ok | 3 | 4 | 3 | 9 | 9 | 3 | 3 | none | none | none | none | 5950000.00 | 5950000.00 | yes |
| 08 Oct | ok | 4 | 5 | 4 | 12 | 12 | 4 | 4 | none | none | none | none | 7400000.00 | 7400000.00 | yes |
| 09 Oct | ok | 5 | 6 | 5 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 06 Oct | ok | 6 | 7 | 5 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 05 Oct to 09 Oct | ok | 11 | 12 | 5 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |

## 05-rebuild-as-of-run-end

As 04, but each partition is rebuilt only from the trades booked before the run's interval ended. Then 06 Oct is rerun.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 2 | 1 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 3 | 2 | 6 | 6 | 2 | 2 | none | none | none | none | 3200000.00 | 3200000.00 | yes |
| 07 Oct | ok | 3 | 4 | 3 | 9 | 9 | 3 | 3 | none | none | none | none | 5950000.00 | 5950000.00 | yes |
| 08 Oct | ok | 4 | 5 | 4 | 12 | 12 | 4 | 4 | none | none | none | none | 7400000.00 | 7400000.00 | yes |
| 09 Oct | ok | 5 | 6 | 5 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 06 Oct | ok | 6 | 7 | 5 | 15 | 14 | 5 | 5 | 06 Oct | TR-12 | none | none | 8850000.00 | 9200000.00 | **no** |

## 06-dynamic-mode-from-session

The pattern's rows, written with a plain overwrite that takes its mode from the session setting spark.sql.sources.partitionOverwriteMode. The setting is dynamic until the 09 Oct run, which gets a session with Spark's default, static.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct, session dynamic | ok | 1 | 2 | 1 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct, session dynamic | ok | 2 | 3 | 2 | 6 | 6 | 2 | 2 | none | none | none | none | 3200000.00 | 3200000.00 | yes |
| 07 Oct, session dynamic | ok | 3 | 4 | 3 | 9 | 9 | 3 | 3 | none | none | none | none | 5950000.00 | 5950000.00 | yes |
| 08 Oct, session dynamic | ok | 4 | 5 | 4 | 12 | 12 | 4 | 4 | none | none | none | none | 7400000.00 | 7400000.00 | yes |
| 09 Oct, session static | ok | 5 | 6 | 2 | 15 | 5 | 5 | 2 | 05 Oct, 06 Oct, 07 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06, TR-07, TR-08, TR-09, TR-12 | none | none | 2900000.00 | 9200000.00 | **no** |
