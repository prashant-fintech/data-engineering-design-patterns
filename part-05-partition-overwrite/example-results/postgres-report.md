# Part 5 results: postgres

## 01-overwrite-table

Each run empties the whole table and writes its batch, in one transaction.

| Step | Run outcome | Pipeline runs so far | Partitions emptied | Rows written | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 1 | 3 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 2 | 3 | 6 | 3 | 2 | 2 | 05 Oct | TR-01, TR-02, TR-03 | none | none | 1450000.00 | 3200000.00 | **no** |
| 07 Oct | ok | 3 | 3 | 3 | 9 | 3 | 3 | 1 | 05 Oct, 06 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06 | none | none | 2750000.00 | 5950000.00 | **no** |
| 08 Oct | ok | 4 | 4 | 3 | 12 | 3 | 4 | 2 | 05 Oct, 06 Oct, 07 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06, TR-07, TR-08, TR-09 | none | none | 1450000.00 | 7400000.00 | **no** |
| 09 Oct | ok | 5 | 5 | 3 | 15 | 3 | 5 | 2 | 05 Oct, 06 Oct, 07 Oct, 08 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-06, TR-07, TR-08, TR-09, TR-10, TR-11, TR-12 | none | none | 1800000.00 | 9200000.00 | **no** |

## 02-overwrite-batch-partitions

Each run empties every partition its batch has rows for and writes the batch, in one transaction.

| Step | Run outcome | Pipeline runs so far | Partitions emptied | Rows written | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 1 | 3 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 2 | 3 | 6 | 3 | 2 | 2 | 05 Oct | TR-01, TR-02, TR-03 | none | none | 1450000.00 | 3200000.00 | **no** |
| 07 Oct | ok | 3 | 1 | 3 | 9 | 6 | 3 | 3 | 05 Oct | TR-01, TR-02, TR-03 | none | none | 4200000.00 | 5950000.00 | **no** |
| 08 Oct | ok | 4 | 2 | 3 | 12 | 7 | 4 | 4 | 05 Oct, 06 Oct | TR-01, TR-02, TR-03, TR-04, TR-05 | none | none | 4600000.00 | 7400000.00 | **no** |
| 09 Oct | ok | 5 | 2 | 3 | 15 | 8 | 5 | 5 | 05 Oct, 06 Oct, 08 Oct | TR-01, TR-02, TR-03, TR-04, TR-05, TR-10, TR-11 | none | none | 5300000.00 | 9200000.00 | **no** |

## 03-replace-run-day-partition

Each run empties the partition for its own day and writes the batch, in one transaction. Then 06 Oct is rerun.

| Step | Run outcome | Pipeline runs so far | Partitions emptied | Rows written | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 1 | 3 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 1 | 3 | 6 | 6 | 2 | 2 | none | none | none | none | 3200000.00 | 3200000.00 | yes |
| 07 Oct | ok | 3 | 1 | 3 | 9 | 9 | 3 | 3 | none | none | none | none | 5950000.00 | 5950000.00 | yes |
| 08 Oct | ok | 4 | 1 | 3 | 12 | 12 | 4 | 4 | none | none | none | none | 7400000.00 | 7400000.00 | yes |
| 09 Oct | ok | 5 | 1 | 3 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 06 Oct | ok | 6 | 1 | 3 | 15 | 15 | 5 | 5 | 05 Oct, 06 Oct | TR-12 | TR-06 | none | 9250000.00 | 9200000.00 | **no** |

## 04-rebuild-named-partitions

The pattern: each run names the partitions its batch touches, rebuilds each from every trade the source holds for it, checks the rebuild, and replaces exactly those partitions in one transaction. Then 06 Oct is rerun, and then all five days.

| Step | Run outcome | Pipeline runs so far | Partitions emptied | Rows written | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 1 | 3 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 2 | 6 | 6 | 6 | 2 | 2 | none | none | none | none | 3200000.00 | 3200000.00 | yes |
| 07 Oct | ok | 3 | 1 | 3 | 9 | 9 | 3 | 3 | none | none | none | none | 5950000.00 | 5950000.00 | yes |
| 08 Oct | ok | 4 | 2 | 5 | 12 | 12 | 4 | 4 | none | none | none | none | 7400000.00 | 7400000.00 | yes |
| 09 Oct | ok | 5 | 2 | 5 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 06 Oct | ok | 6 | 2 | 7 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 05 Oct to 09 Oct | ok | 11 | 8 | 25 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |

## 05-rebuild-as-of-run-end

As 04, but each partition is rebuilt only from the trades booked before the run's interval ended. Then 06 Oct is rerun.

| Step | Run outcome | Pipeline runs so far | Partitions emptied | Rows written | Expected rows | Target rows | Expected partitions | Target partitions | Partitions that differ | Missing from target | Duplicated trade_id | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 05 Oct | ok | 1 | 1 | 3 | 3 | 3 | 1 | 1 | none | none | none | none | 1750000.00 | 1750000.00 | yes |
| 06 Oct | ok | 2 | 2 | 6 | 6 | 6 | 2 | 2 | none | none | none | none | 3200000.00 | 3200000.00 | yes |
| 07 Oct | ok | 3 | 1 | 3 | 9 | 9 | 3 | 3 | none | none | none | none | 5950000.00 | 5950000.00 | yes |
| 08 Oct | ok | 4 | 2 | 5 | 12 | 12 | 4 | 4 | none | none | none | none | 7400000.00 | 7400000.00 | yes |
| 09 Oct | ok | 5 | 2 | 5 | 15 | 15 | 5 | 5 | none | none | none | none | 9200000.00 | 9200000.00 | yes |
| rerun 06 Oct | ok | 6 | 2 | 6 | 15 | 14 | 5 | 5 | 06 Oct | TR-12 | none | none | 8850000.00 | 9200000.00 | **no** |
