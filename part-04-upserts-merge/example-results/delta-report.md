# Part 4 results: delta

## 01-replace-day

Part 3's load: each run replaces the rows whose event_at falls in its day with every event of the day, using replaceWhere.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 2 | 1 | 5 | 4 | 5 | none | T-03 | none | none | 385.00 | 305.00 | **no** |
| 02 Oct | ok | 2 | 3 | 2 | 8 | 5 | 8 | none | T-01, T-02, T-03 | none | none | 756.00 | 511.00 | **no** |
| 03 Oct | ok | 3 | 4 | 3 | 12 | 6 | 12 | none | T-01, T-02, T-03, T-04, T-05 | none | none | 1319.90 | 584.90 | **no** |
| 04 Oct | ok | 4 | 5 | 4 | 16 | 8 | 16 | none | T-01, T-02, T-03, T-04, T-05, T-06, T-07 | none | none | 1474.90 | 689.90 | **no** |
| 05 Oct | ok | 5 | 6 | 5 | 18 | 9 | 18 | none | T-01, T-02, T-03, T-04, T-05, T-06, T-07, T-08 | none | none | 1619.90 | 744.90 | **no** |

## 02-delete-then-append-two-commits

Each run keeps every transaction's latest event, deletes the batch's keys and appends the batch, as two commits. The 04 Oct run dies between them and is retried.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 2 | 1 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 4 | 2 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 6 | 2 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct, crash between commits | crashed after the DELETE committed | 4 | 7 | 2 | 16 | 8 | 5 | T-06, T-07, T-08 | none | none | none | 549.90 | 689.90 | **no** |
| retry 04 Oct | ok | 5 | 8 | 3 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct | ok | 6 | 10 | 4 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |

## 03-drop-duplicates

dropDuplicates on txn_id picks one row per key, then the guarded MERGE. The five days are loaded twice from empty: once with the batch in event_seq order, once reversed.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct, event_seq order | ok | 1 | 2 | 1 | 5 | 4 | 4 | none | none | T-03 | none | 305.00 | 305.00 | **no** |
| 02 Oct, event_seq order | ok | 2 | 3 | 1 | 8 | 5 | 5 | none | none | T-03 | none | 511.00 | 511.00 | **no** |
| 03 Oct, event_seq order | ok | 3 | 4 | 1 | 12 | 6 | 6 | none | none | T-03, T-05 | none | 578.40 | 584.90 | **no** |
| 04 Oct, event_seq order | ok | 4 | 5 | 1 | 16 | 8 | 8 | none | none | T-03, T-05, T-07 | none | 683.40 | 689.90 | **no** |
| 05 Oct, event_seq order | ok | 5 | 6 | 1 | 18 | 9 | 9 | none | none | T-03, T-05, T-07 | none | 738.40 | 744.90 | **no** |
| 01 Oct, reverse order | ok | 6 | 2 | 1 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct, reverse order | ok | 7 | 3 | 1 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct, reverse order | ok | 8 | 4 | 1 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct, reverse order | ok | 9 | 5 | 1 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct, reverse order | ok | 10 | 6 | 1 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |

## 04-merge-latest-guarded

Each run keeps every transaction's latest event by event_seq and applies the batch with one MERGE whose update needs a higher event_seq. Then 01 Oct is rerun, and then all five days.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 2 | 1 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 3 | 1 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 4 | 1 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct | ok | 4 | 5 | 1 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct | ok | 5 | 6 | 1 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |
| rerun 01 Oct | ok | 6 | 7 | 1 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |
| rerun 01 Oct to 05 Oct | ok | 11 | 12 | 1 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |

## 05-merge-raw-batch

The guarded MERGE with every event of the day in the batch. A failed day is retried once.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 2 | 1 | 5 | 4 | 5 | none | T-03 | none | none | 385.00 | 305.00 | **no** |
| 02 Oct | ok | 2 | 3 | 1 | 8 | 5 | 6 | none | T-03 | none | none | 591.00 | 511.00 | **no** |
| 03 Oct | failed: DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE | 3 | 3 | 1 | 12 | 6 | 6 | T-06 | T-03 | T-04, T-05 | none | 591.00 | 584.90 | **no** |
| retry 03 Oct | failed: DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE | 4 | 3 | 1 | 12 | 6 | 6 | T-06 | T-03 | T-04, T-05 | none | 591.00 | 584.90 | **no** |

## 06-merge-latest-unguarded

One event per key by event_seq, then a MERGE that updates every matched row. Then 01 Oct is rerun.

| Step | Run outcome | Pipeline runs so far | Commits | Data files | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 2 | 1 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 3 | 1 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 4 | 1 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct | ok | 4 | 5 | 1 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct | ok | 5 | 6 | 1 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |
| rerun 01 Oct | ok | 6 | 7 | 1 | 18 | 9 | 9 | none | none | T-01, T-02, T-04 | none | 736.50 | 744.90 | **no** |
