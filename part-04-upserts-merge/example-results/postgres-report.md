# Part 4 results: postgres

## 01-replace-day

Part 3's load: each run deletes the rows whose event_at falls in its day and inserts every event of the day.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 5 | 5 | 4 | 5 | none | T-03 | none | none | 385.00 | 305.00 | **no** |
| 02 Oct | ok | 2 | 3 | 8 | 5 | 8 | none | T-01, T-02, T-03 | none | none | 756.00 | 511.00 | **no** |
| 03 Oct | ok | 3 | 4 | 12 | 6 | 12 | none | T-01, T-02, T-03, T-04, T-05 | none | none | 1319.90 | 584.90 | **no** |
| 04 Oct | ok | 4 | 4 | 16 | 8 | 16 | none | T-01, T-02, T-03, T-04, T-05, T-06, T-07 | none | none | 1474.90 | 689.90 | **no** |
| 05 Oct | ok | 5 | 2 | 18 | 9 | 18 | none | T-01, T-02, T-03, T-04, T-05, T-06, T-07, T-08 | none | none | 1619.90 | 744.90 | **no** |

## 02-update-then-insert-two-commits

Each run keeps every transaction's latest event, updates the keys the target has and inserts the rest, as two commits. The 04 Oct run dies between them and is retried.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 4 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 3 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 3 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct, crash between commits | crashed after the UPDATE committed 1 rows | 4 | 0 | 16 | 8 | 6 | T-07, T-08 | none | none | none | 584.90 | 689.90 | **no** |
| retry 04 Oct | ok | 5 | 3 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct | ok | 6 | 2 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |

## 03-update-then-insert-raw-batch

UPDATE then INSERT in one transaction, with every event of the day in the batch. The five days are loaded twice from empty: once with the batch staged in event_seq order, once with the same rows staged in reverse.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct, event_seq order | ok | 1 | 5 | 5 | 4 | 5 | none | T-03 | none | none | 385.00 | 305.00 | **no** |
| 02 Oct, event_seq order | ok | 2 | 3 | 8 | 5 | 6 | none | T-03 | none | none | 591.00 | 511.00 | **no** |
| 03 Oct, event_seq order | ok | 3 | 3 | 12 | 6 | 7 | none | T-03 | T-05 | none | 658.40 | 584.90 | **no** |
| 04 Oct, event_seq order | ok | 4 | 4 | 16 | 8 | 10 | none | T-03, T-07 | T-05 | none | 778.40 | 689.90 | **no** |
| 05 Oct, event_seq order | ok | 5 | 2 | 18 | 9 | 11 | none | T-03, T-07 | T-05 | none | 833.40 | 744.90 | **no** |
| 01 Oct, reverse order | ok | 6 | 5 | 5 | 4 | 5 | none | T-03 | none | none | 385.00 | 305.00 | **no** |
| 02 Oct, reverse order | ok | 7 | 3 | 8 | 5 | 6 | none | T-03 | none | none | 591.00 | 511.00 | **no** |
| 03 Oct, reverse order | ok | 8 | 3 | 12 | 6 | 7 | none | T-03 | none | none | 664.90 | 584.90 | **no** |
| 04 Oct, reverse order | ok | 9 | 4 | 16 | 8 | 10 | none | T-03, T-07 | none | none | 784.90 | 689.90 | **no** |
| 05 Oct, reverse order | ok | 10 | 2 | 18 | 9 | 11 | none | T-03, T-07 | none | none | 839.90 | 744.90 | **no** |

## 04-merge-latest-guarded

Each run keeps every transaction's latest event by event_seq and applies the batch with one MERGE whose update needs a higher event_seq. Then 01 Oct is rerun, and then all five days.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 4 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 3 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 3 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct | ok | 4 | 3 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct | ok | 5 | 2 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |
| rerun 01 Oct | ok | 6 | 0 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |
| rerun 01 Oct to 05 Oct | ok | 11 | 0 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |

## 05-merge-raw-batch

The guarded MERGE with every event of the day in the batch. The target has no primary key. A failed day is retried once.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 5 | 5 | 4 | 5 | none | T-03 | none | none | 385.00 | 305.00 | **no** |
| 02 Oct | ok | 2 | 3 | 8 | 5 | 6 | none | T-03 | none | none | 591.00 | 511.00 | **no** |
| 03 Oct | failed: CardinalityViolation | 3 | 0 | 12 | 6 | 6 | T-06 | T-03 | T-04, T-05 | none | 591.00 | 584.90 | **no** |
| retry 03 Oct | failed: CardinalityViolation | 4 | 0 | 12 | 6 | 6 | T-06 | T-03 | T-04, T-05 | none | 591.00 | 584.90 | **no** |

## 06-merge-raw-batch-primary-key

As 05, with a primary key on txn_id in the target.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | failed: UniqueViolation | 1 | 0 | 5 | 4 | 0 | T-01, T-02, T-03, T-04 | none | none | none | 0.00 | 305.00 | **no** |

## 07-merge-latest-unguarded

One event per key by event_seq, then a MERGE that updates every matched row. Then 01 Oct is rerun.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 4 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 3 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 3 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct | ok | 4 | 3 | 16 | 8 | 8 | none | none | none | none | 689.90 | 689.90 | yes |
| 05 Oct | ok | 5 | 2 | 18 | 9 | 9 | none | none | none | none | 744.90 | 744.90 | yes |
| rerun 01 Oct | ok | 6 | 4 | 18 | 9 | 9 | none | none | T-01, T-02, T-04 | none | 736.50 | 744.90 | **no** |

## 08-merge-latest-by-event-at

As 04, with event_at in place of event_seq, to pick one event per key and in the guard. Then all five days are rerun.

| Step | Run outcome | Pipeline runs so far | Rows written | Source events | Expected rows | Target rows | Missing from target | Duplicated txn_id | Not the latest event | Should not be there | Target total | Expected total | Matches expected |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 01 Oct | ok | 1 | 4 | 5 | 4 | 4 | none | none | none | none | 305.00 | 305.00 | yes |
| 02 Oct | ok | 2 | 3 | 8 | 5 | 5 | none | none | none | none | 511.00 | 511.00 | yes |
| 03 Oct | ok | 3 | 3 | 12 | 6 | 6 | none | none | none | none | 584.90 | 584.90 | yes |
| 04 Oct | ok | 4 | 3 | 16 | 8 | 8 | none | none | T-07 | none | 689.90 | 689.90 | **no** |
| 05 Oct | ok | 5 | 2 | 18 | 9 | 9 | none | none | T-07 | none | 744.90 | 744.90 | **no** |
| rerun 01 Oct to 05 Oct | ok | 10 | 0 | 18 | 9 | 9 | none | none | T-07 | none | 744.90 | 744.90 | **no** |
