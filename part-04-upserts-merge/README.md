# Part 4: Upserts with MERGE

Companion code for [Data Engineering Design Patterns: Upserts with MERGE](https://singhprashant.in/writing/data-engineering-design-patterns-04-upserts-merge).

A Postgres source table records every version of a card transaction as a
new event: an authorisation, sometimes a second authorisation, then a
settlement whose amount can differ. Later events often arrive on a later
day than the first one, so a daily pipeline has to replace a transaction's
row by its key wherever that row was first loaded. The scenarios load five
days, 1 to 5 October, with part 3's day-replacing load, with separate
update and insert steps, and with MERGE in four forms. The target is
Postgres in one script and Delta Lake in the other, and it is written out
after each step next to a comparison with the latest event of every
transaction committed so far.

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
docker compose run --rm lab python -m unittest -v test_upserts_merge
```

On Docker Desktop for Windows, with the table on a bind mount, the Delta
script took about 15 minutes and the tests about the same.

Then stop Postgres:

```bash
docker compose down
```

## What each script writes

| Path | Contents |
|---|---|
| `out/postgres/<scenario>/NN-<step>.csv` | The whole Postgres target after each step of a scenario. |
| `out/delta/<scenario>/NN-<step>.csv` | The same for the Delta target. |
| `out/delta/<scenario>/history.csv` | The Delta commit log for that scenario: one row per commit, with its operation, predicate, files added and removed, and rows inserted, updated and deleted. |
| `out/<engine>/report.md` | One line per step: how the run ended, pipeline runs so far, row counts, `txn_id`s missing, duplicated, present but not at their latest event, or not supposed to be there, and the target's total against the expected total. Postgres adds the rows each run wrote; Delta adds commits and data files. |

`example-results/` holds the two reports and the Delta commit histories
from the run used in the post.

## The source events

Every event is a full copy of the transaction as it stood. `event_seq` is
the order the source committed them in. Events are in `common.py`.

| `event_seq` | `txn_id` | Status | Amount | `event_at` | What it shows |
|---|---|---|---|---|---|
| 1, 6 | `T-01` | Authorised, settled | 120.00, 126.00 | 1 Oct 09:15, 2 Oct 08:00 | A tip, settled the day after the first load |
| 3, 4 | `T-03` | Authorised, settled | 80.00 | 1 Oct 12:00, 18:00 | Two events for a new key in one day |
| 5, 9 | `T-04` | Authorised, settled | 60.00, 62.40 | 1 Oct 20:10, 3 Oct 07:30 | A currency conversion |
| 7, 10, 12 | `T-05` | Authorised twice, settled | 200.00, 230.00, 236.50 | 2 Oct 11:20, 3 Oct 09:00, 16:45 | Two events in one day for a key the target already holds |
| 14, 15 | `T-07` | Authorised, settled | 15.00 | 4 Oct 12:30, 12:30 | Two events in the same second |

There are 18 events for nine transactions. `T-02`, `T-06` and `T-08`
settle the day after they are authorised, and `T-09` is authorised on
5 October and not yet settled.

"Matches expected" means the target holds exactly one row per transaction
committed so far, and that row is the transaction's event with the highest
`event_seq`.

## Scenarios

| Engine | Scenario | Load |
|---|---|---|
| Both | `01-replace-day` | Part 3's load: replace the rows whose `event_at` falls in the run's day with every event of the day |
| Postgres | `02-update-then-insert-two-commits` | One event per key; UPDATE the keys the target has, then INSERT the rest, as two commits. The 4 October run crashes between them and is retried |
| Delta | `02-delete-then-append-two-commits` | The same, as a DELETE of the batch's keys and an append, because Delta has no UPDATE with a join |
| Postgres | `03-update-then-insert-raw-batch` | UPDATE then INSERT in one transaction with every event of the day; loaded twice from empty, with the batch in `event_seq` order and reversed |
| Delta | `03-drop-duplicates` | `dropDuplicates(["txn_id"])` picks one row per key, then the guarded MERGE; loaded twice, in `event_seq` order and reversed |
| Both | `04-merge-latest-guarded` | The pattern: one event per key by `event_seq`, then one MERGE whose update needs a higher `event_seq`. Then 1 October is rerun, then all five days |
| Both | `05-merge-raw-batch` | The guarded MERGE with every event of the day. A failed day is retried once |
| Postgres | `06-merge-raw-batch-primary-key` | As 05, with a primary key on `txn_id` |
| Postgres | `07-merge-latest-unguarded` / Delta `06-merge-latest-unguarded` | One event per key, then a MERGE that updates every match. Then 1 October is rerun |
| Postgres | `08-merge-latest-by-event-at` | As 04, with `event_at` in place of `event_seq`, to pick one event per key and in the guard. Then all five days are rerun |
