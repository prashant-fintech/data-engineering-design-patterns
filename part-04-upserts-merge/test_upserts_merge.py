"""Checks that pin down what part 4 claims, on both engines.

Run inside the lab container with Postgres up:
    python -m unittest -v test_upserts_merge

Each scenario runs once per test class.
"""
import unittest

import delta_loads
import postgres_loads
from common import connect

# Every transaction that has a later event on a later day than its first
CHANGED_ON_A_LATER_DAY = ["T-01", "T-02", "T-03", "T-04", "T-05", "T-06", "T-07", "T-08"]


def step(result: dict, label: str) -> dict:
    return next(s for s in result["steps"] if s["step"] == label)


def last(result: dict) -> dict:
    return result["steps"][-1]


def all_match(result: dict) -> bool:
    return all(s["matches_expected"] for s in result["steps"])


class PostgresLoads(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.conn = connect()

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()

    def test_replacing_the_day_keeps_every_earlier_version(self):
        result = postgres_loads.scenario_replace_day(self.conn)
        self.assertEqual(last(result)["duplicated_txn_ids"], CHANGED_ON_A_LATER_DAY)
        self.assertEqual(last(result)["target_rows"], 18)

    def test_a_crash_between_update_and_insert_loses_the_new_keys_until_retried(self):
        result = postgres_loads.scenario_update_then_insert_two_commits(self.conn)
        crashed = step(result, "04 Oct, crash between commits")
        self.assertEqual(crashed["missing_txn_ids"], ["T-07", "T-08"])
        self.assertTrue(step(result, "retry 04 Oct")["matches_expected"])
        self.assertTrue(last(result)["matches_expected"])

    def test_a_raw_batch_duplicates_new_keys_and_its_order_changes_the_table(self):
        result = postgres_loads.scenario_update_then_insert_raw_batch(self.conn)
        in_order = step(result, "05 Oct, event_seq order")
        reversed_ = step(result, "05 Oct, reverse order")
        self.assertEqual(in_order["duplicated_txn_ids"], ["T-03", "T-07"])
        self.assertEqual(reversed_["duplicated_txn_ids"], ["T-03", "T-07"])
        self.assertNotEqual(in_order["target_total"], reversed_["target_total"])

    def test_the_guarded_merge_matches_after_every_run_and_rerun(self):
        result = postgres_loads.scenario_merge_latest_guarded(self.conn)
        self.assertTrue(all_match(result))
        self.assertEqual(step(result, "rerun 01 Oct")["costs"]["Rows written"], 0)
        self.assertEqual(last(result)["costs"]["Rows written"], 0)
        self.assertEqual(last(result)["pipeline_runs"], 11)

    def test_merge_with_a_raw_batch_fails_on_a_key_it_already_has_and_keeps_failing(self):
        result = postgres_loads.scenario_merge_raw_batch(self.conn)
        self.assertEqual(step(result, "01 Oct")["duplicated_txn_ids"], ["T-03"])
        self.assertEqual(step(result, "03 Oct")["outcome"], "failed: CardinalityViolation")
        self.assertEqual(last(result)["outcome"], "failed: CardinalityViolation")

    def test_a_primary_key_turns_the_duplicate_insert_into_a_failure(self):
        result = postgres_loads.scenario_merge_raw_batch_primary_key(self.conn)
        self.assertEqual(last(result)["outcome"], "failed: UniqueViolation")
        self.assertEqual(last(result)["target_rows"], 0)

    def test_an_unguarded_merge_rolls_back_rows_when_an_old_day_is_rerun(self):
        result = postgres_loads.scenario_merge_latest_unguarded(self.conn)
        self.assertTrue(step(result, "05 Oct")["matches_expected"])
        self.assertEqual(last(result)["not_latest_txn_ids"], ["T-01", "T-02", "T-04"])

    def test_ordering_by_timestamp_keeps_the_wrong_event_on_a_tie(self):
        result = postgres_loads.scenario_merge_latest_by_event_at(self.conn)
        self.assertTrue(step(result, "03 Oct")["matches_expected"])
        self.assertEqual(step(result, "04 Oct")["not_latest_txn_ids"], ["T-07"])
        self.assertEqual(last(result)["not_latest_txn_ids"], ["T-07"])


class DeltaLoads(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = delta_loads.build_spark()
        cls.conn = connect()

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        cls.spark.stop()

    def test_replacing_the_day_keeps_every_earlier_version(self):
        result = delta_loads.scenario_replace_day(self.spark, self.conn)
        self.assertEqual(last(result)["duplicated_txn_ids"], CHANGED_ON_A_LATER_DAY)

    def test_a_crash_between_delete_and_append_deletes_a_loaded_key_until_retried(self):
        result = delta_loads.scenario_delete_then_append_two_commits(self.spark, self.conn)
        crashed = step(result, "04 Oct, crash between commits")
        # T-06 was already in the table; the DELETE removed it
        self.assertEqual(crashed["missing_txn_ids"], ["T-06", "T-07", "T-08"])
        self.assertTrue(step(result, "retry 04 Oct")["matches_expected"])

    def test_drop_duplicates_keeps_whichever_row_comes_first(self):
        result = delta_loads.scenario_drop_duplicates(self.spark, self.conn)
        self.assertEqual(step(result, "05 Oct, event_seq order")["not_latest_txn_ids"], ["T-03", "T-05", "T-07"])
        self.assertTrue(step(result, "05 Oct, reverse order")["matches_expected"])

    def test_the_guarded_merge_matches_and_a_rerun_still_makes_a_commit(self):
        result = delta_loads.scenario_merge_latest_guarded(self.spark, self.conn)
        self.assertTrue(all_match(result))
        self.assertEqual(step(result, "05 Oct")["costs"], {"Commits": 6, "Data files": 1})
        self.assertEqual(last(result)["costs"], {"Commits": 12, "Data files": 1})

    def test_merge_with_a_raw_batch_fails_on_a_key_it_already_has(self):
        result = delta_loads.scenario_merge_raw_batch(self.spark, self.conn)
        self.assertEqual(step(result, "01 Oct")["duplicated_txn_ids"], ["T-03"])
        self.assertEqual(last(result)["outcome"], "failed: DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE")
        # a failed MERGE adds no commit
        self.assertEqual(last(result)["costs"]["Commits"], 3)

    def test_an_unguarded_merge_rolls_back_rows_when_an_old_day_is_rerun(self):
        result = delta_loads.scenario_merge_latest_unguarded(self.spark, self.conn)
        self.assertEqual(last(result)["not_latest_txn_ids"], ["T-01", "T-02", "T-04"])


if __name__ == "__main__":
    unittest.main()
