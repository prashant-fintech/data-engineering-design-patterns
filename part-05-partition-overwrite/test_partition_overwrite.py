"""Checks that pin down what part 5 claims, on both engines.

Run inside the lab container with Postgres up:
    python -m unittest -v test_partition_overwrite

Each scenario runs once per test class.
"""
import unittest

import delta_loads
import postgres_loads
from common import connect

EVERY_TRADE_BEFORE_09_OCT = [f"TR-{n:02d}" for n in range(1, 13)]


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

    def test_overwriting_the_table_keeps_only_the_last_batch(self):
        result = postgres_loads.scenario_overwrite_table(self.conn)
        self.assertEqual(last(result)["missing_trade_ids"], EVERY_TRADE_BEFORE_09_OCT)
        self.assertEqual(last(result)["target_rows"], 3)

    def test_overwriting_the_batch_partitions_empties_a_partition_for_one_late_trade(self):
        result = postgres_loads.scenario_overwrite_batch_partitions(self.conn)
        self.assertEqual(step(result, "06 Oct")["missing_trade_ids"], ["TR-01", "TR-02", "TR-03"])
        self.assertEqual(last(result)["partitions_that_differ"], ["05 Oct", "06 Oct", "08 Oct"])

    def test_replacing_the_run_day_matches_daily_and_breaks_on_a_rerun(self):
        result = postgres_loads.scenario_replace_run_day_partition(self.conn)
        self.assertTrue(step(result, "09 Oct")["matches_expected"])
        rerun = step(result, "rerun 06 Oct")
        self.assertEqual(rerun["duplicated_trade_ids"], ["TR-06"])
        self.assertEqual(rerun["missing_trade_ids"], ["TR-12"])

    def test_rebuilding_named_partitions_matches_after_every_run_and_rerun(self):
        result = postgres_loads.scenario_rebuild_named_partitions(self.conn)
        self.assertTrue(all_match(result))
        self.assertEqual(step(result, "rerun 06 Oct")["costs"], {"Partitions emptied": 2, "Rows written": 7})
        self.assertEqual(last(result)["costs"], {"Partitions emptied": 8, "Rows written": 25})

    def test_rebuilding_as_of_the_run_end_drops_a_late_trade_on_a_rerun(self):
        result = postgres_loads.scenario_rebuild_as_of_run_end(self.conn)
        self.assertTrue(step(result, "09 Oct")["matches_expected"])
        self.assertEqual(last(result)["missing_trade_ids"], ["TR-12"])


class DeltaLoads(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = delta_loads.build_spark()
        cls.conn = connect()

    @classmethod
    def tearDownClass(cls):
        cls.conn.close()
        cls.spark.stop()

    def test_a_static_overwrite_keeps_only_the_last_batch(self):
        result = delta_loads.scenario_overwrite_table(self.spark, self.conn)
        self.assertEqual(last(result)["missing_trade_ids"], EVERY_TRADE_BEFORE_09_OCT)

    def test_a_dynamic_overwrite_of_the_batch_empties_a_partition_for_one_late_trade(self):
        result = delta_loads.scenario_dynamic_overwrite_batch(self.spark, self.conn)
        self.assertEqual(step(result, "06 Oct")["missing_trade_ids"], ["TR-01", "TR-02", "TR-03"])
        self.assertEqual(last(result)["partitions_that_differ"], ["05 Oct", "06 Oct", "08 Oct"])

    def test_replace_where_on_the_run_day_refuses_a_batch_with_a_late_trade(self):
        result = delta_loads.scenario_replace_run_day_partition(self.spark, self.conn)
        self.assertEqual(step(result, "06 Oct")["outcome"], "failed: DELTA_REPLACE_WHERE_MISMATCH")
        self.assertTrue(step(result, "07 Oct")["outcome"] == "ok")
        self.assertEqual(last(result)["outcome"], "failed: DELTA_REPLACE_WHERE_MISMATCH")

    def test_rebuilding_named_partitions_matches_after_every_run_and_rerun(self):
        result = delta_loads.scenario_rebuild_named_partitions(self.spark, self.conn)
        self.assertTrue(all_match(result))
        self.assertEqual(last(result)["costs"]["Commits"], 12)

    def test_rebuilding_as_of_the_run_end_drops_a_late_trade_on_a_rerun(self):
        result = delta_loads.scenario_rebuild_as_of_run_end(self.spark, self.conn)
        self.assertEqual(last(result)["missing_trade_ids"], ["TR-12"])

    def test_a_session_without_the_dynamic_setting_wipes_the_other_partitions(self):
        result = delta_loads.scenario_dynamic_mode_from_session(self.spark, self.conn)
        self.assertTrue(step(result, "08 Oct, session dynamic")["matches_expected"])
        changed = step(result, "09 Oct, session static")
        self.assertEqual(changed["outcome"], "ok")
        self.assertEqual(changed["target_partitions"], 2)


if __name__ == "__main__":
    unittest.main()
