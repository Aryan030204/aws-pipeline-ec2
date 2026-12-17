import sys
import types
import unittest
from datetime import date
from unittest import mock
from zoneinfo import ZoneInfo

try:
    import pymongo  # noqa: F401
except ModuleNotFoundError:
    fake_pymongo = types.ModuleType("pymongo")
    fake_pymongo.MongoClient = object
    sys.modules["pymongo"] = fake_pymongo

# aws_background must be imported before pipeline.mongo_events: mongo_events
# does `import aws_background` at module level (to reach TEST_MODE-adjacent
# facade names), and aws_background.py in turn re-exports from
# pipeline.mongo_events. Importing aws_background first lets Python's normal
# import machinery resolve that cleanly; importing pipeline.mongo_events
# directly here would start a circular partial-init instead (same class of
# issue __main__ execution has, documented at the top of aws_background.py).
import aws_background  # noqa: F401
from pipeline import mongo_events


IST = ZoneInfo("Asia/Kolkata")


class _DummyConnection:
    def __init__(self):
        self.commit_count = 0

    def commit(self):
        self.commit_count += 1


class _DummyCursor:
    def __init__(self, fetch_rows=None):
        self.fetch_rows = list(fetch_rows or [])
        self.executed = []
        self.executemany_calls = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def executemany(self, sql, rows):
        self.executemany_calls.append((sql, list(rows)))

    def fetchall(self):
        return list(self.fetch_rows)


class SanitizeEventTypeColumnTests(unittest.TestCase):
    def test_normalizes_common_cases(self):
        self.assertEqual(
            mongo_events._sanitize_event_type_column("Checkout Initiated"),
            "checkout_initiated_count",
        )
        self.assertEqual(mongo_events._sanitize_event_type_column("buy-now"), "buy_now_count")
        self.assertEqual(mongo_events._sanitize_event_type_column("ADD_TO_CART!!!"), "add_to_cart_count")
        self.assertIsNone(mongo_events._sanitize_event_type_column("___"))
        self.assertIsNone(mongo_events._sanitize_event_type_column(None))


class QuoteIdentifierTests(unittest.TestCase):
    def test_quotes_safe_identifier(self):
        self.assertEqual(mongo_events._quote_identifier("checkout_initiated_count"), "`checkout_initiated_count`")

    def test_rejects_unsafe_identifier(self):
        with self.assertRaises(ValueError):
            mongo_events._quote_identifier("bad; DROP TABLE x --")


class UpsertVariantWiseEventsSummaryTests(unittest.TestCase):
    def test_builds_dynamic_insert_and_ensures_columns(self):
        cursor = _DummyCursor(fetch_rows=[{"Field": "date"}, {"Field": "variant_id"}])
        connection = _DummyConnection()
        aggregated = {
            (date(2026, 8, 17), "v1"): {"checkout_initiated_count": 2, "buy_now_count": 1},
            (date(2026, 8, 17), "v2"): {"checkout_initiated_count": 1},
        }
        event_columns = {"checkout_initiated_count", "buy_now_count"}

        inserted = mongo_events._upsert_variant_wise_events_summary(
            cursor, connection, date(2026, 8, 17), date(2026, 8, 17), aggregated, event_columns
        )

        self.assertEqual(inserted, 2)
        alter_statements = [sql for sql, _params in cursor.executed if "ALTER TABLE" in sql]
        self.assertEqual(len(alter_statements), 2)
        self.assertTrue(any("buy_now_count" in s for s in alter_statements))
        self.assertTrue(any("checkout_initiated_count" in s for s in alter_statements))

        delete_statements = [sql for sql, _params in cursor.executed if sql.strip().startswith("DELETE")]
        self.assertEqual(len(delete_statements), 1)

        self.assertEqual(len(cursor.executemany_calls), 1)
        insert_sql, rows = cursor.executemany_calls[0]
        self.assertIn("INSERT INTO `variant_wise_events_summary`", insert_sql)
        self.assertIn("ON DUPLICATE KEY UPDATE", insert_sql)
        self.assertEqual(
            rows,
            [
                (date(2026, 8, 17), "v1", 1, 2),
                (date(2026, 8, 17), "v2", 0, 1),
            ],
        )
        self.assertEqual(connection.commit_count, 2)  # ensure_columns + final commit

    def test_no_event_columns_is_a_no_op(self):
        cursor = _DummyCursor()
        connection = _DummyConnection()

        inserted = mongo_events._upsert_variant_wise_events_summary(
            cursor, connection, date(2026, 8, 17), date(2026, 8, 17), {}, set()
        )

        self.assertEqual(inserted, 0)
        self.assertEqual(cursor.executed, [])
        self.assertEqual(cursor.executemany_calls, [])


class _FailingCursor(_DummyCursor):
    """Raises on the Nth execute() whose SQL contains `fail_on`."""

    def __init__(self, fail_on, fetch_rows=None):
        super().__init__(fetch_rows=fetch_rows)
        self.fail_on = fail_on

    def execute(self, sql, params=None):
        if self.fail_on in sql:
            raise RuntimeError("1205 (HY000): Lock wait timeout exceeded")
        super().execute(sql, params)


class _RollbackConnection(_DummyConnection):
    def __init__(self):
        super().__init__()
        self.rollback_count = 0

    def rollback(self):
        self.rollback_count += 1


def _hourly_row(d, hour, n):
    return {"date": d, "hour": hour, "ci_events": n}


class HourlyEventCountsUpsertTests(unittest.TestCase):
    D = date(2026, 12, 17)

    def _run(self, results, cursor=None, connection=None):
        cursor = cursor or _DummyCursor()
        connection = connection or _RollbackConnection()
        mongo_events._do_upsert_hourly_event_counts(
            results, cursor, connection, "AJMAL", self.D, self.D, "ci_events", "checkout-initiated ci_events"
        )
        return cursor, connection

    def test_the_range_is_never_zeroed_first(self):
        cursor, _ = self._run([_hourly_row(self.D, 10, 5)], cursor=_DummyCursor(fetch_rows=[]))
        sql = " ".join(s for s, _ in cursor.executed)
        self.assertNotIn("SET ci_events = 0 WHERE date BETWEEN", sql)
        self.assertEqual(sum(1 for s, _ in cursor.executed if s.strip().startswith("UPDATE")), 0)

    def test_only_hours_that_lost_their_events_are_cleared(self):
        existing = [{"date": self.D, "hour": 9}, {"date": self.D, "hour": 10}]  # both hold a count now
        cursor, connection = self._run([_hourly_row(self.D, 10, 5)], cursor=_DummyCursor(fetch_rows=existing))
        updates = [(s, p) for s, p in cursor.executed if s.strip().startswith("UPDATE")]
        self.assertEqual([p for _, p in updates], [(self.D, 9)])  # hour 10 is overwritten, not zeroed
        inserts = [p for s, p in cursor.executed if s.strip().startswith("INSERT")]
        self.assertEqual(inserts, [(self.D, 10, 5)])
        self.assertEqual(connection.commit_count, 1)  # everything in one transaction

    def test_tuple_rows_and_datetime_dates_are_understood(self):
        from datetime import datetime

        existing = [(datetime(2026, 12, 17, 0, 0), 9)]
        cursor, _ = self._run([], cursor=_DummyCursor(fetch_rows=existing))
        self.assertEqual([p for s, p in cursor.executed if s.strip().startswith("UPDATE")], [(self.D, 9)])

    def test_a_failed_insert_rolls_everything_back_and_is_raised(self):
        cursor = _FailingCursor("INSERT", fetch_rows=[{"date": self.D, "hour": 9}])
        connection = _RollbackConnection()
        with self.assertRaises(RuntimeError):
            self._run([_hourly_row(self.D, 10, 5)], cursor=cursor, connection=connection)
        self.assertEqual(connection.rollback_count, 1)
        self.assertEqual(connection.commit_count, 0)  # the cleared hour 9 is NOT published

    def test_a_failure_before_any_write_also_rolls_back(self):
        connection = _RollbackConnection()
        with self.assertRaises(RuntimeError):
            self._run([_hourly_row(self.D, 10, 5)], cursor=_FailingCursor("SELECT"), connection=connection)
        self.assertEqual(connection.rollback_count, 1)


class OtherRollupWritersRollBackOnErrorTests(unittest.TestCase):
    D = date(2026, 12, 17)

    def test_variant_counts(self):
        connection = _RollbackConnection()
        with self.assertRaises(RuntimeError):
            mongo_events._do_upsert_variant_event_counts(
                [{"date": self.D, "variant_id": "v1", "buy_now_count": 1}],
                _FailingCursor("INSERT"), connection, "AJMAL", self.D, self.D,
                "daily_buy_now_events_summary", "buy_now_count", "buy-now variant events",
            )
        self.assertEqual((connection.rollback_count, connection.commit_count), (1, 0))

    def test_overall_summary_totals(self):
        connection = _RollbackConnection()
        with self.assertRaises(RuntimeError):
            mongo_events._upsert_overall_summary_event_totals(
                _FailingCursor("INSERT"), connection, self.D, self.D, {self.D: 3}, {}
            )
        self.assertEqual((connection.rollback_count, connection.commit_count), (1, 0))

    def test_variant_wise_summary_after_its_columns_were_ensured(self):
        connection = _RollbackConnection()
        cursor = _FailingCursor("DELETE", fetch_rows=[{"Field": "date"}, {"Field": "variant_id"}, {"Field": "a_count"}])
        with self.assertRaises(RuntimeError):
            mongo_events._upsert_variant_wise_events_summary(
                cursor, connection, self.D, self.D, {(self.D, "v1"): {"a_count": 1}}, {"a_count"}
            )
        self.assertEqual(connection.rollback_count, 1)

    def test_a_connection_without_rollback_does_not_mask_the_original_error(self):
        with self.assertRaises(RuntimeError):
            mongo_events._upsert_overall_summary_event_totals(
                _FailingCursor("INSERT"), _DummyConnection(), self.D, self.D, {}, {}
            )


if __name__ == "__main__":
    unittest.main()
