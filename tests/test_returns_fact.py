"""returns_fact upsert: an existing row with a NULL / zero event_date (returned by the connector as None) must not turn
into a DELETE ... WHERE event_date = 'None', which failed with 1525 "Incorrect DATE value" and aborted the brand run."""
import unittest
from datetime import date
from unittest import mock
from zoneinfo import ZoneInfo

# Safe import order (see other tests): aws_background first.
import aws_background  # noqa: F401
from pipeline import shopify_orders as so

IST = ZoneInfo("Asia/Kolkata")


class FakeCursor:
    def __init__(self, existing):
        self.existing = existing
        self.batches = []  # (sql, rows) of every executemany

    def execute(self, sql, params=None):
        pass

    def fetchall(self):
        return self.existing

    def executemany(self, sql, rows):
        self.batches.append((" ".join(sql.split()), list(rows)))

    def rows_for(self, verb):
        return [r for sql, rows in self.batches if sql.startswith(verb) for r in rows]


def row(event_date, order_id=1, event_type="REFUND", amount=10.0, created=None):
    return {"order_id": order_id, "event_type": event_type, "event_date": event_date, "amount": amount,
            "order_created_date": created}


ORDER = {"id": 1, "refunds": [{"created_at": "2026-11-20T10:00:00+05:30",
                               "transactions": [{"kind": "refund", "amount": "10.00"}]}]}


def run(existing):
    cursor = FakeCursor(existing)
    with mock.patch.object(so, "_ensure_returns_fact"), \
         mock.patch.object(so.aws_background, "get_brand_timezone", return_value=IST):
        changed = so.upsert_returns_fact_from_orders(3, [ORDER], cursor=cursor, connection=mock.Mock())
    return cursor, changed


class ReturnsFactBadDateTests(unittest.TestCase):
    def test_a_null_or_zero_event_date_is_ignored_with_a_warning_and_never_deleted(self):
        for bad in (None, "0000-00-00"):
            with self.subTest(event_date=bad), self.assertLogs(so.logger, level="WARNING") as logs:
                cursor, changed = run([row(bad)])
                self.assertEqual(cursor.rows_for("DELETE"), [])
                self.assertEqual(cursor.rows_for("INSERT"), [(1, "2026-11-20", None, "REFUND", 10.0)])
                self.assertEqual(changed, {"2026-11-20"})
            self.assertIn("order_id=1", "\n".join(logs.output))

    def test_a_valid_stale_row_next_to_a_bad_one_is_still_deleted(self):
        cursor, changed = run([row(None), row(date(2026, 11, 1))])
        self.assertEqual(cursor.rows_for("DELETE"), [(1, "REFUND", "2026-11-01")])
        self.assertEqual(changed, {"2026-11-01", "2026-11-20"})

    def test_an_unchanged_row_is_left_alone(self):
        cursor, changed = run([row(date(2026, 11, 20))])
        self.assertEqual(cursor.rows_for("DELETE"), [])
        self.assertEqual(changed, set())


class EnsureReturnsFactUnreadResultTests(unittest.TestCase):
    """The production failure: "Unread result found" on the connection used to escape the check's except block
    (it called commit() on the same dirty connection) and fail the whole brand run."""

    def test_leftover_rows_are_drained_before_the_checks_run(self):
        conn = mock.MagicMock(unread_result=True)
        check_cursor = conn.cursor.return_value
        check_cursor.fetchone.return_value = {"Type": "enum('CANCEL','CANCEL (RTO)','REFUND')"}

        def drained(*a, **k):
            conn.unread_result = False

        conn.consume_results.side_effect = drained
        self.assertTrue(so._ensure_returns_fact_impl(mock.Mock(), conn))
        conn.consume_results.assert_called_once()
        conn.cursor.assert_called_once_with(buffered=True, dictionary=True)
        check_cursor.close.assert_called_once()
        conn.commit.assert_called_once()

    def test_a_failing_check_returns_false_and_never_raises(self):
        from mysql.connector.errors import InternalError

        conn = mock.MagicMock(unread_result=False)
        conn.cursor.return_value.execute.side_effect = InternalError("Unread result found")
        conn.commit.side_effect = InternalError("Unread result found")
        conn.rollback.side_effect = InternalError("Unread result found")
        with self.assertLogs(so.logger, level="WARNING"):
            self.assertFalse(so._ensure_returns_fact_impl(mock.Mock(), conn))
        conn.commit.assert_not_called()  # the old except path committed on the dirty connection and re-raised

    def test_a_failed_check_is_retried_on_the_next_run(self):
        with mock.patch.object(so, "_ensure_returns_fact_impl", side_effect=[False, True]) as impl:
            so._RETURNS_FACT_READY.discard(99)
            so._ensure_returns_fact(None, None, brand_index=99)
            so._ensure_returns_fact(None, None, brand_index=99)
            so._ensure_returns_fact(None, None, brand_index=99)  # ready now: not checked again
        self.assertEqual(impl.call_count, 2)
        so._RETURNS_FACT_READY.discard(99)


if __name__ == "__main__":
    unittest.main()
