"""Tests for the critical stability fixes: C1 city sessions paging, C2 brand time limit, C3 Mongo timeouts,
C4 one DB connection per brand run, C5 independent summaries + pending dates, C6 Shopify 429 handling."""

import asyncio
import os
import threading
import time
import unittest
from contextlib import contextmanager
from unittest import mock
from unittest.mock import MagicMock

# Safe import order (see other tests): aws_background first.
import aws_background  # noqa: F401
from pipeline import db, mongo_util, orchestration, pending_summaries, run_deadline
from pipeline import shopify_orders as so
from pipeline import shopifyql_sessions as ql
from pipeline import summary_incremental as si


# ---------------------------------------------------------------------------
# C1 - city sessions: one request per day, split by region when a day is too big
# ---------------------------------------------------------------------------
def _region_rows(region, n, day="2026-12-01"):
    return [{"day": day, "session_city": f"{region}-c{i}", "session_region": region, "sessions": 1,
             "sessions_with_cart_additions": 0} for i in range(n)]


class FakeShopifyQL:
    """Answers city queries from a per-region row table, capped at the (patched) row limit."""

    def __init__(self, per_region, limit):
        self.per_region = per_region
        self.limit = limit
        self.queries = []

    def rows(self, query, _what):
        self.queries.append(query)
        if "GROUP BY session_region" in query:  # the regions list
            return [{"session_region": r, "sessions": 1} for r in self.per_region]
        if "session_region IN (" in query or "session_region IS NULL" in query:
            wanted = [r for r in self.per_region if r and f"'{r}'" in query]
            if "session_region IS NULL" in query:
                wanted.append(None)
        else:
            wanted = list(self.per_region)
        out = []
        for r in wanted:
            out.extend(_region_rows(r, self.per_region[r]))
        return out[: self.limit]


class CityPagingTests(unittest.TestCase):
    def _fetch(self, per_region, limit, start="2026-12-01", end="2026-12-01"):
        fake = FakeShopifyQL(per_region, limit)
        status = {}
        with mock.patch.object(ql, "CITY_QUERY_ROW_LIMIT", limit), \
             mock.patch.object(ql, "_make_shopifyql_session"), \
             mock.patch.object(ql._CityQueryClient, "rows", lambda self, q, w: fake.rows(q, w)):
            rows = ql._fetch_city_rows("shop", "tok", start, end, hourly=False, status=status)
        return rows, status, fake.queries

    def test_a_day_under_the_limit_is_one_request_for_that_day_only(self):
        rows, status, queries = self._fetch({"A": 2}, limit=10)
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(queries), 1)
        self.assertIn("SINCE 2026-12-01 UNTIL 2026-12-02", queries[0])
        self.assertFalse(status["truncated"])

    def test_each_day_of_a_range_is_its_own_request(self):
        _, _, queries = self._fetch({"A": 1}, limit=10, start="2026-11-30", end="2026-12-01")
        self.assertEqual(len(queries), 2)
        self.assertIn("SINCE 2026-11-30 UNTIL 2026-12-01", queries[0])
        self.assertIn("SINCE 2026-12-01 UNTIL 2026-12-02", queries[1])

    def test_a_day_at_the_limit_is_fetched_by_region_and_nothing_is_missing(self):
        rows, status, queries = self._fetch({"A": 2, "B": 2, None: 1}, limit=3)
        self.assertEqual(len(rows), 5)  # every row of every region, not the first 3
        self.assertFalse(status["truncated"])
        self.assertTrue(any("GROUP BY session_region" in q for q in queries))
        self.assertTrue(any("session_region IN ('A')" in q for q in queries))
        self.assertTrue(any("session_region IS NULL" in q for q in queries))

    def test_a_single_region_over_the_limit_is_reported_as_truncated_for_that_day(self):
        rows, status, _ = self._fetch({"A": 5, "B": 1}, limit=3)
        self.assertTrue(status["truncated"])
        self.assertEqual(status["truncated_days"], ["2026-12-01"])
        self.assertEqual(len(rows), 3 + 1)  # what A returned (capped) + all of B

    def test_only_truncated_days_are_kept_from_being_replaced(self):
        results = [{"date": "2026-11-30"}, {"date": "2026-12-01"}]
        status = {"truncated": True, "truncated_days": ["2026-12-01"]}
        from datetime import date

        with self.assertLogs(ql.logger, level="WARNING"):
            replace = ql._replaceable_dates(results, date(2026, 11, 30), date(2026, 12, 1), status, "B")
        self.assertEqual(replace, ["2026-11-30"])

    def test_an_incomplete_fetch_is_reported_as_a_problem(self):
        problems = []
        ql._report_incomplete({"truncated": True, "truncated_days": ["2026-12-01"]}, "hourly", problems)
        self.assertEqual(len(problems), 1)
        self.assertIn("2026-12-01", problems[0])
        ql._report_incomplete({"truncated": False}, "hourly", problems)
        self.assertEqual(len(problems), 1)


THROTTLED_ERRORS = [{
    "message": "Rate limited. Please retry later.",
    "extensions": {"code": "THROTTLED", "cost": {
        "requestedQueryCost": 46, "maximumAvailable": 1000, "currentlyAvailable": 28,
        "windowResetAt": "2026-12-05T07:31:00+00:00",
    }},
    "path": ["shopifyqlQuery"],
}]


class ShopifyQLThrottleTests(unittest.TestCase):
    def test_wait_runs_until_the_cost_window_resets(self):
        from datetime import datetime, timezone

        now = datetime(2026, 12, 5, 7, 30, 29, tzinfo=timezone.utc)
        self.assertEqual(ql._throttle_wait_seconds(THROTTLED_ERRORS, now=now), 32.0)  # 31 s to reset + 1
        self.assertIsNone(ql._throttle_wait_seconds([{"message": "other"}], now=now))
        self.assertIsNone(ql._throttle_wait_seconds(None, now=now))

    def test_a_throttled_reply_is_waited_out_and_retried_not_dropped(self):
        throttled = MagicMock(status_code=200)
        throttled.json.return_value = {"errors": THROTTLED_ERRORS}
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"data": {"shopifyqlQuery": {"tableData": {"rows": []}, "parseErrors": []}}}
        session = MagicMock()
        session.post.side_effect = [throttled, ok]
        with mock.patch.object(ql, "_make_shopifyql_session", return_value=session), \
             mock.patch.object(ql, "_format_shopifyql_table", return_value=[{"day": "2026-12-04"}]), \
             mock.patch.object(ql, "_throttle_wait_seconds", side_effect=[3.0, None]), \
             mock.patch.object(ql.time, "sleep") as sleep:
            rows = ql._CityQueryClient("shop", "tok", "hourly city sessions").rows("FROM sessions", "2026-12-04")
        self.assertEqual(rows, [{"day": "2026-12-04"}])
        sleep.assert_called_once_with(3.0)
        self.assertEqual(session.post.call_count, 2)

    def test_it_gives_up_after_a_few_throttled_replies(self):
        throttled = MagicMock(status_code=200)
        throttled.json.return_value = {"errors": THROTTLED_ERRORS}
        session = MagicMock()
        session.post.return_value = throttled
        with mock.patch.object(ql, "_make_shopifyql_session", return_value=session), \
             mock.patch.object(ql.time, "sleep"):
            rows = ql._CityQueryClient("shop", "tok", "daily city sessions").rows("FROM sessions", "2026-12-04")
        self.assertIsNone(rows)
        self.assertEqual(session.post.call_count, ql.SHOPIFYQL_THROTTLE_RETRIES + 1)

    def test_the_plain_sessions_fetch_also_waits_out_a_throttle(self):
        throttled = MagicMock(status_code=200)
        throttled.json.return_value = {"errors": THROTTLED_ERRORS}
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"data": {"shopifyqlQuery": {"tableData": {"rows": []}, "parseErrors": []}}}
        session = MagicMock()
        session.post.side_effect = [throttled, ok]
        hour_row = {"hour": "5", "day": "2026-12-04", "session_device_type": "mobile", "sessions": 3,
                    "sessions_with_cart_additions": 1}
        with mock.patch.object(ql, "_make_shopifyql_session", return_value=session), \
             mock.patch.object(ql, "_format_shopifyql_table", return_value=[hour_row]), \
             mock.patch.object(ql, "_throttle_wait_seconds", side_effect=[3.0, None]), \
             mock.patch.object(ql.time, "sleep"):
            rows = ql.fetch_shopify_hourly_sessions_via_shopifyql("shop", "v", "tok", start_date="2026-12-04",
                                                                  end_date="2026-12-04")
        self.assertEqual(session.post.call_count, 2)
        self.assertEqual(rows[0]["mobile_sessions"], 3)


class ShopifyQLQueryTextTests(unittest.TestCase):
    def test_the_query_goes_in_a_graphql_variable_so_quotes_cannot_break_the_request(self):
        import json

        ok = MagicMock(status_code=200)
        ok.json.return_value = {"data": {"shopifyqlQuery": {"tableData": None, "parseErrors": []}}}
        session = MagicMock()
        session.post.return_value = ok
        ql_text = "FROM sessions WHERE session_region IN ('Hawke\\'s Bay', \"x\")"
        with mock.patch.object(ql, "_make_shopifyql_session", return_value=session):
            ql._ShopifyQLClient("shop", "tok", "hourly city sessions").rows(ql_text, "2026-12-04")
        payload = json.loads(session.post.call_args.kwargs["data"])
        self.assertEqual(payload["variables"]["q"], ql_text)
        self.assertNotIn("Hawke", payload["query"])
        self.assertIn("shopifyqlQuery(query: $q)", payload["query"])

    def test_a_rejected_region_batch_is_split_so_only_the_bad_region_is_lost(self):
        fake = FakeShopifyQL({"A": 2, "B'x": 2, "C": 1}, limit=3)

        def rows(self, query, what):
            self.last_failure = None
            if "B\\'x" in query and "GROUP BY session_region" not in query:
                self.last_failure = "query"
                return None
            return fake.rows(query, what)

        status = {}
        with mock.patch.object(ql, "CITY_QUERY_ROW_LIMIT", 3), \
             mock.patch.object(ql, "_make_shopifyql_session"), \
             mock.patch.object(ql._ShopifyQLClient, "rows", rows):
            out = ql._fetch_city_rows("shop", "tok", "2026-12-01", "2026-12-01", hourly=False, status=status)
        self.assertEqual(sorted({r["session_region"] for r in out}), ["A", "C"])
        self.assertEqual(len(out), 3)
        self.assertTrue(status["truncated"])
        self.assertEqual(status["truncated_days"], ["2026-12-01"])

    def test_an_unreachable_shopify_still_gives_up_on_the_day(self):
        fake = FakeShopifyQL({"A": 2, "B": 2}, limit=3)

        def rows(self, query, what):
            self.last_failure = None
            if "session_region IN (" in query:
                self.last_failure = "transport"
                return None
            return fake.rows(query, what)

        status = {}
        with mock.patch.object(ql, "CITY_QUERY_ROW_LIMIT", 3), \
             mock.patch.object(ql, "_make_shopifyql_session"), \
             mock.patch.object(ql._ShopifyQLClient, "rows", rows):
            out = ql._fetch_city_rows("shop", "tok", "2026-12-01", "2026-12-01", hourly=False, status=status)
        self.assertEqual(len(out), 3)  # the first (capped) reply is kept
        self.assertTrue(status["truncated"])


# ---------------------------------------------------------------------------
# C2 - per-brand time limit
# ---------------------------------------------------------------------------
class DeadlineTests(unittest.TestCase):
    def test_check_deadline_raises_once_the_time_is_up(self):
        control = run_deadline.BrandRunControl(0.01)
        with run_deadline.brand_run_scope(control):
            run_deadline.check_deadline("x")  # not yet
            time.sleep(0.03)
            with self.assertRaises(run_deadline.BrandRunTimeout):
                run_deadline.check_deadline("x")

    def test_no_limit_outside_a_run_or_without_a_timeout(self):
        run_deadline.check_deadline("x")
        with run_deadline.brand_run_scope(run_deadline.BrandRunControl(None)):
            run_deadline.check_deadline("x")

    def test_cancel_flag_stops_the_brand(self):
        control = run_deadline.BrandRunControl(100)
        with run_deadline.brand_run_scope(control):
            control.cancelled.set()
            with self.assertRaises(run_deadline.BrandRunTimeout):
                run_deadline.check_deadline("x")

    def test_default_timeout_is_six_minutes(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("BRAND_RUN_TIMEOUT_S", None)
            self.assertEqual(run_deadline.brand_run_timeout_s(), 360)


class RunBrandsTimeoutTests(unittest.TestCase):
    def setUp(self):
        self.release = threading.Event()
        patcher = mock.patch.object(orchestration, "_BRAND_POLL_S", 0.02)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.release.set)

    def _fake_brand(self, brand_index, job_id=None):
        if brand_index == 1:
            self.release.wait(5)  # a hung brand: ignores the deadline until released
            return {"brand_index": 1, "success": True}
        return {"brand_index": brand_index, "success": True}

    def test_a_stuck_brand_is_cut_off_and_the_others_still_run(self):
        with mock.patch.object(orchestration, "process_single_brand", side_effect=self._fake_brand), \
             mock.patch.object(orchestration, "log_db_connection_metrics"):
            started = time.monotonic()
            metrics = orchestration._run_brands([1, 2, 3], "job", max_workers=1, timeout_s=0.2)
            elapsed = time.monotonic() - started

            self.assertLess(elapsed, 3)  # did not wait for the hung brand
            by_brand = {m["brand_index"]: m for m in metrics}
            self.assertFalse(by_brand[1]["success"])
            self.assertIn("timed out", by_brand[1]["error_message"])
            self.assertTrue(by_brand[2]["success"])  # queued behind the stuck brand, still ran
            self.assertTrue(by_brand[3]["success"])

            # While the cut-off thread is still alive, the next run skips that brand instead of starting a copy.
            again = orchestration._run_brands([1], "job2", max_workers=1, timeout_s=0.2)
            self.assertIn("still running", again[0]["error_message"])

            self.release.set()
            for _ in range(100):
                if 1 not in orchestration._running_brands:
                    break
                time.sleep(0.02)
            self.assertNotIn(1, orchestration._running_brands)

    def test_a_brand_error_is_reported_not_raised(self):
        with mock.patch.object(orchestration, "process_single_brand", side_effect=RuntimeError("boom")), \
             mock.patch.object(orchestration, "log_db_connection_metrics"):
            metrics = orchestration._run_brands([5], "job", max_workers=2, timeout_s=None)
        self.assertFalse(metrics[0]["success"])
        self.assertIn("boom", metrics[0]["error_message"])


# ---------------------------------------------------------------------------
# C3 - Mongo timeouts
# ---------------------------------------------------------------------------
class MongoClientTimeoutTests(unittest.TestCase):
    def test_every_client_gets_connect_socket_and_server_selection_timeouts(self):
        with mock.patch("pymongo.MongoClient") as client_cls:
            mongo_util.make_mongo_client("mongodb://x", tz_aware=True)
        kwargs = client_cls.call_args.kwargs
        self.assertEqual(kwargs["socketTimeoutMS"], 120000)
        self.assertEqual(kwargs["connectTimeoutMS"], 10000)
        self.assertEqual(kwargs["serverSelectionTimeoutMS"], 10000)
        self.assertTrue(kwargs["tz_aware"])

    def test_call_sites_use_the_factory(self):
        import inspect

        from pipeline import app_channels, mongo_events, web_vitals

        for module in (app_channels, mongo_events, web_vitals):
            src = inspect.getsource(module)
            self.assertIn("make_mongo_client(", src, module.__name__)
            self.assertNotIn("= MongoClient(", src, module.__name__)


# ---------------------------------------------------------------------------
# C4 - one DB connection per brand run
# ---------------------------------------------------------------------------
def _raw(select_rows=None):
    cnx = MagicMock(unread_result=False, have_next_result=False, in_transaction=False)
    cnx.cursor.return_value.fetchall.return_value = [(1,)] if select_rows is None else select_rows
    return cnx


class BrandRunConnectionTests(unittest.TestCase):
    def setUp(self):
        self.pool = db.BrandConnectionPool({}, max_size=3)
        self.raws = []
        self.next_rows = []
        self.engine = MagicMock()

        def open_once(*_a, **_k):
            raw = _raw(self.next_rows.pop(0) if self.next_rows else None)
            self.raws.append(raw)
            return db._PooledConnectionHandle(raw, self.pool)

        for target, value in (
            ("brand_db_configs", {7: {"host": "h"}}),
            ("sqlalchemy_engines", {7: self.engine}),
        ):
            p = mock.patch.object(db, target, value)
            p.start()
            self.addCleanup(p.stop)
        p = mock.patch.object(db, "_open_mysql_connection_once", side_effect=open_once)
        p.start()
        self.addCleanup(p.stop)

    def test_blocks_of_one_brand_run_share_one_connection_closed_when_the_run_ends(self):
        with db.brand_run_connection(7):
            with db.get_db_connection(7) as a:
                pass
            with db.get_db_connection(7) as b:
                pass
            self.assertIs(a, b)
            self.assertEqual(len(self.raws), 1)
            self.raws[0].close.assert_not_called()
        self.raws[0].close.assert_called_once()  # dropped, not pooled
        self.assertTrue(self.pool._free.empty())
        self.engine.dispose.assert_called_once()

    def test_a_nested_block_gets_its_own_connection_closed_at_its_end(self):
        with db.brand_run_connection(7):
            with db.get_db_connection(7) as outer:
                with db.get_db_connection(7) as inner:
                    self.assertIsNot(inner, outer)
                self.raws[1].close.assert_called_once()
        self.assertTrue(self.pool._free.empty())

    def test_a_dropped_connection_is_replaced_at_the_next_block(self):
        self.next_rows = [[(42,)]]  # the first connection answers SELECT 1 wrongly (out of step / dropped)
        with db.brand_run_connection(7):
            with db.get_db_connection(7) as a:
                pass
            with db.get_db_connection(7) as b:
                pass
        self.assertIsNot(a, b)
        self.assertEqual(len(self.raws), 2)
        self.raws[0].close.assert_called_once()

    def test_a_failed_block_drops_the_connection_and_the_next_block_opens_a_new_one(self):
        with db.brand_run_connection(7):
            with self.assertRaises(RuntimeError):
                with db.get_db_connection(7):
                    raise RuntimeError("Lost connection")
            self.raws[0].close.assert_called_once()
            with db.get_db_connection(7):
                pass
        self.assertEqual(len(self.raws), 2)

    def test_outside_a_brand_run_the_pool_is_used_as_before(self):
        with db.get_db_connection(7):
            pass
        self.assertIs(self.pool._free.get_nowait(), self.raws[0])


class ReviveConnectionTests(unittest.TestCase):
    def test_a_live_connection_is_left_alone(self):
        cnx = _raw()
        db.revive_connection(cnx)
        cnx.reconnect.assert_not_called()

    def test_a_dropped_connection_is_reconnected_in_place(self):
        cnx = _raw()
        cnx.cursor.return_value.execute.side_effect = Exception("Lost connection")
        db.revive_connection(cnx)
        cnx.reconnect.assert_called_once()

    def test_a_busy_connection_is_not_touched(self):
        cnx = _raw()
        cnx.unread_result = True
        db.revive_connection(cnx)
        cnx.cursor.assert_not_called()
        cnx.reconnect.assert_not_called()


class CancelAbandonedQueryTests(unittest.TestCase):
    def _timeout(self, errno=3024):
        err = Exception("The Read Operation timed out")
        err.errno = errno
        return err

    def _cancel(self, err, connection_id=366037):
        cnx = MagicMock()
        cnx._pipeline_connection_id = connection_id
        killer = MagicMock()
        with mock.patch.dict(db.brand_db_configs, {2: {"host": "h", "read_timeout": 120}}), \
             mock.patch.object(db.mysql.connector, "connect", return_value=killer) as connect:
            db._cancel_abandoned_query(cnx, 2, "Brand", err)
        return connect, killer

    def test_a_read_timeout_kills_the_query_still_running_on_the_server(self):
        connect, killer = self._cancel(self._timeout())
        killer.cursor.return_value.execute.assert_called_once_with("KILL QUERY 366037")
        self.assertEqual(connect.call_args.kwargs["read_timeout"], 15)
        killer.close.assert_called_once()

    def test_a_lost_connection_mid_query_is_cancelled_too(self):
        _, killer = self._cancel(self._timeout(errno=2013))
        killer.cursor.return_value.execute.assert_called_once_with("KILL QUERY 366037")

    def test_other_errors_do_not_kill_anything(self):
        connect, _ = self._cancel(self._timeout(errno=1062))
        connect.assert_not_called()

    def test_nothing_is_done_without_a_known_connection_id(self):
        connect, _ = self._cancel(self._timeout(), connection_id=None)
        connect.assert_not_called()


# ---------------------------------------------------------------------------
# C5 - summaries run independently; failed dates are kept for the next run
# ---------------------------------------------------------------------------
SUMMARY_FUNCS = [
    "update_sales_summary_incremental", "update_order_summary_incremental", "update_discount_summary_incremental",
    "update_gross_summary_incremental", "update_hour_wise_sales_incremental",
    "update_daily_citywise_summary_incremental", "update_hourly_citywise_summary_incremental",
    "update_dashboard_discount_daily_incremental", "update_dashboard_discount_hourly_incremental",
    "update_dashboard_discount_payment_daily_incremental", "update_dashboard_discount_payment_hourly_incremental",
    "update_overall_summary_incremental", "update_shopify_orders_utm_daily_incremental",
    "update_rto_summary_incremental",
]


class IndependentSummariesTests(unittest.TestCase):
    def _run(self, failing):
        @contextmanager
        def fake_cursor(*_a, **_k):
            yield MagicMock(), MagicMock()

        patches = [mock.patch.object(si, name) for name in SUMMARY_FUNCS]
        mocks = {}
        with mock.patch.object(si, "get_db_cursor", fake_cursor), \
             mock.patch.object(si, "ensure_summary_tables"), \
             mock.patch.object(si, "push_overall_summary_events_to_qstash") as push:
            for name, p in zip(SUMMARY_FUNCS, patches):
                mocks[name] = p.start()
            try:
                for name in failing:
                    mocks[name].side_effect = RuntimeError(f"{name} broke")
                result = si.execute_summary_queries_incremental(1, "B", None, {"2026-12-01"})
            finally:
                for p in patches:
                    p.stop()
        return result, mocks, push

    def test_one_failing_summary_does_not_stop_the_rest_and_is_reported(self):
        result, mocks, _ = self._run(["update_sales_summary_incremental"])
        for name in SUMMARY_FUNCS:
            mocks[name].assert_called_once()
        self.assertEqual(result.failed, ["sales_summary"])
        self.assertTrue(result.standard_failed)
        self.assertFalse(result.rto_failed)

    def test_rto_failure_is_tracked_separately(self):
        result, _, _ = self._run(["update_rto_summary_incremental"])
        self.assertFalse(result.standard_failed)
        self.assertTrue(result.rto_failed)

    def test_qstash_push_is_skipped_when_overall_summary_failed(self):
        _, _, push = self._run(["update_overall_summary_incremental"])
        push.assert_not_called()

    def test_a_brand_time_limit_is_not_swallowed(self):
        control = run_deadline.BrandRunControl(100)
        control.cancelled.set()
        with run_deadline.brand_run_scope(control):
            with self.assertRaises(run_deadline.BrandRunTimeout):
                self._run([])


class RecordingCursor:
    def __init__(self, select_results=()):
        self.statements = []
        self.select_results = list(select_results)
        self._last = []

    def execute(self, sql, params=None):
        self.statements.append((" ".join(sql.split()), params))
        if sql.strip().upper().startswith("SELECT"):
            self._last = self.select_results.pop(0) if self.select_results else []

    def executemany(self, sql, rows):
        self.statements.append((" ".join(sql.split()), list(rows)))

    def fetchall(self):
        return self._last


class PendingSummaryDatesTests(unittest.TestCase):
    def setUp(self):
        pending_summaries._ready.add(1)  # skip the CREATE TABLE
        self.addCleanup(pending_summaries._ready.discard, 1)

    def test_add_records_each_date_once(self):
        cur = RecordingCursor()
        pending_summaries.add_pending(cur, MagicMock(), 1, ["2026-12-01", "2026-12-01", ""], "standard")
        sql, rows = cur.statements[0]
        self.assertIn("INSERT INTO pipeline_pending_summary_dates", sql)
        self.assertEqual(rows, [("2026-12-01", "standard")])

    def test_take_returns_the_dates_capped(self):
        cur = RecordingCursor(select_results=[[("2026-11-29",), ("2026-11-30",)]])
        with mock.patch.dict(os.environ, {"PENDING_SUMMARY_MAX_DATES": "5"}):
            got = pending_summaries.take_pending(cur, MagicMock(), 1, "rto")
        self.assertEqual(got, ["2026-11-29", "2026-11-30"])
        self.assertEqual(cur.statements[0][1], ("rto", 5))

    def test_success_deletes_the_dates(self):
        cur = RecordingCursor()
        pending_summaries.settle(cur, MagicMock(), 1, ["2026-12-01"], "standard", succeeded=True, brand_name="B")
        self.assertTrue(cur.statements[0][0].startswith("DELETE FROM pipeline_pending_summary_dates"))

    def test_failure_keeps_the_dates_and_counts_the_attempt(self):
        cur = RecordingCursor(select_results=[[]])
        pending_summaries.settle(cur, MagicMock(), 1, ["2026-12-01"], "standard", succeeded=False, brand_name="B")
        self.assertIn("attempts = attempts + 1", cur.statements[0][0])
        self.assertFalse(any(s.startswith("DELETE") for s, _ in cur.statements))

    def test_a_date_that_keeps_failing_is_given_up_with_an_error(self):
        cur = RecordingCursor(select_results=[[("2026-11-01",)]])
        with self.assertLogs(pending_summaries.logger, level="ERROR"):
            pending_summaries.settle(cur, MagicMock(), 1, ["2026-11-01"], "standard", succeeded=False, brand_name="B")
        self.assertTrue(cur.statements[-1][0].startswith("DELETE FROM pipeline_pending_summary_dates"))


# ---------------------------------------------------------------------------
# C6 - Shopify 429 handling
# ---------------------------------------------------------------------------
class RetryAfterParseTests(unittest.TestCase):
    def test_decimal_and_bad_values(self):
        self.assertEqual(so.parse_retry_after("2.0"), 2.0)
        self.assertEqual(so.parse_retry_after("1.5"), 1.5)
        self.assertEqual(so.parse_retry_after(None), 2.0)
        self.assertEqual(so.parse_retry_after("abc"), 2.0)
        self.assertEqual(so.parse_retry_after("0"), 1.0)
        self.assertEqual(so.parse_retry_after("500"), 60.0)


class _Resp:
    def __init__(self, status, headers=None, body=None):
        self.status = status
        self.headers = headers or {}
        self._body = body or {}

    async def json(self):
        return self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)

    def get(self, url, headers=None):
        return self.responses.pop(0)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class RateLimitedFetchTests(unittest.TestCase):
    def _fetch(self, responses, strict=False):
        sleeps = []

        async def fake_sleep(seconds):
            sleeps.append(seconds)

        status = {}
        with mock.patch.object(so.aiohttp, "ClientSession", lambda **_k: _Session(responses)), \
             mock.patch.object(so.aiohttp, "TCPConnector"), \
             mock.patch.object(so.asyncio, "sleep", fake_sleep):
            orders = asyncio.run(
                so.fetch_orders_async("https://x", "tok", "a", "b", "created_at_min", strict=strict, status=status)
            )
        return orders, status, sleeps

    def test_a_decimal_retry_after_waits_and_retries(self):
        orders, status, sleeps = self._fetch([
            _Resp(429, {"Retry-After": "2.0"}),
            _Resp(200, {}, {"orders": [{"id": 1}]}),
        ])
        self.assertEqual(orders, [{"id": 1}])
        self.assertTrue(status["complete"])
        self.assertEqual(sleeps[0], 2.0)

    def test_too_many_429s_in_a_row_end_the_fetch_as_incomplete(self):
        with mock.patch.dict(os.environ, {"SHOPIFY_429_MAX_RETRIES": "3"}):
            orders, status, _ = self._fetch([_Resp(429, {"Retry-After": "1.0"}) for _ in range(4)])
        self.assertEqual(orders, [])
        self.assertFalse(status["complete"])

    def test_strict_mode_raises_after_too_many_429s(self):
        with mock.patch.dict(os.environ, {"SHOPIFY_429_MAX_RETRIES": "2"}):
            with self.assertRaises(so.OrderFetchIncomplete):
                self._fetch([_Resp(429) for _ in range(3)], strict=True)


if __name__ == "__main__":
    unittest.main()
