"""Tests for the V1 critical alert layer (pipeline/alerts.py) and where the pipeline reports into it."""

import os
import queue
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock

# Safe import order (see other tests): aws_background first.
import aws_background
import mysql.connector
from pipeline import alerts, orchestration, pending_summaries
from pipeline.state import discovery_status

SLACK_ENV = {"SLACK_ALERTS_WEBHOOK_URL": "https://hooks.example.invalid/T/B/X", "SLACK_ALERTS_SWITCH": "true"}


class AlertTestCase(unittest.TestCase):
    """Slack on, but the worker thread is never started: queued messages stay in alerts._queue to be inspected."""

    def setUp(self):
        alerts._reset_for_tests()
        self.addCleanup(alerts._reset_for_tests)
        env = mock.patch.dict(os.environ, SLACK_ENV)
        env.start()
        self.addCleanup(env.stop)
        worker = mock.patch.object(alerts, "_ensure_worker")
        worker.start()
        self.addCleanup(worker.stop)

    def queued(self):
        items = []
        while True:
            try:
                items.append(alerts._queue.get_nowait())
            except queue.Empty:
                return items


class AlertCoreTests(AlertTestCase):
    def test_a_critical_event_queues_one_slack_message(self):
        alerts.report(alerts.BRAND_FAILED, brand="AJMAL", component="orders", run_id="job-1", error_message="boom")
        (text,) = self.queued()
        self.assertIn("🚨 CRITICAL", text)
        for part in ("BRAND_FAILED", "AJMAL", "orders", "job-1", "boom", "Brand processing failed"):
            self.assertIn(part, text)

    def test_the_same_failure_is_sent_once_and_counted(self):
        for _ in range(5):
            alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="summaries", error_message="timeout")
        self.assertEqual(len(self.queued()), 1)
        self.assertEqual(alerts._active[alerts.dedup_key(alerts.DB_FAILURE, "AJMAL", "summaries")]["count"], 5)

    def test_different_failures_of_one_brand_do_not_suppress_each_other(self):
        alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="orders_load", error_message="x")
        alerts.report(alerts.SHOPIFY_API_FAILURE, brand="AJMAL", component="orders_new", error_message="HTTP 401")
        alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="summaries", error_message="y")
        self.assertEqual(len(self.queued()), 3)

    def test_a_completed_run_recovers_what_it_did_not_report_again(self):
        alerts.begin_brand("AJMAL")
        alerts.report(alerts.BRAND_FAILED, brand="AJMAL", component="sessions", error_message="x")
        alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="summaries", error_message="y")
        alerts.finish_brand("AJMAL", completed=True)  # both reported during this run: nothing recovered
        self.assertEqual(len(self.queued()), 2)

        alerts.begin_brand("AJMAL")
        alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="summaries", error_message="y")  # still failing
        alerts.finish_brand("AJMAL", completed=True)
        (text,) = self.queued()
        self.assertIn("✅ RECOVERED", text)
        self.assertIn("Previous issue: BRAND_FAILED", text)
        self.assertTrue(alerts.is_active(alerts.DB_FAILURE, "AJMAL", "summaries"))
        self.assertFalse(alerts.is_active(alerts.BRAND_FAILED, "AJMAL", "sessions"))

    def test_a_run_that_did_not_complete_recovers_nothing(self):
        alerts.report(alerts.BRAND_FAILED, brand="AJMAL", component="sessions", error_message="x")
        self.queued()
        alerts.begin_brand("AJMAL")
        alerts.finish_brand("AJMAL", completed=False)
        self.assertEqual(self.queued(), [])

    def test_recovery_without_an_active_alert_sends_nothing(self):
        alerts.recover(alerts.RUN_ABORTED, None, "run")
        alerts.begin_brand("AJMAL")
        alerts.finish_brand("AJMAL", completed=True)
        self.assertEqual(self.queued(), [])

    def test_other_brands_are_not_recovered(self):
        alerts.report(alerts.BRAND_FAILED, brand="BBB", component="sessions", error_message="x")
        self.queued()
        alerts.begin_brand("AJMAL")
        alerts.finish_brand("AJMAL", completed=True)
        self.assertEqual(self.queued(), [])

    def test_one_shot_events_are_always_sent_and_never_recovered(self):
        for _ in range(2):
            alerts.report(alerts.SUMMARY_DATES_DROPPED, brand="AJMAL", component="summaries_standard", error_message="d")
        self.assertEqual(len(self.queued()), 2)
        self.assertEqual(alerts._active, {})

    def test_error_message_is_bounded(self):
        alerts.report(alerts.BRAND_FAILED, brand="A", component="c", error_message="x" * 5000)
        event = alerts._active[alerts.dedup_key(alerts.BRAND_FAILED, "A", "c")]["event"]
        self.assertLessEqual(len(event.error_message), alerts.MAX_ERROR_CHARS)

    def test_run_id_defaults_to_the_brand_threads_job_id(self):
        orchestration._db_context.job_id = "job-thread"
        self.addCleanup(setattr, orchestration._db_context, "job_id", None)
        alerts.report(alerts.DB_FAILURE, brand="A", component="c", error_message="x")
        self.assertIn("Run: job-thread", self.queued()[0])


class AlertIsolationTests(AlertTestCase):
    def test_switch_off_makes_no_http_request(self):
        with mock.patch.dict(os.environ, {"SLACK_ALERTS_SWITCH": "false"}), \
                mock.patch.object(alerts.requests, "post") as post:
            alerts.report(alerts.BRAND_FAILED, brand="A", component="c", error_message="x")
            self.assertFalse(alerts.send_to_slack("text"))
        post.assert_not_called()
        self.assertEqual(self.queued(), [])

    def test_missing_url_makes_no_http_request(self):
        with mock.patch.dict(os.environ, {"SLACK_ALERTS_WEBHOOK_URL": ""}), \
                mock.patch.object(alerts.requests, "post") as post:
            alerts.report(alerts.BRAND_FAILED, brand="A", component="c", error_message="x")
            self.assertFalse(alerts.send_to_slack("text"))
        post.assert_not_called()

    def test_slack_errors_and_timeouts_never_raise(self):
        for failure in (alerts.requests.exceptions.Timeout("slow"), alerts.requests.exceptions.ConnectionError("down"),
                        ValueError("bad url")):
            with mock.patch.object(alerts.requests, "post", side_effect=failure), \
                    self.assertLogs(alerts.logger, level="ERROR") as logs:
                self.assertFalse(alerts.send_to_slack("text"))
            self.assertIn("ALERT_SLACK_FAILED", logs.output[0])
            self.assertNotIn("hooks.example.invalid", logs.output[0])  # the webhook URL is a secret

    def test_a_slack_error_status_is_logged_not_raised(self):
        with mock.patch.object(alerts.requests, "post", return_value=MagicMock(status_code=500)):
            self.assertFalse(alerts.send_to_slack("text"))
        with mock.patch.object(alerts.requests, "post", return_value=MagicMock(status_code=200)) as post:
            self.assertTrue(alerts.send_to_slack("text"))
        self.assertEqual(post.call_args.kwargs["timeout"], alerts.SLACK_TIMEOUT_S)

    def test_the_worker_survives_a_failing_send(self):
        alerts._queue.put_nowait("first")
        alerts._queue.put_nowait("second")
        sent = []

        def fake_post(url, json, timeout):
            sent.append(json["text"])
            raise alerts.requests.exceptions.Timeout()

        with mock.patch.object(alerts.requests, "post", side_effect=fake_post):
            t = threading.Thread(target=alerts._worker_loop, daemon=True)
            t.start()
            deadline = time.monotonic() + 5
            while len(sent) < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
        self.assertEqual(sent, ["first", "second"])
        self.assertTrue(t.is_alive())

    def test_a_full_queue_does_not_block(self):
        alerts._queue = queue.Queue(maxsize=1)
        alerts._queue.put_nowait("already queued")
        started = time.monotonic()
        with self.assertLogs(alerts.logger, level="ERROR") as logs:
            alerts.report(alerts.BRAND_FAILED, brand="A", component="c", error_message="x")
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertTrue(any("ALERT_QUEUE_FULL" in line for line in logs.output))

    def test_an_internal_error_never_reaches_the_caller(self):
        with mock.patch.object(alerts, "format_alert", side_effect=RuntimeError("bug")):
            alerts.report(alerts.BRAND_FAILED, brand="A", component="c", error_message="x")  # must not raise
        with mock.patch.object(alerts, "_send_recovery", side_effect=RuntimeError("bug")):
            alerts.recover(alerts.BRAND_FAILED, "A", "c")
            alerts.finish_brand("A", completed=True)

    def test_classify_exception(self):
        self.assertEqual(alerts.classify_exception(mysql.connector.Error("x")), alerts.DB_FAILURE)
        self.assertEqual(alerts.classify_exception(orchestration.BrandRunTimeout("x")), alerts.BRAND_TIMEOUT)
        from pipeline.shopify_orders import OrderFetchIncomplete

        self.assertEqual(alerts.classify_exception(OrderFetchIncomplete("x")), alerts.SHOPIFY_API_FAILURE)
        self.assertEqual(alerts.classify_exception(KeyError("x")), alerts.BRAND_FAILED)


# ---------------------------------------------------------------------------
# Integration with the orchestrator
# ---------------------------------------------------------------------------
def _ok_metrics(idx, name):
    m = orchestration._empty_brand_metrics(idx, name)
    return m


class BrandRunAlertTests(AlertTestCase):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, {"BRAND_NAME_1": "AJMAL"})
        env.start()
        self.addCleanup(env.stop)

    def run_brand(self, side_effect, timeout_s=None):
        with mock.patch.object(orchestration, "process_single_brand", side_effect=side_effect), \
                mock.patch.object(orchestration, "log_db_connection_metrics"):
            return orchestration._run_brands([1], "job-x", 1, timeout_s)

    def test_a_db_error_is_a_db_failure_and_a_later_success_recovers_it(self):
        metrics = self.run_brand(mysql.connector.Error("Lost connection to MySQL server"))
        self.assertFalse(metrics[0]["success"])
        (text,) = self.queued()
        self.assertIn("DB_FAILURE", text)
        self.assertIn("Lost connection", text)
        self.assertIn("job-x", text)

        self.run_brand(lambda idx, job: _ok_metrics(idx, "AJMAL"))
        (text,) = self.queued()
        self.assertIn("✅ RECOVERED", text)
        self.assertIn("Previous issue: DB_FAILURE", text)

    def test_a_crash_is_a_brand_failure_and_repeats_are_deduped(self):
        self.run_brand(KeyError("shop_name"))
        self.run_brand(KeyError("shop_name"))
        (text,) = self.queued()
        self.assertIn("BRAND_FAILED", text)

    def test_a_timeout_alerts_once_and_a_skip_while_stuck_does_not_alert_again(self):
        release = threading.Event()

        def stuck(idx, job):
            release.wait(10)
            return _ok_metrics(idx, "AJMAL")

        self.addCleanup(release.set)
        with mock.patch.object(orchestration, "_BRAND_POLL_S", 0.05):
            metrics = self.run_brand(stuck, timeout_s=0.1)
            self.assertIn("timed out", metrics[0]["error_message"])
            (text,) = self.queued()
            self.assertIn("BRAND_TIMEOUT", text)

            skipped = self.run_brand(stuck, timeout_s=0.1)  # the cut-off thread is still alive
            self.assertIn("skipped", skipped[0]["error_message"])
            self.assertEqual(self.queued(), [])  # counted on the active BRAND_TIMEOUT, no second message
            self.assertTrue(alerts.is_active(alerts.BRAND_TIMEOUT, "AJMAL", "brand_run"))
        release.set()


class SessionsFailureTests(AlertTestCase):
    def test_a_sessions_failure_is_a_brand_error_and_alerts(self):
        with mock.patch.object(orchestration, "get_db_cursor", side_effect=mysql.connector.Error("db down")):
            result = orchestration.update_sessions_summary(
                1, "AJMAL", "", "", "", "shop", "2025-10", "tok", orchestration.IST
            )
        self.assertTrue(any(e.startswith("sessions:") for e in result["errors"]))
        (text,) = self.queued()
        self.assertIn("DB_FAILURE", text)
        self.assertIn("sessions", text)

    def test_the_time_limit_is_not_reported_as_a_sessions_error(self):
        with mock.patch.object(orchestration, "get_db_cursor", side_effect=orchestration.BrandRunTimeout("late")):
            result = orchestration.update_sessions_summary(
                1, "AJMAL", "", "", "", "shop", "2025-10", "tok", orchestration.IST
            )
        self.assertEqual(result["errors"], [])
        self.assertEqual(self.queued(), [])


class _Cursor:
    def __init__(self, given_up):
        self.given_up = given_up
        self._last = []

    def execute(self, sql, params=None):
        self._last = [(d,) for d in self.given_up] if sql.strip().upper().startswith("SELECT") else []

    def executemany(self, sql, rows):
        pass

    def fetchall(self):
        return self._last


class SummaryDatesDroppedTests(AlertTestCase):
    def setUp(self):
        super().setUp()
        pending_summaries._ready.add(1)
        self.addCleanup(pending_summaries._ready.discard, 1)

    def test_dates_given_up_raise_an_alert(self):
        pending_summaries.settle(
            _Cursor(["2026-11-01", "2026-11-02"]), MagicMock(), 1, ["2026-11-01"], "standard",
            succeeded=False, brand_name="AJMAL", failed_names=["sales_summary"],
        )
        (text,) = self.queued()
        for part in ("SUMMARY_DATES_DROPPED", "AJMAL", "2026-11-01", "2026-11-02", "sales_summary",
                     f"{pending_summaries.max_attempts()} attempts"):
            self.assertIn(part, text)

    def test_no_alert_while_dates_are_still_retried(self):
        pending_summaries.settle(_Cursor([]), MagicMock(), 1, ["2026-11-01"], "standard", succeeded=False,
                                 brand_name="AJMAL")
        self.assertEqual(self.queued(), [])


class RunOutcomeTests(AlertTestCase):
    def test_outcomes(self):
        ok, bad = {"success": True}, {"success": False}
        self.assertEqual(orchestration._run_outcome([]), "empty")
        self.assertEqual(orchestration._run_outcome([ok, ok]), "success")
        self.assertEqual(orchestration._run_outcome([bad, bad]), "failed")
        self.assertEqual(orchestration._run_outcome([ok, bad]), "partial")

    def run_pipeline(self, run_brands_result):
        with mock.patch.object(aws_background, "BACKFILL_MODE", False), \
                mock.patch.object(orchestration, "run_brand_preflight_schema_migrations"), \
                mock.patch.object(orchestration, "_run_brands", return_value=run_brands_result), \
                mock.patch.object(orchestration, "log_pipeline_run_metrics_async"), \
                mock.patch.object(orchestration, "trigger_cache_pipeline"), \
                mock.patch.object(orchestration, "trigger_utm_pipeline"), \
                self.assertLogs(orchestration.logger, level="INFO") as logs:
            orchestration._execute_pipeline_run([1, 2], run_id=None)
        return [line for line in logs.output if "RUN_OUTCOME" in line]

    def test_all_brands_failing_is_not_reported_as_success(self):
        (line,) = self.run_pipeline([{"brand_name": "A", "success": False}, {"brand_name": "B", "success": False}])
        self.assertIn("outcome=failed", line)
        self.assertIn("ERROR", line)

    def test_all_brands_succeeding_is_success(self):
        (line,) = self.run_pipeline([{"brand_name": "A", "success": True}, {"brand_name": "B", "success": True}])
        self.assertIn("outcome=success", line)

    def test_a_preflight_failure_aborts_the_run_with_an_alert_naming_the_brand(self):
        with mock.patch.dict(os.environ, {"BRAND_NAME_2": "BBB"}), \
                mock.patch.object(aws_background, "BACKFILL_MODE", False), \
                mock.patch.object(orchestration, "run_brand_preflight_schema_migrations",
                                  side_effect=lambda idx: (_ for _ in ()).throw(RuntimeError("ddl failed")) if idx == 2 else None), \
                mock.patch.object(orchestration, "_run_brands") as run_brands, \
                mock.patch.object(orchestration, "trigger_cache_pipeline"), \
                mock.patch.object(orchestration, "trigger_utm_pipeline"):
            orchestration._execute_pipeline_run([1, 2], run_id=None)
        run_brands.assert_not_called()
        (text,) = self.queued()
        for part in ("RUN_ABORTED", "Brand: BBB", "Component: preflight", "ddl failed"):
            self.assertIn(part, text)


class DiscoveryAlertTests(AlertTestCase):
    def setUp(self):
        super().setUp()
        saved = dict(discovery_status, failed_brands=dict(discovery_status["failed_brands"]))
        self.addCleanup(lambda: (discovery_status.clear(), discovery_status.update(saved)))
        saved_active = list(orchestration.active_brand_indices)
        self.addCleanup(lambda: orchestration.active_brand_indices.__setitem__(slice(None), saved_active))
        patch = mock.patch.object(aws_background, "TEST_MODE", False)
        patch.start()
        self.addCleanup(patch.stop)

    def test_a_failed_brand_list_alerts_and_health_is_degraded(self):
        discovery_status.update(ok=False, error="brands API returned HTTP 502", failed_brands={})
        orchestration.active_brand_indices[:] = []
        aws_background.report_discovery_outcome({1: "0,30"})
        (text,) = self.queued()
        self.assertIn("DISCOVERY_FAILED", text)
        self.assertIn("HTTP 502", text)

        response = orchestration.app.test_client().get("/health")
        self.assertEqual(response.status_code, 503)

        # every scheduled tick afterwards finds no target brand: counted on the same alert, not re-sent
        with mock.patch.object(orchestration, "_execute_pipeline_run") as execute:
            orchestration._run_brand_group([1])()
        execute.assert_called_once_with([], run_id=None)
        self.assertEqual(self.queued(), [])
        self.assertEqual(alerts._active[alerts.dedup_key(alerts.DISCOVERY_FAILED, None, "brand_list")]["count"], 2)

    def test_an_empty_list_while_brands_are_scheduled_is_a_failure(self):
        discovery_status.update(ok=True, error="", failed_brands={})
        orchestration.active_brand_indices[:] = []
        with mock.patch.object(aws_background, "SELF_RUN", True):
            aws_background.report_discovery_outcome({1: "0,30"})
        self.assertIn("returned no active brands", self.queued()[0])
        self.assertIs(discovery_status["ok"], False)

    def test_a_dropped_brand_alerts_per_brand_without_degrading_health(self):
        discovery_status.update(ok=True, error="", failed_brands={"BBB": "tenant config could not be fetched"})
        orchestration.active_brand_indices[:] = [1]
        aws_background.report_discovery_outcome({1: "0,30", 2: "0,30"})
        (text,) = self.queued()
        self.assertIn("Brand: BBB", text)
        self.assertIn("brand_config", text)
        self.assertEqual(orchestration.app.test_client().get("/health").status_code, 200)

    def test_a_healthy_discovery_sends_nothing(self):
        discovery_status.update(ok=True, error="", failed_brands={})
        orchestration.active_brand_indices[:] = [1]
        aws_background.report_discovery_outcome({1: "0,30"})
        self.assertEqual(self.queued(), [])

    def test_fetch_active_brands_records_why_it_failed(self):
        with mock.patch.object(aws_background, "GET_BRANDS_API", "https://brands.example.invalid"), \
                mock.patch.object(aws_background, "PIPELINE_AUTH_HEADER", "k"), \
                mock.patch.object(aws_background.requests, "get", return_value=MagicMock(status_code=401)):
            self.assertEqual(aws_background.fetch_active_brands(), {})
        self.assertEqual(discovery_status["error"], "brands API returned HTTP 401")
        with mock.patch.object(aws_background, "GET_BRANDS_API", "https://brands.example.invalid"), \
                mock.patch.object(aws_background, "PIPELINE_AUTH_HEADER", "k"), \
                mock.patch.object(aws_background.requests, "get",
                                  return_value=MagicMock(status_code=200, json=lambda: {"1": "AJMAL"})):
            self.assertEqual(aws_background.fetch_active_brands(), {"1": "AJMAL"})
        self.assertEqual(discovery_status["error"], "")


if __name__ == "__main__":
    unittest.main()
