"""Tests for the V1 critical alert layer (pipeline/alerts.py) and where the pipeline reports into it."""

import os
import queue
import sys
import threading
import time
import types
import unittest
from unittest import mock
from unittest.mock import MagicMock

# Safe import order (see other tests): aws_background first.
import aws_background
import mysql.connector
from pipeline import alerts, orchestration, pending_summaries
from pipeline.state import discovery_status

# Email off unless a test turns it on: a local .env (loaded by aws_background) must not enable it here.
SLACK_ENV = {
    "SLACK_ALERTS_WEBHOOK_URL": "https://hooks.example.invalid/T/B/X",
    "SLACK_ALERTS_SWITCH": "true",
    "EMAIL_ALERTS_SWITCH": "false",
    "GMAIL_APP_PASS": "",  # a local .env must not switch tests to real SMTP
}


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

    def queued_items(self):
        items = []
        while True:
            try:
                items.append(alerts._queue.get_nowait())
            except queue.Empty:
                return items

    def queued(self):
        """The Slack text of each queued notification."""
        return [item.slack_text for item in self.queued_items()]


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
        alerts.report(alerts.BRAND_FAILED, brand="A", component="c", error_message="x")
        alerts.report(alerts.BRAND_FAILED, brand="B", component="c", error_message="y")
        items = self.queued_items()
        first, second = (item.slack_text for item in items)
        for item in items:  # back on the queue for the real worker loop below
            alerts._queue.put_nowait(item)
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
        self.assertEqual(sent, [first, second])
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


# ---------------------------------------------------------------------------
# Email (AWS SES) delivery: email first, then Slack, independent of each other. SES is always mocked.
# ---------------------------------------------------------------------------
EMAIL_ENV = {
    "EMAIL_ALERTS_SWITCH": "true",
    "ALERT_EMAIL_TO": "ops@example.invalid, oncall@example.invalid",
    "ALERT_EMAIL_FROM": "alerts@example.invalid",
    "ALERT_ENV_LABEL": "production",
}


class EmailDeliveryTests(AlertTestCase):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, EMAIL_ENV)
        env.start()
        self.addCleanup(env.stop)
        wait = mock.patch.object(alerts, "LOG_AFTER_WAIT_S", 0)  # no pause for lines after the error (tested below)
        wait.start()
        self.addCleanup(wait.stop)
        self.ses = MagicMock()
        self.ses.send_email.return_value = {"MessageId": "m-1"}
        ses = mock.patch.object(alerts, "_ses_client", return_value=self.ses)
        ses.start()
        self.addCleanup(ses.stop)
        post = mock.patch.object(alerts.requests, "post", return_value=MagicMock(status_code=200))
        self.post = post.start()
        self.addCleanup(post.stop)
        # One parent mock records the order of the two channels.
        self.calls = MagicMock()
        self.calls.attach_mock(self.ses.send_email, "email")
        self.calls.attach_mock(self.post, "slack")

    def deliver_queued(self):
        items = self.queued_items()
        for item in items:
            alerts._deliver(item)
        return items

    def channel_order(self):
        return [name for name, _args, _kwargs in self.calls.mock_calls]

    def report_db_failure(self):
        alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="summaries", run_id="job-1",
                      error_message="Lost connection to MySQL server during query")

    def test_email_enabled_sends_through_ses_with_the_alert_payload(self):
        self.report_db_failure()
        self.deliver_queued()
        kwargs = self.ses.send_email.call_args.kwargs
        self.assertEqual(kwargs["Source"], "alerts@example.invalid")
        self.assertEqual(kwargs["Destination"], {"ToAddresses": ["ops@example.invalid", "oncall@example.invalid"]})
        self.assertEqual(kwargs["Message"]["Subject"]["Data"], "🚨 [ORDERS-PIPELINE] DB_FAILURE — AJMAL")
        body = kwargs["Message"]["Body"]["Text"]["Data"]
        for part in ("Alert type: DB_FAILURE", "Environment: production", "Brand: AJMAL", "Component: summaries",
                     "Run: job-1", "Detected:", "Lost connection to MySQL server during query", "Status:"):
            self.assertIn(part, body)

    def test_email_disabled_never_calls_ses_and_slack_is_still_sent(self):
        for env in ({"EMAIL_ALERTS_SWITCH": "false"}, {"ALERT_EMAIL_TO": ""}, {"ALERT_EMAIL_FROM": ""}):
            with self.subTest(env=env), mock.patch.dict(os.environ, env):
                self.ses.reset_mock()
                self.post.reset_mock()
                alerts._reset_for_tests()
                self.report_db_failure()
                self.deliver_queued()
                self.ses.send_email.assert_not_called()
                self.post.assert_called_once()

    def test_both_channels_succeed_and_email_goes_first(self):
        self.report_db_failure()
        self.deliver_queued()
        self.assertEqual(self.channel_order(), ["email", "slack"])

    def test_email_success_still_sends_slack(self):
        self.report_db_failure()
        self.deliver_queued()
        self.assertTrue(self.ses.send_email.called)
        self.post.assert_called_once()

    def test_email_failure_still_sends_slack_and_never_raises(self):
        self.ses.send_email.side_effect = RuntimeError("MessageRejected")
        self.report_db_failure()
        with self.assertLogs(alerts.logger, level="ERROR") as logs:
            self.deliver_queued()  # must not raise
        self.assertTrue(any("ALERT_EMAIL_FAILED error=RuntimeError" in line for line in logs.output))
        self.assertFalse(any("oncall@example.invalid" in line for line in logs.output))  # recipients never logged
        self.post.assert_called_once()
        self.assertEqual(self.channel_order(), ["email", "slack"])

    def test_an_ses_client_error_code_is_logged(self):
        error = RuntimeError("rejected")
        error.response = {"Error": {"Code": "MessageRejected", "Message": "Email address is not verified."}}
        self.ses.send_email.side_effect = error
        self.report_db_failure()
        with self.assertLogs(alerts.logger, level="ERROR") as logs:
            self.deliver_queued()
        self.assertTrue(any("code=MessageRejected" in line for line in logs.output))
        self.post.assert_called_once()

    def test_slack_failure_does_not_affect_the_email(self):
        for failure in (alerts.requests.exceptions.Timeout("slow"), MagicMock(status_code=500)):
            with self.subTest(failure=failure):
                self.ses.reset_mock()
                if isinstance(failure, Exception):
                    self.post.side_effect, self.post.return_value = failure, None
                else:
                    self.post.side_effect, self.post.return_value = None, failure
                alerts._reset_for_tests()
                self.report_db_failure()
                (item,) = self.queued_items()
                self.assertTrue(alerts.send_email(item))  # the email result on its own
                self.ses.reset_mock()
                alerts._deliver(item)  # and through the worker path: never raises
                self.ses.send_email.assert_called_once()

    def test_a_recovery_goes_through_both_channels(self):
        alerts.begin_brand("AJMAL")
        self.report_db_failure()
        alerts.finish_brand("AJMAL", completed=False)
        self.queued_items()  # the original alert
        alerts.begin_brand("AJMAL")
        alerts.finish_brand("AJMAL", completed=True)  # recovered
        (item,) = self.deliver_queued()
        self.assertTrue(item.recovered)
        kwargs = self.ses.send_email.call_args.kwargs
        self.assertEqual(kwargs["Message"]["Subject"]["Data"], "✅ [ORDERS-PIPELINE] DB_FAILURE RECOVERED — AJMAL")
        body = kwargs["Message"]["Body"]["Text"]["Data"]
        for part in ("DB_FAILURE (RECOVERED)", "Failing since:", "1 occurrence(s)", "Recovered:"):
            self.assertIn(part, body)
        self.assertIn("✅ RECOVERED", self.post.call_args.kwargs["json"]["text"])
        self.assertEqual(self.channel_order(), ["email", "slack"])

    def test_deduplicated_reports_notify_each_channel_once(self):
        for _ in range(5):
            self.report_db_failure()
        self.deliver_queued()
        self.assertEqual(self.ses.send_email.call_count, 1)
        self.assertEqual(self.post.call_count, 1)

    def test_subject_without_env_label_and_for_all_brands(self):
        with mock.patch.dict(os.environ, {"ALERT_ENV_LABEL": ""}):
            alerts.report(alerts.DISCOVERY_FAILED, component="brand_list", error_message="brands API returned HTTP 502")
            (item,) = self.queued_items()
            subject, body = alerts.format_email(item)
        self.assertEqual(subject, "🚨 [ORDERS-PIPELINE] DISCOVERY_FAILED — ALL BRANDS")
        self.assertNotIn("Environment:", body)  # not in the payload: not invented
        self.assertIn("brands API returned HTTP 502", body)

    def test_email_only_still_queues_and_emails(self):
        with mock.patch.dict(os.environ, {"SLACK_ALERTS_SWITCH": "false"}):
            self.report_db_failure()
            self.deliver_queued()
        self.ses.send_email.assert_called_once()
        self.post.assert_not_called()

    def test_a_slow_failing_email_never_blocks_or_reaches_the_pipeline(self):
        def slow_then_fail(**kwargs):
            time.sleep(1.0)
            raise TimeoutError("read timeout")

        self.ses.send_email.side_effect = slow_then_fail
        threading.Thread(target=alerts._worker_loop, daemon=True).start()  # the real worker, on the current queue

        started = time.monotonic()
        self.report_db_failure()  # what the pipeline calls: must return at once and never raise
        self.assertLess(time.monotonic() - started, 0.2)

        deadline = time.monotonic() + 10
        while not self.post.called and time.monotonic() < deadline:
            time.sleep(0.02)
        self.ses.send_email.assert_called_once()
        self.post.assert_called_once()  # Slack still delivered after the slow email failed
        self.assertEqual(self.channel_order(), ["email", "slack"])


class EmailLogContextTests(EmailDeliveryTests):
    """Alert emails carry the failing thread's recent log: 50 lines up to the error and the 2 lines after it."""

    def setUp(self):
        super().setUp()
        # Production logs at INFO (pipeline/state.py); under pytest the logger may sit at WARNING.
        previous = alerts.logger.level
        alerts.logger.setLevel("INFO")
        self.addCleanup(alerts.logger.setLevel, previous)

    def email_body(self):
        return self.ses.send_email.call_args.kwargs["Message"]["Body"]["Text"]["Data"]

    def test_the_last_50_lines_up_to_the_error_and_2_after_it_are_included(self):
        for i in range(60):
            alerts.logger.info(f"step {i}")
        alerts.logger.error("Lost connection to MySQL server during query")
        self.report_db_failure()
        for i in (1, 2, 3):
            alerts.logger.info(f"after {i}")
        self.deliver_queued()
        body = self.email_body()
        self.assertIn("Recent log (52 line(s) up to the error, and the lines right after it):", body)
        log = body.split("lines right after it):", 1)[1]
        self.assertNotIn("step 10\n", log + "\n")
        for part in ("step 11", "step 59", "[ERROR] Lost connection to MySQL server during query", "after 1",
                     "after 2"):
            self.assertIn(part, log)
        self.assertNotIn("after 3", log)
        self.assertNotIn("ALERT_EMITTED", log)  # the alert layer's own lines are not context
        self.assertLess(log.index("step 59"), log.index("Lost connection"))
        self.assertLess(log.index("Lost connection"), log.index("after 1"))

    def test_other_threads_lines_are_left_out(self):
        other = threading.Thread(target=lambda: alerts.logger.info("line from another brand"), name="brand-99")
        other.start()
        other.join()
        alerts.logger.error("our own error")
        self.report_db_failure()
        self.deliver_queued()
        self.assertIn("our own error", self.email_body())
        self.assertNotIn("line from another brand", self.email_body())

    def test_an_orchestrator_report_includes_the_brand_threads_lines(self):
        brand = threading.Thread(target=lambda: alerts.logger.info("brand 7: fetching window 3/4"), name="brand-7")
        brand.start()
        brand.join()
        alerts.report(alerts.BRAND_FAILED, brand="AJMAL", component="brand_run", error_message="KeyError: 'x'",
                      log_thread="brand-7")
        self.deliver_queued()
        self.assertIn("brand 7: fetching window 3/4", self.email_body())

    def test_a_crashed_brand_email_shows_its_own_log_and_the_crash(self):
        def crash(idx, job):
            alerts.logger.info("brand thread: loading NEW orders window 2/3")
            raise KeyError("shop_name")

        with mock.patch.dict(os.environ, {"BRAND_NAME_1": "AJMAL"}), \
                mock.patch.object(orchestration, "process_single_brand", side_effect=crash), \
                mock.patch.object(orchestration, "log_db_connection_metrics"):
            orchestration._run_brands([1], "job-x", 1, None)
        self.deliver_queued()
        body = self.email_body()
        self.assertIn("brand thread: loading NEW orders window 2/3", body)  # from the brand's thread
        self.assertIn("Failed processing brand AJMAL", body)  # the orchestrator's error line, with the traceback

    def test_the_worker_waits_briefly_for_the_lines_after_the_error(self):
        def failing_brand():
            alerts.logger.error("brand error")
            self.report_db_failure()
            time.sleep(0.3)
            alerts.logger.info("logged after the alert 1")
            alerts.logger.info("logged after the alert 2")

        brand = threading.Thread(target=failing_brand, name="brand-5")
        with mock.patch.object(alerts, "LOG_AFTER_WAIT_S", 3):
            brand.start()
            time.sleep(0.05)  # reported, but the lines after it are not logged yet
            started = time.monotonic()
            self.deliver_queued()
            waited = time.monotonic() - started
        brand.join()
        self.assertIn("logged after the alert 2", self.email_body())
        self.assertLess(waited, 2.5)  # stopped waiting once the 2 lines were there

    def test_slack_and_recovery_emails_carry_no_log(self):
        alerts.logger.error("some error")
        alerts.begin_brand("AJMAL")
        self.report_db_failure()
        alerts.finish_brand("AJMAL", completed=False)
        (alert,) = self.queued_items()
        self.assertNotIn("some error", alert.slack_text)
        alerts.begin_brand("AJMAL")
        alerts.finish_brand("AJMAL", completed=True)
        self.deliver_queued()
        self.assertNotIn("Recent log", self.email_body())

    def test_a_huge_log_is_capped_keeping_the_newest_lines(self):
        for i in range(40):
            alerts.logger.info(f"line {i} " + "x" * 200)
        alerts.logger.error("final error")
        with mock.patch.object(alerts, "LOG_CONTEXT_MAX_CHARS", 1000):
            self.report_db_failure()
            self.deliver_queued()
        log = self.email_body().split("lines right after it):", 1)[1]
        self.assertLess(len(log), 1100)
        self.assertIn("final error", log)
        self.assertNotIn("line 0 ", log)


class SesClientTests(AlertTestCase):
    """How the SES client is built: region from the env, credentials from the default AWS chain (no keys passed)."""

    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, dict(EMAIL_ENV, AWS_REGION="ap-south-1"))
        env.start()
        self.addCleanup(env.stop)
        self.boto3 = types.ModuleType("boto3")
        self.boto3.client = MagicMock(name="boto3.client")
        botocore = types.ModuleType("botocore")
        botocore_config = types.ModuleType("botocore.config")
        botocore_config.Config = lambda **kwargs: kwargs  # so the test can read the config back
        botocore.config = botocore_config
        modules = mock.patch.dict(
            sys.modules, {"boto3": self.boto3, "botocore": botocore, "botocore.config": botocore_config}
        )
        modules.start()
        self.addCleanup(modules.stop)

    def test_client_uses_the_region_the_bounded_config_and_the_default_credential_chain(self):
        client = alerts._ses_client()
        self.assertIs(client, self.boto3.client.return_value)
        args, kwargs = self.boto3.client.call_args
        self.assertEqual(args, ("ses",))
        self.assertEqual(set(kwargs), {"region_name", "config"})  # no access key / secret / session token
        self.assertEqual(kwargs["region_name"], "ap-south-1")
        self.assertEqual(
            kwargs["config"],
            {"connect_timeout": 5, "read_timeout": 5, "retries": {"max_attempts": 2, "mode": "standard"}},
        )

    def test_client_is_created_once_and_reused(self):
        alerts._ses_client()
        alerts._ses_client()
        self.boto3.client.assert_called_once()

    def test_aws_default_region_is_used_when_aws_region_is_unset(self):
        with mock.patch.dict(os.environ, {"AWS_DEFAULT_REGION": "us-east-1"}):
            os.environ.pop("AWS_REGION", None)
            alerts._ses_client()
        self.assertEqual(self.boto3.client.call_args.kwargs["region_name"], "us-east-1")

    def test_a_client_that_cannot_be_built_fails_the_email_only(self):
        class NoCredentialsError(Exception):
            pass

        self.boto3.client.side_effect = NoCredentialsError("Unable to locate credentials")
        alerts.report(alerts.DB_FAILURE, brand="AJMAL", component="summaries", error_message="x")
        with mock.patch.object(alerts.requests, "post", return_value=MagicMock(status_code=200)) as post, \
                self.assertLogs(alerts.logger, level="ERROR") as logs:
            for item in self.queued_items():
                alerts._deliver(item)
        self.assertTrue(any("ALERT_EMAIL_FAILED error=NoCredentialsError" in line for line in logs.output))
        post.assert_called_once()


# ---------------------------------------------------------------------------
# Gmail SMTP delivery (GMAIL_APP_PASS set). smtplib is always mocked.
# ---------------------------------------------------------------------------
class GmailSmtpTests(unittest.TestCase):
    ENV = {
        "EMAIL_ALERTS_SWITCH": "true",
        "ALERT_EMAIL_TO": "ops@example.invalid, oncall@example.invalid",
        "ALERT_EMAIL_FROM": "alerts@example.invalid",
        "GMAIL_APP_PASS": "abcd efgh ijkl mnop",
    }

    def setUp(self):
        alerts._reset_for_tests()
        self.addCleanup(alerts._reset_for_tests)
        env = mock.patch.dict(os.environ, self.ENV)
        env.start()
        self.addCleanup(env.stop)
        smtp = mock.patch.object(alerts.smtplib, "SMTP")
        self.smtp = smtp.start()
        self.addCleanup(smtp.stop)
        self.server = self.smtp.return_value.__enter__.return_value
        self.server.send_message.return_value = {}
        ses = mock.patch.object(alerts, "_ses_client")
        self.ses = ses.start()
        self.addCleanup(ses.stop)
        event = alerts.AlertEvent("p", None, "AJMAL", alerts.DB_FAILURE, "critical", "c", "now", "boom", "k")
        self.item = alerts.Notification(event=event, slack_text="x")

    def test_app_password_sends_through_gmail_and_not_ses(self):
        with self.assertLogs(level="INFO") as logs:
            self.assertTrue(alerts.send_email(self.item))
        self.smtp.assert_called_once_with("smtp.gmail.com", 587, timeout=alerts.SMTP_TIMEOUT_S)
        self.server.starttls.assert_called_once()
        self.server.login.assert_called_once_with("alerts@example.invalid", "abcdefghijklmnop")
        msg = self.server.send_message.call_args.args[0]
        self.assertEqual(msg["From"], "alerts@example.invalid")
        self.assertEqual(msg["To"], "ops@example.invalid, oncall@example.invalid")
        self.assertIn("DB_FAILURE", msg["Subject"])
        self.assertIn("boom", msg.get_content())
        self.ses.assert_not_called()
        self.assertTrue(any("ALERT_EMAIL_SENT" in line and "via=gmail_smtp" in line for line in logs.output))

    def test_gmail_failure_is_logged_without_secrets_and_does_not_fall_back(self):
        self.server.login.side_effect = alerts.smtplib.SMTPAuthenticationError(535, b"alerts@example.invalid rejected")
        with self.assertLogs(level="ERROR") as logs:
            self.assertFalse(alerts.send_email(self.item))
        output = "\n".join(logs.output)
        self.assertIn("ALERT_EMAIL_FAILED error=SMTPAuthenticationError via=gmail_smtp code=535", output)
        self.assertNotIn("abcdefghijklmnop", output)
        self.assertNotIn("example.invalid", output)
        self.ses.assert_not_called()

    def test_without_app_password_ses_is_used(self):
        self.ses.return_value.send_email.return_value = {"MessageId": "m-1"}
        with mock.patch.dict(os.environ, {"GMAIL_APP_PASS": ""}):
            self.assertTrue(alerts.send_email(self.item))
        self.ses.return_value.send_email.assert_called_once()
        self.smtp.assert_not_called()


if __name__ == "__main__":
    unittest.main()
