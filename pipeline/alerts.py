"""
Critical operational alerts for the orders pipeline, sent to a Slack Incoming Webhook.

This is the ONLY module that knows about Slack. The rest of the pipeline calls:

    alerts.report(exception_type, component=..., error_message=..., brand=...)   # a critical failure was detected
    alerts.recover(exception_type, brand, component)                             # that exact failure is resolved
    alerts.begin_brand(brand) / alerts.finish_brand(brand, completed)            # per-brand-run recovery bookkeeping

Guarantees:
  * best effort only: no function here ever raises into the caller, and report() never waits on the network
    (Slack delivery happens on one daemon thread fed by a bounded queue; a full queue drops the alert, logged);
  * deduplicated: a failure is sent once while it stays unresolved (dedup key = type + brand + component), repeats
    only increase a counter; when it is resolved a single RECOVERED message is sent;
  * in-memory state only: a process restart forgets active alerts (accepted for V1).

Separate from the business alerts that go through QStash (ALERTS_WEBHOOK_URL): this module never touches them.
"""

import os
import queue
import threading
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Optional, Set

import requests

from pipeline.state import IST, logger, _db_context

# ---- Exception types (fixed, small set) ----
BRAND_FAILED = "BRAND_FAILED"
BRAND_TIMEOUT = "BRAND_TIMEOUT"
RUN_ABORTED = "RUN_ABORTED"
DISCOVERY_FAILED = "DISCOVERY_FAILED"
DB_FAILURE = "DB_FAILURE"
SHOPIFY_API_FAILURE = "SHOPIFY_API_FAILURE"
SUMMARY_DATES_DROPPED = "SUMMARY_DATES_DROPPED"

# Sent every time, never kept as "active" and never "recovered": each occurrence is a distinct, permanent event.
ONE_SHOT_TYPES = {SUMMARY_DATES_DROPPED}
# Brand-run failures that a later COMPLETED run of the same brand resolves (see finish_brand).
BRAND_RUN_TYPES = {BRAND_FAILED, BRAND_TIMEOUT, DB_FAILURE, SHOPIFY_API_FAILURE}

_STATUS_LINE = {
    BRAND_FAILED: "Brand processing failed",
    BRAND_TIMEOUT: "Brand run exceeded its time limit and was cut off",
    RUN_ABORTED: "Pipeline run aborted before brands were processed",
    DISCOVERY_FAILED: "Brand discovery failed: affected brands are not being processed",
    DB_FAILURE: "Database operation failed: data for this brand may be stale or incomplete",
    SHOPIFY_API_FAILURE: "Shopify API failed: orders for this brand were not ingested this run",
    SUMMARY_DATES_DROPPED: "Summary dates permanently dropped from automatic retry: rebuild them by hand",
}

MAX_ERROR_CHARS = 500
QUEUE_MAXSIZE = 100
SLACK_TIMEOUT_S = 5


# ---- Configuration (read when used, so it can be changed/patched without a reload) ----
def _webhook_url() -> str:
    return os.environ.get("SLACK_ALERTS_WEBHOOK_URL", "").strip()


def _switch_on() -> bool:
    return os.environ.get("SLACK_ALERTS_SWITCH", "true").strip().lower() == "true"


def _env_label() -> str:
    return os.environ.get("ALERT_ENV_LABEL", "").strip()


def _pipeline_id() -> str:
    return os.environ.get("PIPELINE_ID", "shopify-pipeline-etl")


def _now_str() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")


def _trim(text: Any) -> str:
    s = str(text or "").strip()
    return s if len(s) <= MAX_ERROR_CHARS else s[: MAX_ERROR_CHARS - 3] + "..."


def dedup_key(exception_type: str, brand: Optional[str], component: str) -> str:
    return f"{exception_type}:{brand or '*'}:{component}"


@dataclass
class AlertEvent:
    pipeline: str
    run_id: Optional[str]
    brand: Optional[str]
    exception_type: str
    severity: str
    component: str
    detected_at: str
    error_message: str
    dedup_key: str


def classify_exception(exc: BaseException) -> str:
    """The alert type for an exception that ended a step: DB_FAILURE for database driver errors, SHOPIFY_API_FAILURE
    for an order fetch that gave up, BRAND_TIMEOUT for the run time limit, else BRAND_FAILED."""
    try:
        from pipeline.run_deadline import BrandRunTimeout

        if isinstance(exc, BrandRunTimeout):
            return BRAND_TIMEOUT
    except Exception:
        pass
    try:
        import mysql.connector

        if isinstance(exc, mysql.connector.Error):
            return DB_FAILURE
    except Exception:
        pass
    try:
        from sqlalchemy.exc import SQLAlchemyError

        if isinstance(exc, SQLAlchemyError):
            return DB_FAILURE
    except Exception:
        pass
    if type(exc).__name__ == "OrderFetchIncomplete":
        return SHOPIFY_API_FAILURE
    return BRAND_FAILED


# ---- Exception manager state (guarded by _lock) ----
_lock = threading.Lock()
_active: Dict[str, Dict[str, Any]] = {}  # dedup_key -> {"since": str, "count": int, "event": AlertEvent}
_seen_this_run: Dict[str, Set[str]] = {}  # brand -> dedup keys reported during its current run
_disabled_logged = False

# ---- Dispatcher ----
_queue: "queue.Queue" = queue.Queue(maxsize=QUEUE_MAXSIZE)
_worker: Optional[threading.Thread] = None


def report(
    exception_type: str,
    *,
    component: str,
    error_message: Any = "",
    brand: Optional[str] = None,
    run_id: Optional[str] = None,
    severity: str = "critical",
) -> None:
    """Records a critical failure and, the first time it is seen while unresolved, queues a Slack alert. Never raises,
    never blocks."""
    try:
        event = AlertEvent(
            pipeline=_pipeline_id(),
            run_id=run_id if run_id is not None else getattr(_db_context, "job_id", None),
            brand=brand,
            exception_type=exception_type,
            severity=severity,
            component=component,
            detected_at=_now_str(),
            error_message=_trim(error_message),
            dedup_key=dedup_key(exception_type, brand, component),
        )
        key = event.dedup_key
        with _lock:
            if brand:
                _seen_this_run.setdefault(brand, set()).add(key)
            if exception_type not in ONE_SHOT_TYPES:
                state = _active.get(key)
                if state is not None:
                    state["count"] += 1
                    logger.info(f"ALERT_DEDUPED key={key} count={state['count']} since={state['since']}")
                    return
                _active[key] = {"since": event.detected_at, "count": 1, "event": event}
        logger.error(
            f"ALERT_EMITTED type={exception_type} brand={brand or '-'} component={component} "
            f"run_id={event.run_id or '-'} error={event.error_message}"
        )
        _enqueue(format_alert(event))
    except Exception as e:  # the alert layer must never affect the pipeline
        logger.error(f"ALERT_INTERNAL_ERROR while reporting {exception_type}: {type(e).__name__}: {e}")


def recover(exception_type: str, brand: Optional[str], component: str) -> None:
    """Clears an active alert and queues one RECOVERED message. A no-op when that alert is not active."""
    try:
        key = dedup_key(exception_type, brand, component)
        with _lock:
            state = _active.pop(key, None)
        if state is not None:
            _send_recovery(state["event"], state)
    except Exception as e:
        logger.error(f"ALERT_INTERNAL_ERROR while recovering {exception_type}: {type(e).__name__}: {e}")


def is_active(exception_type: str, brand: Optional[str], component: str) -> bool:
    with _lock:
        return dedup_key(exception_type, brand, component) in _active


def begin_brand(brand: str) -> None:
    """A brand run is starting: forget what its previous run reported (used by finish_brand)."""
    try:
        with _lock:
            _seen_this_run[brand] = set()
    except Exception as e:
        logger.error(f"ALERT_INTERNAL_ERROR in begin_brand: {type(e).__name__}: {e}")


def finish_brand(brand: str, completed: bool) -> None:
    """A brand run ended. Only a run that COMPLETED (returned its result) can resolve earlier brand-run failures: each
    active brand-run alert of this brand that was not reported again during this run is recovered. A run that crashed,
    timed out or was skipped resolves nothing - its later steps never ran."""
    try:
        recovered = []
        with _lock:
            seen = _seen_this_run.pop(brand, set())
            if completed:
                for key, state in list(_active.items()):
                    event = state["event"]
                    if event.brand == brand and event.exception_type in BRAND_RUN_TYPES and key not in seen:
                        recovered.append(_active.pop(key))
        for state in recovered:
            _send_recovery(state["event"], state)
    except Exception as e:
        logger.error(f"ALERT_INTERNAL_ERROR in finish_brand: {type(e).__name__}: {e}")


def _send_recovery(event: AlertEvent, state: Dict[str, Any]) -> None:
    logger.info(
        f"ALERT_RECOVERED type={event.exception_type} brand={event.brand or '-'} component={event.component} "
        f"since={state['since']} occurrences={state['count']}"
    )
    _enqueue(format_recovery(event, state))


# ---- Message formatting ----
def _header_lines(title: str) -> list:
    lines = [f"{title} — Orders Pipeline", ""]
    if _env_label():
        lines.append(f"Environment: {_env_label()}")
    return lines


def format_alert(event: AlertEvent) -> str:
    lines = _header_lines("🚨 CRITICAL" if event.severity != "fatal" else "🛑 FATAL")
    lines += [
        f"Pipeline: {event.pipeline}",
        f"Exception: {event.exception_type}",
        f"Brand: {event.brand or 'all'}",
        f"Component: {event.component}",
    ]
    if event.run_id:
        lines.append(f"Run: {event.run_id}")
    lines += ["", "Error:", event.error_message or "(no message)", "", "Detected:", event.detected_at]
    status = _STATUS_LINE.get(event.exception_type)
    if status:
        lines += ["", "Status:", status]
    return "\n".join(lines)


def format_recovery(event: AlertEvent, state: Dict[str, Any]) -> str:
    lines = _header_lines("✅ RECOVERED")
    lines += [
        f"Brand: {event.brand or 'all'}",
        f"Previous issue: {event.exception_type}",
        f"Component: {event.component}",
        f"Failing since: {state['since']} ({state['count']} occurrence(s))",
        "",
        "Recovered:",
        _now_str(),
    ]
    return "\n".join(lines)


# ---- Dispatcher ----
def _enqueue(text: str) -> None:
    global _disabled_logged
    if not _switch_on() or not _webhook_url():
        if not _disabled_logged:
            _disabled_logged = True
            logger.warning(
                "Slack alerts disabled (SLACK_ALERTS_SWITCH is off or SLACK_ALERTS_WEBHOOK_URL is not set); "
                "alerts are logged only"
            )
        return
    _ensure_worker()
    try:
        _queue.put_nowait(text)
    except queue.Full:
        logger.error("ALERT_QUEUE_FULL: Slack alert dropped (the Slack worker is behind or Slack is unreachable)")


def _ensure_worker() -> None:
    global _worker
    with _lock:
        if _worker is not None and _worker.is_alive():
            return
        _worker = threading.Thread(target=_worker_loop, name="slack-alerts", daemon=True)
        _worker.start()


def _worker_loop() -> None:
    while True:
        text = _queue.get()
        try:
            send_to_slack(text)
        finally:
            _queue.task_done()


def send_to_slack(text: str) -> bool:
    """One POST to the webhook. Returns True on success; logs and returns False on any failure, never raises."""
    url = _webhook_url()
    if not url or not _switch_on():
        return False
    try:
        resp = requests.post(url, json={"text": text}, timeout=SLACK_TIMEOUT_S)
        if 200 <= resp.status_code < 300:
            return True
        logger.error(f"ALERT_SLACK_FAILED status={resp.status_code}")
    except Exception as e:  # never log the URL: it is a secret
        logger.error(f"ALERT_SLACK_FAILED error={type(e).__name__}")
    return False


def _reset_for_tests() -> None:
    global _disabled_logged, _queue
    with _lock:
        _active.clear()
        _seen_this_run.clear()
    _disabled_logged = False
    _queue = queue.Queue(maxsize=QUEUE_MAXSIZE)
