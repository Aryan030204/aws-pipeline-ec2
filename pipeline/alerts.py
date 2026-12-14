"""
Critical operational alerts for the orders pipeline, delivered by email (Gmail SMTP or AWS SES) and to a Slack Incoming Webhook.

This is the ONLY module that knows about email or Slack. The rest of the pipeline calls:

    alerts.report(exception_type, component=..., error_message=..., brand=...)   # a critical failure was detected
    alerts.recover(exception_type, brand, component)                             # that exact failure is resolved
    alerts.begin_brand(brand) / alerts.finish_brand(brand, completed)            # per-brand-run recovery bookkeeping

Guarantees:
  * best effort only: no function here ever raises into the caller, and report() never waits on the network
    (delivery happens on one daemon thread fed by a bounded queue; a full queue drops the alert, logged);
  * two independent channels per alert, in order: email first, then Slack. Neither is a fallback for the
    other: a failure of one is logged and the other is still attempted; delivery results never change alert state;
  * deduplicated: a failure is sent once while it stays unresolved (dedup key = type + brand + component), repeats
    only increase a counter; when it is resolved a single RECOVERED message is sent;
  * in-memory state only: a process restart forgets active alerts (accepted for V1).

Separate from the business alerts that go through QStash (ALERTS_WEBHOOK_URL): this module never touches them.
"""

import logging
import os
import queue
import smtplib
import ssl
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from email.message import EmailMessage
from email.utils import make_msgid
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
EMAIL_SUBJECT_TAG = "ORDERS-PIPELINE"  # every alert email subject starts with [ORDERS-PIPELINE]
# Log context in alert emails: the last LOG_CONTEXT_LINES log records of the failing thread up to the alert, plus the
# LOG_LINES_AFTER records it logs right after (the worker waits up to LOG_AFTER_WAIT_S for them before emailing).
LOG_CONTEXT_LINES = 50
LOG_LINES_AFTER = 2
LOG_AFTER_WAIT_S = 3.0
LOG_TAIL_MAXLEN = 3000  # records kept in memory, all threads together
LOG_CONTEXT_MAX_CHARS = 20000  # keeps a long traceback from bloating the email (the newest part is kept)
# SES client socket timeouts and total attempts. They bound each connect/read, not the wall-clock time of one send
# (DNS, the first credential lookup and retry backoff come on top): the worker is best effort, the pipeline never waits.
EMAIL_CONNECT_TIMEOUT_S = 5
EMAIL_READ_TIMEOUT_S = 5
EMAIL_MAX_ATTEMPTS = 2
# Gmail SMTP, used instead of SES when GMAIL_APP_PASS is set
GMAIL_SMTP_HOST = "smtp.gmail.com"
GMAIL_SMTP_PORT = 587
SMTP_TIMEOUT_S = 10


# ---- Configuration (read when used, so it can be changed/patched without a reload) ----
def _webhook_url() -> str:
    return os.environ.get("SLACK_ALERTS_WEBHOOK_URL", "").strip()


def _switch_on() -> bool:
    return os.environ.get("SLACK_ALERTS_SWITCH", "true").strip().lower() == "true"


def _email_switch_on() -> bool:
    return os.environ.get("EMAIL_ALERTS_SWITCH", "true").strip().lower() == "true"


def _email_to() -> list:
    return [a.strip() for a in os.environ.get("ALERT_EMAIL_TO", "").split(",") if a.strip()]


def _email_from() -> str:
    return os.environ.get("ALERT_EMAIL_FROM", "").strip()


def _gmail_app_password() -> str:
    # Google shows app passwords in groups of four; the spaces are not part of the password.
    return "".join(os.environ.get("GMAIL_APP_PASS", "").split())


def _slack_enabled() -> bool:
    return _switch_on() and bool(_webhook_url())


def _email_enabled() -> bool:
    return _email_switch_on() and bool(_email_to()) and bool(_email_from())


def _aws_region() -> Optional[str]:
    return (os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "").strip() or None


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


@dataclass
class Notification:
    """One queued delivery: the canonical event (source of truth for every channel) plus its Slack rendering."""

    event: AlertEvent
    slack_text: str
    recovered: bool = False
    state: Optional[Dict[str, Any]] = None  # recovery only: {"since", "count"}
    # Where the log context for this alert is: the log position when it was reported, and the threads whose lines
    # belong to it (the reporting thread, plus the brand's own thread when the orchestrator reports for it).
    log_seq: Optional[int] = None
    log_threads: tuple = ()
    created: float = 0.0


class _LogTail(logging.Handler):
    """Keeps the most recent log records in memory (with their thread), for the log context of alert emails."""

    def __init__(self, maxlen: int = LOG_TAIL_MAXLEN):
        super().__init__(level=logging.INFO)
        self.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S"))
        self._records: deque = deque(maxlen=maxlen)  # (seq, thread name, formatted line)
        self._seq = 0
        self._lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if str(record.msg).startswith("ALERT_"):  # the alert layer's own lines are not context
                return
            line = self.format(record)
            with self._lock:
                self._seq += 1
                self._records.append((self._seq, record.threadName, line))
        except Exception:
            pass  # never break logging

    def position(self) -> int:
        with self._lock:
            return self._seq

    def lines(self, threads, upto: int, before: int = LOG_CONTEXT_LINES, after: int = LOG_LINES_AFTER) -> list:
        """The last `before` lines of `threads` up to position `upto`, then the next `after` lines of those threads."""
        with self._lock:
            records = [r for r in self._records if r[1] in threads]
        older = [line for seq, _t, line in records if seq <= upto][-before:] if before > 0 else []
        newer = [line for seq, _t, line in records if seq > upto][:after]
        return older + newer

    def count_after(self, threads, upto: int) -> int:
        with self._lock:
            return sum(1 for seq, thread, _l in self._records if seq > upto and thread in threads)


_log_tail = _LogTail()
logging.getLogger().addHandler(_log_tail)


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
_ses = None  # cached SES client, created on first email (see _ses_client)
_ses_lock = threading.Lock()


def report(
    exception_type: str,
    *,
    component: str,
    error_message: Any = "",
    brand: Optional[str] = None,
    run_id: Optional[str] = None,
    severity: str = "critical",
    log_thread: Optional[str] = None,
) -> None:
    """Records a critical failure and, the first time it is seen while unresolved, queues an alert (email + Slack).
    Never raises, never blocks. `log_thread`: another thread whose log lines belong to this alert (the brand's thread,
    when the orchestrator reports a brand's crash or timeout); the reporting thread's lines are always included."""
    try:
        log_seq = _log_tail.position()
        log_threads = tuple({threading.current_thread().name, *([log_thread] if log_thread else [])})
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
        _enqueue(
            Notification(
                event=event,
                slack_text=format_alert(event),
                log_seq=log_seq,
                log_threads=log_threads,
                created=time.monotonic(),
            )
        )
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
    _enqueue(
        Notification(
            event=event,
            slack_text=format_recovery(event, state),
            recovered=True,
            state={"since": state["since"], "count": state["count"]},
        )
    )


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


def format_email(item: Notification) -> tuple:
    """(subject, plain-text body) for one notification, built only from its event (and recovery state)."""
    event = item.event
    label = _env_label()
    tag = f"[{EMAIL_SUBJECT_TAG}] "
    brand = event.brand or "ALL BRANDS"
    if item.recovered:
        subject = f"✅ {tag}{event.exception_type} RECOVERED — {brand}"
    else:
        subject = f"{'🛑' if event.severity == 'fatal' else '🚨'} {tag}{event.exception_type} — {brand}"

    lines = [f"Alert type: {event.exception_type}" + (" (RECOVERED)" if item.recovered else "")]
    if label:
        lines.append(f"Environment: {label}")
    lines += [f"Brand: {event.brand or 'all'}", f"Component: {event.component}", f"Pipeline: {event.pipeline}"]
    if event.run_id:
        lines.append(f"Run: {event.run_id}")
    if item.recovered:
        state = item.state or {}
        if state.get("since"):
            lines.append(f"Failing since: {state['since']} ({state.get('count', 1)} occurrence(s))")
        lines += [f"Recovered: {_now_str()}", "", "Last error before recovery:", event.error_message or "(no message)"]
    else:
        lines += [f"Detected: {event.detected_at}", "", "Error:", event.error_message or "(no message)"]
        status = _STATUS_LINE.get(event.exception_type)
        if status:
            lines += ["", f"Status: {status}"]
        context = log_context(item)
        if context:
            lines += ["", f"Recent log ({len(context)} line(s) up to the error, and the lines right after it):", ""]
            lines += context
    return subject, "\n".join(lines)


def log_context(item: Notification) -> list:
    """The log lines for this alert (see Notification.log_seq), the oldest dropped if they exceed the size limit."""
    if item.log_seq is None or not item.log_threads:
        return []
    lines = _log_tail.lines(set(item.log_threads), item.log_seq)
    while lines and sum(len(line) + 1 for line in lines) > LOG_CONTEXT_MAX_CHARS:
        if len(lines) == 1:
            lines = ["..." + lines[0][-LOG_CONTEXT_MAX_CHARS:]]
            break
        lines = lines[1:]
    return lines


# ---- Dispatcher ----
def _enqueue(item: Notification) -> None:
    global _disabled_logged
    if not _slack_enabled() and not _email_enabled():
        if not _disabled_logged:
            _disabled_logged = True
            logger.warning(
                "Critical alert delivery disabled (no channel configured: Slack needs SLACK_ALERTS_SWITCH + "
                "SLACK_ALERTS_WEBHOOK_URL, email needs EMAIL_ALERTS_SWITCH + ALERT_EMAIL_TO + ALERT_EMAIL_FROM); "
                "alerts are logged only"
            )
        return
    _ensure_worker()
    try:
        _queue.put_nowait(item)
    except queue.Full:
        logger.error("ALERT_QUEUE_FULL: alert dropped (the alert worker is behind, or email/Slack is unreachable)")


def _ensure_worker() -> None:
    global _worker
    with _lock:
        if _worker is not None and _worker.is_alive():
            return
        _worker = threading.Thread(target=_worker_loop, name="critical-alerts", daemon=True)
        _worker.start()


def _worker_loop() -> None:
    while True:
        item = _queue.get()
        try:
            _deliver(item)
        except Exception as e:  # never let one bad item stop the worker
            logger.error(f"ALERT_INTERNAL_ERROR in alert worker: {type(e).__name__}: {e}")
        finally:
            _queue.task_done()


def _deliver(item: Notification) -> None:
    """Email first, then Slack. Each channel is attempted on its own; one failing never skips the other."""
    if _email_enabled():
        try:
            _wait_for_lines_after(item)
            send_email(item)
        except Exception as e:  # send_email already never raises; belt and braces
            logger.error(f"ALERT_EMAIL_FAILED error={type(e).__name__}")
    if _slack_enabled():
        try:
            send_to_slack(item.slack_text)
        except Exception as e:
            logger.error(f"ALERT_SLACK_FAILED error={type(e).__name__}")


def _wait_for_lines_after(item: Notification) -> None:
    """Gives the failing thread a moment to log the lines that follow the error (up to LOG_AFTER_WAIT_S after the
    alert was reported). Runs on the alert worker only, never on the pipeline."""
    if item.recovered or item.log_seq is None or not item.log_threads:
        return
    threads = set(item.log_threads)
    while time.monotonic() - item.created < LOG_AFTER_WAIT_S:
        if _log_tail.count_after(threads, item.log_seq) >= LOG_LINES_AFTER:
            return
        time.sleep(0.1)


def _ses_client():
    """The SES client, created once. Credentials come from the default AWS chain (on EC2: the instance role); the
    region from AWS_REGION / AWS_DEFAULT_REGION. boto3 is imported here, so importing this module never needs it."""
    global _ses
    with _ses_lock:
        if _ses is None:
            import boto3
            from botocore.config import Config

            _ses = boto3.client(
                "ses",
                region_name=_aws_region(),
                config=Config(
                    connect_timeout=EMAIL_CONNECT_TIMEOUT_S,
                    read_timeout=EMAIL_READ_TIMEOUT_S,
                    retries={"max_attempts": EMAIL_MAX_ATTEMPTS, "mode": "standard"},
                ),
            )
        return _ses


def _send_via_ses(subject: str, body: str) -> str:
    resp = _ses_client().send_email(
        Source=_email_from(),
        Destination={"ToAddresses": _email_to()},
        Message={
            "Subject": {"Data": subject, "Charset": "UTF-8"},
            "Body": {"Text": {"Data": body, "Charset": "UTF-8"}},
        },
    )
    return (resp or {}).get("MessageId", "-")


def _send_via_gmail(subject: str, body: str, password: str) -> str:
    """One message over Gmail SMTP with STARTTLS, logged in as ALERT_EMAIL_FROM with its app password."""
    sender = _email_from()
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = ", ".join(_email_to())
    msg["Message-ID"] = make_msgid(domain=sender.rpartition("@")[2] or None)
    msg.set_content(body)
    with smtplib.SMTP(GMAIL_SMTP_HOST, GMAIL_SMTP_PORT, timeout=SMTP_TIMEOUT_S) as server:
        server.starttls(context=ssl.create_default_context())
        server.login(sender, password)
        refused = server.send_message(msg)
    if refused:  # some recipients were accepted and some not; the addresses are not logged
        logger.error(f"ALERT_EMAIL_PARTIAL refused_recipients={len(refused)}")
    return msg["Message-ID"]


def send_email(item: Notification) -> bool:
    """One send for this notification: Gmail SMTP when GMAIL_APP_PASS is set, else SES. A failed Gmail send does not
    fall back to SES. Returns True on success; logs and returns False on any failure, never raises. Recipients and
    credentials are never logged."""
    if not _email_enabled():
        return False
    password = _gmail_app_password()
    via = "gmail_smtp" if password else "ses"
    try:
        subject, body = format_email(item)
        message_id = _send_via_gmail(subject, body, password) if password else _send_via_ses(subject, body)
        logger.info(f"ALERT_EMAIL_SENT message_id={message_id} via={via}")
        return True
    except Exception as e:
        code = ""
        try:
            code = (getattr(e, "response", None) or {}).get("Error", {}).get("Code", "") or getattr(e, "smtp_code", "")
        except Exception:
            pass
        logger.error(f"ALERT_EMAIL_FAILED error={type(e).__name__} via={via}" + (f" code={code}" if code else ""))
    return False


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
    global _disabled_logged, _queue, _ses
    with _lock:
        _active.clear()
        _seen_this_run.clear()
    _disabled_logged = False
    _queue = queue.Queue(maxsize=QUEUE_MAXSIZE)
    with _ses_lock:
        _ses = None
