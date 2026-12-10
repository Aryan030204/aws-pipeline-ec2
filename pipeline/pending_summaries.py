"""
Dates whose summaries still need a rebuild, kept in each brand's database (`pipeline_pending_summary_dates`).

The incremental watermark moves as soon as orders are loaded, so a summary rebuild that fails (or a brand run that is
cut off or crashes between loading orders and rebuilding) used to leave those dates stale for good: the next run's
"affected dates" only come from the orders IT fetches. Now:
  * every loaded order window records its affected dates here right away (add_pending),
  * the summary step rebuilds this run's dates plus the pending ones (take_pending),
  * afterwards the dates are deleted when every summary of that kind succeeded, or kept with attempts + 1 when one
    failed (settle). A date that keeps failing is dropped after PENDING_SUMMARY_MAX_ATTEMPTS, with an error log.

kind: 'standard' (every summary except RTO) or 'rto' (rto_summary, which is keyed on its own date set).
"""

import os
import threading
from typing import Iterable, List, Optional, Set

from pipeline import alerts
from pipeline.state import logger

KINDS = ("standard", "rto")

_ready: Set[int] = set()
_ready_lock = threading.Lock()


def _env_int(name: str, default: int) -> int:
    try:
        return max(1, int(os.environ.get(name, default)))
    except ValueError:
        return default


def max_dates_per_run() -> int:
    return _env_int("PENDING_SUMMARY_MAX_DATES", 60)


def max_attempts() -> int:
    return _env_int("PENDING_SUMMARY_MAX_ATTEMPTS", 10)


def _clean(dates: Iterable[str]) -> List[str]:
    return sorted({str(d) for d in dates if d})


def ensure_table(cursor, connection, brand_index: int) -> None:
    with _ready_lock:
        if brand_index in _ready:
            return
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_pending_summary_dates (
            summary_date VARCHAR(10) NOT NULL,
            kind ENUM('standard','rto') NOT NULL,
            first_seen DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            attempts INT NOT NULL DEFAULT 0,
            PRIMARY KEY (summary_date, kind)
        )
        """
    )
    connection.commit()
    with _ready_lock:
        _ready.add(brand_index)


def add_pending(cursor, connection, brand_index: int, dates: Iterable[str], kind: str) -> None:
    """Records dates whose summaries must be rebuilt (a date already pending keeps its attempts)."""
    rows = [(d, kind) for d in _clean(dates)]
    if not rows:
        return
    ensure_table(cursor, connection, brand_index)
    cursor.executemany(
        "INSERT INTO pipeline_pending_summary_dates (summary_date, kind) VALUES (%s, %s) "
        "ON DUPLICATE KEY UPDATE summary_date = summary_date",
        rows,
    )
    connection.commit()


def take_pending(cursor, connection, brand_index: int, kind: str) -> List[str]:
    """Pending dates of `kind`, oldest first, at most PENDING_SUMMARY_MAX_DATES."""
    ensure_table(cursor, connection, brand_index)
    cursor.execute(
        "SELECT summary_date FROM pipeline_pending_summary_dates WHERE kind = %s "
        "ORDER BY first_seen, summary_date LIMIT %s",
        (kind, max_dates_per_run()),
    )
    found = []
    for row in cursor.fetchall() or []:
        value = row.get("summary_date") if isinstance(row, dict) else row[0]
        if value:
            found.append(str(value))
    return found


def settle(
    cursor,
    connection,
    brand_index: int,
    dates: Iterable[str],
    kind: str,
    succeeded: bool,
    brand_name: str,
    failed_names: Optional[Iterable[str]] = None,
) -> None:
    """After the rebuild: forget the dates (success), or keep them with attempts + 1 (failure). Dates dropped after
    the last attempt raise a SUMMARY_DATES_DROPPED alert (`failed_names`: the summaries that failed this run)."""
    cleaned = _clean(dates)
    if not cleaned:
        return
    ensure_table(cursor, connection, brand_index)
    placeholders = ",".join(["%s"] * len(cleaned))
    if succeeded:
        cursor.execute(
            f"DELETE FROM pipeline_pending_summary_dates WHERE kind = %s AND summary_date IN ({placeholders})",
            (kind, *cleaned),
        )
        connection.commit()
        return

    cursor.executemany(
        "INSERT INTO pipeline_pending_summary_dates (summary_date, kind, attempts) VALUES (%s, %s, 1) "
        "ON DUPLICATE KEY UPDATE attempts = attempts + 1",
        [(d, kind) for d in cleaned],
    )
    cursor.execute(
        "SELECT summary_date FROM pipeline_pending_summary_dates WHERE kind = %s AND attempts >= %s",
        (kind, max_attempts()),
    )
    given_up = [str(r.get("summary_date") if isinstance(r, dict) else r[0]) for r in cursor.fetchall() or []]
    if given_up:
        logger.error(
            f"❌ [{brand_name}] {kind} summaries failed {max_attempts()} times for {len(given_up)} date(s) "
            f"({min(given_up)}..{max(given_up)}); no longer retrying them automatically - rebuild them by hand"
        )
        cursor.execute(
            "DELETE FROM pipeline_pending_summary_dates WHERE kind = %s AND attempts >= %s",
            (kind, max_attempts()),
        )
    connection.commit()
    if given_up:
        ordered = sorted(given_up)
        shown = ", ".join(ordered[:10]) + (f" (+{len(ordered) - 10} more)" if len(ordered) > 10 else "")
        names = ", ".join(n for n in (failed_names or []) if n) or "unknown"
        alerts.report(
            alerts.SUMMARY_DATES_DROPPED,
            brand=brand_name,
            component=f"summaries_{kind}",
            error_message=(
                f"{len(ordered)} {kind} summary date(s) failed {max_attempts()} attempts and are no longer retried: "
                f"{shown}. Failing summaries this run: {names}. Rebuild these dates by hand."
            ),
        )
