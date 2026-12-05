"""
Per-brand run time limit (regular runs only; backfill runs have none).

Python cannot kill a thread, so the limit has two halves:
  * the orchestrator (pipeline/orchestration.py _execute_pipeline_run) stops WAITING for a brand once its time is up,
    marks it timed out and moves on, and sets the brand's cancel flag;
  * the brand thread calls check_deadline() between steps (and inside retry loops). Once the time is up or the flag
    is set it raises BrandRunTimeout, so the thread unwinds at its next step and releases its DB connection.

The deadline is thread-local: each brand runs in its own worker thread, and the asyncio order fetch runs its event
loop in that same thread, so check_deadline() works there too.
"""

import os
import threading
import time
from contextlib import contextmanager
from typing import Optional

DEFAULT_BRAND_RUN_TIMEOUT_S = 360


def brand_run_timeout_s() -> float:
    """BRAND_RUN_TIMEOUT_S (default 360 = 6 minutes). 0 or less disables the limit."""
    try:
        return float(os.environ.get("BRAND_RUN_TIMEOUT_S", DEFAULT_BRAND_RUN_TIMEOUT_S))
    except ValueError:
        return float(DEFAULT_BRAND_RUN_TIMEOUT_S)


class BrandRunTimeout(RuntimeError):
    """The brand's run went past its time limit (or the orchestrator cut it off)."""


class BrandRunControl:
    """Shared between the orchestrator and one brand thread."""

    def __init__(self, timeout_s: Optional[float]):
        self.timeout_s = timeout_s if timeout_s and timeout_s > 0 else None
        self.started_at: Optional[float] = None
        self.cancelled = threading.Event()

    def start(self) -> None:
        self.started_at = time.monotonic()

    def elapsed(self) -> float:
        return 0.0 if self.started_at is None else time.monotonic() - self.started_at

    def expired(self) -> bool:
        if self.cancelled.is_set():
            return True
        return self.timeout_s is not None and self.started_at is not None and self.elapsed() > self.timeout_s


_local = threading.local()


@contextmanager
def brand_run_scope(control: Optional[BrandRunControl]):
    """Installs `control` for the current thread (None = no limit) and starts its clock."""
    previous = getattr(_local, "control", None)
    if control is not None:
        control.start()
    _local.control = control
    try:
        yield control
    finally:
        _local.control = previous


def current_control() -> Optional[BrandRunControl]:
    return getattr(_local, "control", None)


def check_deadline(step: str = "") -> None:
    """Raises BrandRunTimeout when this thread's brand run is out of time. A no-op outside a limited run."""
    control = current_control()
    if control is not None and control.expired():
        where = f" before {step}" if step else ""
        raise BrandRunTimeout(
            f"brand run stopped{where}: time limit of {control.timeout_s:g}s reached ({control.elapsed():.0f}s elapsed)"
            if control.timeout_s is not None
            else f"brand run stopped{where}: cancelled"
        )
