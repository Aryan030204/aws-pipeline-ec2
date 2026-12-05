"""
Database connection management: connection/cursor context managers with
retry + SSL-fallback, connection metrics, TLS/CA bundle resolution,
graceful shutdown (atexit/signal), bulk-executemany chunking, timing
context manager, and the generic pipeline_metadata key/value table CRUD
reused by several summary/watermark features.
"""

import atexit
import os
import queue
import random
import signal
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import mysql.connector
import requests

from pipeline.session_utils import autocommit_session  # noqa: F401  (re-exported)

from pipeline.state import (
    IST,
    logger,
    brand_db_configs,
    sqlalchemy_engines,
    mysql_connector_pools,
    http_session,
    _db_metrics_lock,
    _db_shutdown_lock,
    _db_context,
    _db_connection_metrics,
)

DB_RETRY_ATTEMPTS = int(os.environ.get("DB_RETRY_ATTEMPTS", "3"))
DB_RETRY_BASE_DELAY_S = float(os.environ.get("DB_RETRY_BASE_DELAY_S", "0.5"))

_db_shutdown_done = False


def _metric_inc(name: str, amount: int = 1) -> None:
    with _db_metrics_lock:
        _db_connection_metrics[name] = _db_connection_metrics.get(name, 0) + amount
        if name == "active_connector_connections":
            _db_connection_metrics["peak_connector_connections"] = max(
                _db_connection_metrics["peak_connector_connections"],
                _db_connection_metrics["active_connector_connections"],
            )
        elif name == "active_sqlalchemy_connections":
            _db_connection_metrics["peak_sqlalchemy_connections"] = max(
                _db_connection_metrics["peak_sqlalchemy_connections"],
                _db_connection_metrics["active_sqlalchemy_connections"],
            )


def _metric_dec(name: str, amount: int = 1) -> None:
    with _db_metrics_lock:
        _db_connection_metrics[name] = max(
            0, _db_connection_metrics.get(name, 0) - amount
        )


def get_db_connection_metrics_snapshot() -> Dict[str, int]:
    with _db_metrics_lock:
        return dict(_db_connection_metrics)


def log_db_connection_metrics(prefix: str = "DB_CONNECTION_METRICS") -> None:
    metrics = get_db_connection_metrics_snapshot()
    logger.info(
        "%s active_connector=%s peak_connector=%s opened_total=%s failures_total=%s "
        "active_sqlalchemy=%s peak_sqlalchemy=%s",
        prefix,
        metrics["active_connector_connections"],
        metrics["peak_connector_connections"],
        metrics["connections_opened_total"],
        metrics["connection_failures_total"],
        metrics["active_sqlalchemy_connections"],
        metrics["peak_sqlalchemy_connections"],
    )

def close_all_database_resources() -> None:
    global _db_shutdown_done
    with _db_shutdown_lock:
        if _db_shutdown_done:
            return
        _db_shutdown_done = True

    log_db_connection_metrics("DB_CONNECTION_METRICS_SHUTDOWN_BEGIN")
    disposed = 0
    for brand_idx, engine in list(sqlalchemy_engines.items()):
        try:
            engine.dispose()
            disposed += 1
        except Exception as e:
            logger.warning(
                "Error disposing SQLAlchemy engine for brand_index=%s: %s",
                brand_idx,
                e,
            )

    sqlalchemy_engines.clear()

    drained = 0
    for brand_idx, pool in list(mysql_connector_pools.items()):
        try:
            while True:
                cnx = pool._free.get_nowait()
                try:
                    cnx.close()
                except Exception:
                    pass
                drained += 1
        except queue.Empty:
            pass
        except Exception as e:
            logger.warning(
                "Error draining connection pool for brand_index=%s: %s",
                brand_idx,
                e,
            )
    mysql_connector_pools.clear()

    brand_db_configs.clear()
    try:
        http_session.close()
    except Exception:
        pass

    logger.info(
        "Database resource shutdown complete: disposed_sqlalchemy_engines=%s "
        "drained_pooled_connections=%s",
        disposed,
        drained,
    )
    log_db_connection_metrics("DB_CONNECTION_METRICS_SHUTDOWN_COMPLETE")


def _handle_shutdown_signal(signum, frame) -> None:
    logger.info("Received shutdown signal %s", signum)
    close_all_database_resources()
    raise SystemExit(0)


atexit.register(close_all_database_resources)
if threading.current_thread() is threading.main_thread():
    signal.signal(signal.SIGTERM, _handle_shutdown_signal)
    signal.signal(signal.SIGINT, _handle_shutdown_signal)


def _ensure_ca_file_from_env() -> Optional[str]:
    """
    Returns a filesystem path to an RDS CA bundle.

    Priority:
      1) RDS_CA_PATH if it exists
      2) Download from RDS_CA_URL (or default global bundle) into /tmp and reuse
    """
    ca_path = os.environ.get("RDS_CA_PATH")
    if ca_path and Path(ca_path).exists():
        return ca_path

    # NEW: auto-download (Render-friendly; avoids huge env vars)
    ca_url = os.environ.get(
        "RDS_CA_URL",
        "https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem",
    )
    write_path = os.environ.get("RDS_CA_WRITE_PATH", "/tmp/rds-ca.pem")
    p = Path(write_path)

    try:
        if p.exists() and p.stat().st_size > 0:
            return str(p)

        p.parent.mkdir(parents=True, exist_ok=True)

        logger.info(f"⬇️ Downloading RDS CA bundle from {ca_url} → {write_path}")
        resp = requests.get(ca_url, timeout=30)
        resp.raise_for_status()

        # Basic sanity check
        if b"BEGIN CERTIFICATE" not in resp.content:
            raise RuntimeError(
                "Downloaded CA bundle does not look like a PEM certificate file."
            )

        p.write_bytes(resp.content)
        return str(p)

    except Exception as e:
        logger.error(f"❌ Failed to obtain RDS CA bundle: {e}")
        return None


def _sqlalchemy_connect_args_for_tls(
    mysql_connect_str: str, ca_path: Optional[str]
) -> dict:
    """
    Produce SQLAlchemy connect_args for common MySQL drivers.

    We do NOT change your SQLAlchemy URL logic; we only attach TLS options.
    """
    if not ca_path:
        # Still require TLS if you want by URL params; but we can't enforce verification without CA.
        return {}

    # Driver hints based on URL scheme
    # Examples:
    #   mysql+pymysql://...
    #   mysql+mysqlconnector://...
    #   mysql+mysqldb://...
    s = (mysql_connect_str or "").lower()

    if "mysql+mysqlconnector" in s:
        return {
            "ssl_ca": ca_path,
            "ssl_verify_cert": True,
            "ssl_verify_identity": False,
        }

    # Default: PyMySQL / mysqlclient
    return {"ssl": {"ca": ca_path}}


def _is_ssl_connection_error(exc: BaseException) -> bool:
    err_msg = str(exc).lower()
    return "ssl" in err_msg or "certificate verify failed" in err_msg


@contextmanager
def timed(label: str):
    t0 = time.perf_counter()
    try:
        yield
    finally:
        dt = time.perf_counter() - t0
        logger.info(f"⏱️ {label} took {dt:.2f}s")


# Chunk size for bulk INSERT ... ON DUPLICATE KEY UPDATE and plain bulk inserts.
# One executemany over a huge list becomes one transaction + one redo-log blob,
# which holds row locks for the entire duration and pushes EBS hard. Keeping
# chunks in the low thousands gives MySQL room to flush between commits.
EXECUTEMANY_CHUNK_SIZE = int(os.environ.get("EXECUTEMANY_CHUNK_SIZE", "1000"))


def executemany_chunked(
    cursor,
    connection,
    sql: str,
    rows: List[Tuple],
    chunk_size: int = EXECUTEMANY_CHUNK_SIZE,
    commit_between_chunks: bool = True,
) -> int:
    """Run executemany in bounded chunks. Commits between chunks by default so
    a single slow chunk does not hold locks across the whole batch.

    Returns total row count passed in (mysql-connector's rowcount sums affected
    rows across chunks in a way that isn't portable, so we return len(rows)).
    """
    if not rows:
        return 0
    total = len(rows)
    for i in range(0, total, chunk_size):
        cursor.executemany(sql, rows[i : i + chunk_size])
        if commit_between_chunks:
            connection.commit()
    if not commit_between_chunks:
        connection.commit()
    return total


def _connector_config_without_ssl(config: Dict[str, Any]) -> Dict[str, Any]:
    clean = dict(config)
    clean.pop("ssl_ca", None)
    clean.pop("ssl_verify_cert", None)
    clean.pop("ssl_verify_identity", None)
    return clean


def _connection_is_in_step(cnx) -> bool:
    """Health check for a pooled connection before it is handed out again.

    A ping is not enough: when a connection is out of step with the server (a reply is still waiting on the socket
    while the connector's flags say the connection is clean), the ping reads that stale OK reply and passes, and every
    later statement then reads the previous statement's reply ("Unread result found" a few statements later). A real
    SELECT 1 whose answer is checked catches that: an out-of-step connection returns the wrong reply."""
    cursor = None
    try:
        if cnx.unread_result or cnx.have_next_result:
            return False
        cursor = cnx.cursor()
        cursor.execute("SELECT 1")
        rows = cursor.fetchall()
        return rows == [(1,)] and not cnx.unread_result and not cnx.have_next_result
    except Exception:
        return False
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass


class BrandConnectionPool:
    """
    A small, lazy per-brand connection pool - deliberately NOT
    mysql.connector.pooling.MySQLConnectionPool. That built-in eagerly opens
    every one of its pool_size connections inside __init__ (confirmed by
    reading its source - `while cnt < self._pool_size: self.add_connection()`
    runs unconditionally whenever kwargs are given), which would make brand
    config setup block on DB reachability - a real regression, since several
    standalone workers (e.g. workers/intent_events_worker.py) call
    initialize_brand_configs() on every scheduled run, not just once at
    startup, and each call would re-open pool_size fresh connections while
    leaking whatever the previous pool had already opened (mysql-connector's
    pool has no dispose()/close-all to tear the old one down with first).

    This pool instead opens a connection lazily, on first real demand,
    exactly like the pre-pooling code already did - a brand's pool object is
    cheap to create (and safe to recreate on every initialize_brand_configs()
    call) since it holds no connections until something actually asks for
    one. Once a connection exists, get_connection()/release() reuse it.
    """

    def __init__(self, config: Dict[str, Any], max_size: int):
        self._config = dict(config)
        self._max_size = max(1, max_size)
        self._free: "queue.LifoQueue" = queue.LifoQueue(maxsize=self._max_size)

    def get_connection(self) -> Tuple[Any, bool]:
        """Returns (raw_mysql_connector_connection, was_reused)."""
        while True:
            try:
                cnx = self._free.get_nowait()
            except queue.Empty:
                return mysql.connector.connect(**self._config), False
            if _connection_is_in_step(cnx):
                return cnx, True
            try:
                cnx.close()
            except Exception:
                pass
            # Stale or out-of-step connection discarded - loop to try the next
            # free one, or fall through to opening a fresh connection.

    def release(self, cnx) -> None:
        # A connection with an unread result would make the next borrower's first statement fail with
        # "Unread result found": drain it, or drop the connection if that fails.
        try:
            if cnx.unread_result:
                cnx.consume_results()
        except Exception:
            try:
                cnx.close()
            except Exception:
                pass
            return
        try:
            if cnx.in_transaction:
                cnx.rollback()
        except Exception:
            pass
        try:
            self._free.put_nowait(cnx)
        except queue.Full:
            try:
                cnx.close()
            except Exception:
                pass


class _PooledConnectionHandle:
    """
    Thin proxy around a raw mysql.connector connection so existing code's
    `cnx.close()` (get_db_connection's finally block, unchanged) returns the
    connection to its BrandConnectionPool instead of truly closing the
    socket - every other attribute/method (cursor(), commit(), rollback(),
    in_transaction, ping(), ...) passes straight through to the real
    connection via __getattr__, so no other call site needs to know this
    proxy exists.
    """

    def __init__(self, cnx, pool: BrandConnectionPool):
        object.__setattr__(self, "_cnx", cnx)
        object.__setattr__(self, "_pool", pool)
        object.__setattr__(self, "_released", False)

    def __getattr__(self, name):
        return getattr(object.__getattribute__(self, "_cnx"), name)

    def __setattr__(self, name, value):
        setattr(object.__getattribute__(self, "_cnx"), name, value)

    def discard(self) -> None:
        """Truly close the connection instead of returning it to the pool: used when the block that held it failed,
        because such a connection may be out of step with the server and would break the next run that borrows it."""
        if not object.__getattribute__(self, "_released"):
            object.__setattr__(self, "_released", True)
            try:
                object.__getattribute__(self, "_cnx").close()
            except Exception:
                pass

    def close(self) -> None:
        if not object.__getattribute__(self, "_released"):
            object.__setattr__(self, "_released", True)
            object.__getattribute__(self, "_pool").release(
                object.__getattribute__(self, "_cnx")
            )


def _open_mysql_connection_once(
    brand_index: int,
    brand_name: str,
    config: Dict[str, Any],
    use_pool: bool = True,
):
    """
    use_pool=True (the normal path): acquires from the brand's
    BrandConnectionPool (see aws_background.py's
    _create_mysql_connector_pool_for_brand) instead of always opening a
    brand-new physical connection. The pool hands back either a reused,
    already-open connection or (on a cold pool / all connections busy) opens
    one fresh - either way it's wrapped in _PooledConnectionHandle so the
    existing `finally: cnx.close()` in get_db_connection already does the
    right thing with no changes there. `config` is unused in this path (the
    pool already encapsulates it) but kept as a parameter for the
    use_pool=False path below.

    use_pool=False: used only by get_db_connection's SSL-fallback probe,
    which must try a *different* config (without ssl_ca) than whatever the
    brand's current pool was built with, before that pool gets rebuilt to
    match (aws_background._replace_mysql_connector_pool_for_brand) - so this
    one connection is opened directly, bypassing the pool.
    """
    cnx = None
    reused = False
    pool = None
    try:
        if use_pool:
            pool = mysql_connector_pools.get(brand_index)
            if pool is None:
                raise mysql.connector.Error(
                    f"No connection pool configured for brand {brand_index}"
                )
            raw_cnx, reused = pool.get_connection()
            cnx = _PooledConnectionHandle(raw_cnx, pool)
        else:
            cnx = mysql.connector.connect(**config)
        cnx.ping(reconnect=False, attempts=1, delay=0)
    except Exception:
        if cnx is not None:
            try:
                cnx.close()
            except Exception:
                pass
        raise

    _metric_inc("active_connector_connections")

    if reused:
        # Reused pooled connection: skip the "new connection" bookkeeping
        # below (connections_opened_total, the extra SELECT CONNECTION_ID()
        # round trip, and the OPENED log line) entirely - nothing new was
        # actually opened, so counting/logging it as such would be
        # misleading, and the round trip is pure overhead for a connection
        # that's about to be used for real work anyway.
        logger.debug(
            "DB_CONNECTION_REUSED brand=%s brand_index=%s pipeline=orders_etl "
            "job_id=%s thread=%s",
            brand_name,
            brand_index,
            getattr(_db_context, "job_id", None),
            threading.current_thread().name,
        )
        return cnx

    _metric_inc("connections_opened_total")

    connection_id = None
    try:
        cursor = cnx.cursor()
        try:
            cursor.execute("SELECT CONNECTION_ID()")
            row = cursor.fetchone()
            connection_id = row[0] if row else None
        finally:
            cursor.close()
        # Kept on the (raw) connection so a query this connection gives up on can be cancelled on the server.
        cnx._pipeline_connection_id = connection_id
    except Exception as e:
        logger.debug(
            "Could not fetch MySQL connection id for brand=%s brand_index=%s: %s",
            brand_name,
            brand_index,
            e,
        )

    logger.info(
        "DB_CONNECTION_OPENED connection_id=%s brand=%s brand_index=%s pipeline=orders_etl "
        "job_id=%s thread=%s",
        connection_id,
        brand_name,
        brand_index,
        getattr(_db_context, "job_id", None),
        threading.current_thread().name,
    )
    return cnx


def _acquire_connection(
    brand_index: int,
    attempts: int = DB_RETRY_ATTEMPTS,
    sleep_s: float = DB_RETRY_BASE_DELAY_S,
):
    """Opens (or takes from the brand's pool) one connection, with retries and the SSL fallback."""
    config = brand_db_configs.get(brand_index)
    if not config:
        raise ValueError(f"No database config for brand {brand_index}")

    brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")
    last_err: Optional[BaseException] = None
    cnx = None

    for attempt in range(1, max(1, attempts) + 1):
        try:
            cnx = _open_mysql_connection_once(brand_index, brand_name, config)
            break
        except mysql.connector.Error as e:
            last_err = e
            _metric_inc("connection_failures_total")
            if "ssl_ca" in config and _is_ssl_connection_error(e):
                logger.warning(
                    "DB_CONNECT_SSL_FAILED brand=%s brand_index=%s attempt=%s/%s; retrying without SSL",
                    brand_name,
                    brand_index,
                    attempt,
                    attempts,
                )
                fallback_config = _connector_config_without_ssl(config)
                try:
                    # use_pool=False: this probe connection must use the
                    # fallback (no-SSL) config, which differs from whatever
                    # the brand's pool was built with - opened directly,
                    # bypassing the pool. The pool itself gets rebuilt to
                    # match just below, so every connection after this one
                    # goes through the (now-matching) pool again.
                    cnx = _open_mysql_connection_once(
                        brand_index, brand_name, fallback_config, use_pool=False
                    )
                    brand_db_configs[brand_index] = fallback_config
                    # Lazy import: _replace_sqlalchemy_engine_for_brand stays in
                    # aws_background.py (brand_config_init category), which itself
                    # imports this module, so a top-level import here would be
                    # circular. By call time (actual pipeline execution) both
                    # modules are fully loaded.
                    import aws_background

                    aws_background._replace_sqlalchemy_engine_for_brand(
                        brand_index, brand_name, fallback_config
                    )
                    aws_background._replace_mysql_connector_pool_for_brand(
                        brand_index, brand_name, fallback_config
                    )
                    break
                except mysql.connector.Error as fallback_err:
                    last_err = fallback_err
                    _metric_inc("connection_failures_total")

            if attempt >= attempts:
                break

            delay = sleep_s * (2 ** (attempt - 1)) + random.uniform(0, sleep_s)
            logger.warning(
                "DB_CONNECT_RETRY brand=%s brand_index=%s attempt=%s/%s delay=%.2fs error=%s",
                brand_name,
                brand_index,
                attempt,
                attempts,
                delay,
                e,
            )
            log_db_connection_metrics("DB_CONNECTION_METRICS_RETRY")
            time.sleep(delay)

    if cnx is None:
        raise last_err or mysql.connector.Error(
            f"Failed opening database connection for brand {brand_index}"
        )
    return cnx


def _log_discarded(brand_name: str, brand_index: int, e: BaseException) -> None:
    logger.warning(
        "DB_CONNECTION_DISCARDED brand=%s brand_index=%s thread=%s error=%s: %s",
        brand_name,
        brand_index,
        threading.current_thread().name,
        type(e).__name__,
        e,
    )


# Client-side errors after which the statement may still be running on the server: a read timeout (3024) or the
# connection dropping mid-query (2013). Closing our socket does NOT stop it there.
_ABANDONED_QUERY_ERRNOS = {2013, 3024}


def _cancel_abandoned_query(cnx, brand_index: int, brand_name: str, e: BaseException) -> None:
    """After a read timeout, MySQL keeps executing the statement we stopped waiting for (e.g. the sales_summary
    INSERT ... SELECT), holding its locks and CPU. The next summary / run then waits behind it, times out too and
    leaves another one behind - so a single slow query snowballs into timeouts on every run. KILL QUERY it from a
    short-lived side connection."""
    if getattr(e, "errno", None) not in _ABANDONED_QUERY_ERRNOS:
        return
    try:
        connection_id = getattr(cnx, "_pipeline_connection_id", None)
    except Exception:
        connection_id = None
    config = brand_db_configs.get(brand_index)
    if not connection_id or not config:
        return
    killer = None
    try:
        side_config = dict(config)
        side_config.update(connection_timeout=10, read_timeout=15, write_timeout=15)
        side_config.pop("pool_name", None)
        side_config.pop("pool_size", None)
        killer = mysql.connector.connect(**side_config)
        cur = killer.cursor()
        try:
            cur.execute(f"KILL QUERY {int(connection_id)}")
        finally:
            cur.close()
        logger.warning(
            "DB_QUERY_CANCELLED brand=%s brand_index=%s connection_id=%s: stopped the statement still running on the "
            "server after the client gave up on it (%s)",
            brand_name,
            brand_index,
            connection_id,
            type(e).__name__,
        )
    except Exception as kill_err:
        # 1094 Unknown thread id = it already finished or the server dropped it: nothing to cancel.
        if getattr(kill_err, "errno", None) != 1094:
            logger.warning(
                "DB_QUERY_CANCEL_FAILED brand=%s brand_index=%s connection_id=%s error=%s",
                brand_name,
                brand_index,
                connection_id,
                kill_err,
            )
    finally:
        if killer is not None:
            try:
                killer.close()
            except Exception:
                pass


def _close_for_good(cnx, brand_name: str, brand_index: int, failed: bool, keep_in_pool: bool) -> None:
    """Ends one connection's life: back to the pool (keep_in_pool, clean block) or truly closed."""
    try:
        if not failed:
            try:
                if cnx.in_transaction:
                    cnx.rollback()
            except Exception:
                pass
        if isinstance(cnx, _PooledConnectionHandle) and (failed or not keep_in_pool):
            # Never hand a connection from a failed block back to the pool (see discard()); a brand run's
            # connections are never pooled either - they are dropped when the run ends.
            cnx.discard()
        else:
            cnx.close()
    finally:
        _metric_dec("active_connector_connections")
        logger.info(
            "DB_CONNECTION_CLOSED brand=%s brand_index=%s pipeline=orders_etl job_id=%s thread=%s",
            brand_name,
            brand_index,
            getattr(_db_context, "job_id", None),
            threading.current_thread().name,
        )


class _BrandRunConnection:
    """The ONE connection a brand run uses (see brand_run_connection). Opened when first needed, checked with a real
    SELECT 1 every time a block takes it (a connection the NLB dropped while the run waited on Shopify is replaced,
    not used), replaced after a failed block, and truly closed when the run ends."""

    def __init__(self, brand_index: int):
        self.brand_index = brand_index
        self.brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")
        self.cnx = None
        self.in_use = False

    def drop(self, failed: bool) -> None:
        cnx, self.cnx = self.cnx, None
        if cnx is not None:
            _close_for_good(cnx, self.brand_name, self.brand_index, failed=failed, keep_in_pool=False)

    def take(self, attempts: int, sleep_s: float):
        if self.cnx is not None and not _connection_is_in_step(self.cnx):
            logger.warning(
                "DB_CONNECTION_REPLACED brand=%s brand_index=%s thread=%s: the brand run's connection failed its "
                "health check (dropped while idle, or left out of step); opening a new one",
                self.brand_name,
                self.brand_index,
                threading.current_thread().name,
            )
            self.drop(failed=True)
        if self.cnx is None:
            self.cnx = _acquire_connection(self.brand_index, attempts, sleep_s)
        return self.cnx

    def tidy(self) -> None:
        """After a clean block: nothing left open for the next block (transaction, unread rows)."""
        cnx = self.cnx
        if cnx is None:
            return
        try:
            if cnx.in_transaction:
                cnx.rollback()
            if cnx.unread_result:
                cnx.consume_results()
        except Exception:
            self.drop(failed=True)


@contextmanager
def brand_run_connection(brand_index: int):
    """One DB connection per brand run: opened when the brand's turn comes (on first use), shared by every
    get_db_connection/get_db_cursor block of this brand in this thread, and dropped when the run ends - nothing is
    kept open between runs. The brand's SQLAlchemy pool is emptied at the end too, for the same reason."""
    previous = getattr(_db_context, "brand_run", None)
    run = _BrandRunConnection(brand_index)
    _db_context.brand_run = run
    try:
        yield run
    finally:
        _db_context.brand_run = previous
        run.drop(failed=False)
        engine = sqlalchemy_engines.get(brand_index)
        if engine is not None:
            try:
                engine.dispose()
            except Exception as e:
                logger.warning("Could not empty the SQLAlchemy pool for brand_index=%s: %s", brand_index, e)


def revive_connection(connection) -> None:
    """For code that holds one block open across a long external call (a Shopify fetch, a ShopifyQL query): call it
    right before the next database statement. A connection that is still fine is left alone; one the NLB dropped while
    idle is reconnected in place (same object, so the block's cursors keep working). A connection that is busy
    (unread rows / more results pending) is in use and therefore alive, so it is not touched."""
    if connection is None or not callable(getattr(connection, "reconnect", None)):
        return
    try:
        if getattr(connection, "unread_result", False) or getattr(connection, "have_next_result", False):
            return
    except Exception:
        return
    if _connection_is_in_step(connection):
        return
    logger.warning(
        "DB_CONNECTION_REVIVED thread=%s: the connection was dropped while waiting on an external call; reconnecting",
        threading.current_thread().name,
    )
    connection.reconnect(attempts=2, delay=1)


@contextmanager
def get_db_connection(
    brand_index: int,
    attempts: int = DB_RETRY_ATTEMPTS,
    sleep_s: float = DB_RETRY_BASE_DELAY_S,
):
    if brand_index not in brand_db_configs:
        raise ValueError(f"No database config for brand {brand_index}")
    brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")

    run = getattr(_db_context, "brand_run", None)
    in_brand_run = run is not None and run.brand_index == brand_index
    if in_brand_run and not run.in_use:
        # The outermost block of a brand run: use the run's one connection.
        cnx = run.take(attempts, sleep_s)
        run.in_use = True
        try:
            yield cnx
        except Exception as e:
            _log_discarded(brand_name, brand_index, e)
            _cancel_abandoned_query(cnx, brand_index, brand_name, e)
            run.drop(failed=True)
            raise
        else:
            run.tidy()
        finally:
            run.in_use = False
        return

    # Outside a brand run (preflight, workers, scripts): the pool, as before. A block nested inside a brand run's
    # block gets its own connection (two cursors on one connection is what raises "Unread result found"), closed at
    # the end of the block rather than pooled.
    cnx = _acquire_connection(brand_index, attempts, sleep_s)
    failed = False
    try:
        yield cnx
    except Exception as e:
        failed = True
        _log_discarded(brand_name, brand_index, e)
        _cancel_abandoned_query(cnx, brand_index, brand_name, e)
        try:
            if cnx.in_transaction:
                cnx.rollback()
        except Exception:
            pass
        raise
    finally:
        _close_for_good(cnx, brand_name, brand_index, failed=failed, keep_in_pool=not in_brand_run)


@contextmanager
def get_db_cursor(brand_index: int, dictionary=True):
    with get_db_connection(brand_index) as connection:
        cursor = connection.cursor(dictionary=dictionary)
        try:
            yield cursor, connection
        except Exception:
            try:
                if connection.in_transaction:
                    connection.rollback()
            except Exception:
                pass
            raise
        finally:
            try:
                cursor.close()
            except Exception:
                pass


# ---------------------------
# Session metadata helpers
# ---------------------------
def get_last_fetch_timestamp(cursor, default_minutes_ago=60):
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_metadata (
            key_name VARCHAR(50) PRIMARY KEY,
            key_value DATETIME
        );
    """
    )
    cursor.execute(
        "SELECT key_value FROM pipeline_metadata WHERE key_name = 'last_session_fetch_timestamp'"
    )
    result = cursor.fetchone()
    if result and (
        result[0] if not isinstance(result, dict) else result.get("key_value")
    ):
        val = result[0] if not isinstance(result, dict) else result.get("key_value")
        return val.replace(tzinfo=IST)
    return datetime.now(IST) - timedelta(minutes=default_minutes_ago)


def update_last_fetch_timestamp(cursor, connection, new_timestamp):
    cursor.execute(
        """
        INSERT INTO pipeline_metadata (key_name, key_value)
        VALUES ('last_session_fetch_timestamp', %s)
        ON DUPLICATE KEY UPDATE key_value = VALUES(key_value);
    """,
        (new_timestamp,),
    )
    connection.commit()


def ensure_pipeline_metadata_table(cursor, connection):
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_metadata (
            key_name VARCHAR(50) PRIMARY KEY,
            key_value DATETIME
        );
    """
    )
    if connection is not None:
        connection.commit()


def get_pipeline_metadata_timestamp(
    cursor,
    key_name: str,
    default: Optional[datetime] = None,
) -> Optional[datetime]:
    cursor.execute(
        "SELECT key_value FROM pipeline_metadata WHERE key_name = %s",
        (key_name,),
    )
    result = cursor.fetchone()
    if not result:
        return default

    val = result[0] if not isinstance(result, dict) else result.get("key_value")
    if not val:
        return default

    if isinstance(val, datetime):
        return val.replace(tzinfo=IST) if val.tzinfo is None else val.astimezone(IST)

    if isinstance(val, str):
        try:
            parsed = datetime.fromisoformat(val)
            return (
                parsed.replace(tzinfo=IST)
                if parsed.tzinfo is None
                else parsed.astimezone(IST)
            )
        except ValueError:
            return default

    return default


def update_pipeline_metadata_timestamp(cursor, connection, key_name: str, new_timestamp: datetime):
    ensure_pipeline_metadata_table(cursor, connection)
    cursor.execute(
        """
        INSERT INTO pipeline_metadata (key_name, key_value)
        VALUES (%s, %s)
        ON DUPLICATE KEY UPDATE key_value = VALUES(key_value);
    """,
        (key_name, new_timestamp),
    )
    connection.commit()
