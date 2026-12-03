"""
Schema migration helpers: idempotent DDL to create/extend the summary
tables used by the pipeline. Each ensure_* function is safe to call
repeatedly (it either creates a table with IF NOT EXISTS, or checks
SHOW COLUMNS and ALTERs in only what's missing via _ensure_columns).
"""

import os
import threading
from typing import Optional

import mysql.connector
from sqlalchemy import text

from pipeline.state import logger, sqlalchemy_engines


# ---------------------------------------------------------------------------
# Run-once-per-process bookkeeping. The schema never changes while the process
# runs, yet every scheduled tick used to re-run ~24 SHOW COLUMNS (preflight) and
# ~21 CREATE TABLE IF NOT EXISTS + 5 SHOW COLUMNS + 3 failing ALTERs per brand
# (ensure_summary_tables, called from several places). Each is now done once per
# brand per process, and only remembered when it succeeded, so a failed attempt
# is retried on the next tick. A restart/redeploy re-checks everything.
# ---------------------------------------------------------------------------
_schema_lock = threading.Lock()
_preflight_done = set()
_summary_tables_done = set()
_ensure_failures = set()
_city_state_ready = set()  # (brand_name, table) verified to have `state`


def _note_ensure_failure(brand_index) -> None:
    with _schema_lock:
        _ensure_failures.add(brand_index)


def reset_schema_memo() -> None:
    """Forget what was already verified (tests, or to force a re-check without a restart)."""
    with _schema_lock:
        _preflight_done.clear()
        _summary_tables_done.clear()
        _ensure_failures.clear()
        _city_state_ready.clear()


def city_tables_have_state(cursor, brand_name: str, *tables: str) -> bool:
    """True when every listed city table has the `state` column (migrations/010). Writers call this and skip the write
    otherwise, because the old (date, city) primary key would silently merge states. Only a positive answer is
    remembered, so running the migration takes effect without a restart."""
    for table in tables:
        with _schema_lock:
            if (brand_name, table) in _city_state_ready:
                continue
        cursor.execute(f"SHOW COLUMNS FROM {table}")
        columns = {
            str(row.get("Field") if isinstance(row, dict) else row[0]).lower() for row in cursor.fetchall() or []
        }
        if "state" not in columns:
            logger.error(
                f"❌ [{brand_name}] {table} has no `state` column: run migrations/010_add_state_to_city_tables.sql "
                "on this database. City-wise data is NOT being written until then."
            )
            return False
        with _schema_lock:
            _city_state_ready.add((brand_name, table))
    return True


def _ensure_columns(brand_index: int, table_name: str, column_defs: dict) -> None:
    """
    Idempotent schema migration used by every ensure_* function below:
    checks SHOW COLUMNS FROM {table_name} first and ALTERs in only the
    columns from column_defs that are actually missing.

    This replaces the older pattern of blindly firing ALTER TABLE and
    swallowing every exception except "Duplicate column name" - that
    pattern silently ate real failures (lock timeouts, missing tables,
    permissions, etc.) with zero logging, so a migration could fail and the
    pipeline would look healthy right up until a later INSERT hit an
    "Unknown column" error with no clue why. Any failure here - the
    existence check itself, or an individual ALTER - is now logged instead
    of swallowed.
    """
    engine = sqlalchemy_engines.get(brand_index)
    if not engine:
        return
    brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")

    try:
        with engine.connect() as conn:
            existing = {
                row[0] for row in conn.execute(text(f"SHOW COLUMNS FROM {table_name}"))
            }
            for col, definition in column_defs.items():
                if col in existing:
                    continue
                try:
                    conn.execute(
                        text(f"ALTER TABLE {table_name} ADD COLUMN {col} {definition}")
                    )
                    conn.commit()
                    logger.info(
                        f"✅ Added missing column {table_name}.{col} for {brand_name}"
                    )
                except Exception as e:
                    if "Duplicate column name" not in str(e):
                        _note_ensure_failure(brand_index)
                        logger.warning(
                            f"⚠️ Failed to add column {table_name}.{col} for {brand_name}: {e}"
                        )
    except Exception as e:
        _note_ensure_failure(brand_index)
        logger.warning(
            f"⚠️ Column-existence check failed for {table_name} ({brand_name}): {e}"
        )


def ensure_user_agent_column(brand_index: int, table_name: str):
    """
    Ensure user_agent column exists in the specific table.
    Run this in a separate transaction BEFORE opening long-lived cursors to avoid metadata locks.
    """
    _ensure_columns(brand_index, table_name, {"user_agent": "TEXT"})


def ensure_landing_page_columns(brand_index: int, table_name: str):
    """
    Ensure landing_site (raw Shopify value) and landing_page_path (normalized
    path: landing_site, else full_url) exist, for collection/PLP CVR.
    """
    _ensure_columns(
        brand_index,
        table_name,
        {"landing_site": "TEXT", "landing_page_path": "VARCHAR(500)"},
    )


def ensure_customer_tag_column(brand_index: int, table_name: str):
    """
    Ensure customer_tag exists in the specific table.
    """
    _ensure_columns(brand_index, table_name, {"customer_tag": "TEXT"})


def ensure_bundle_property_columns(brand_index: int, table_name: str):
    """
    Ensure line_item_properties_json exists in the specific table so bundle
    rollups can be rebuilt directly from shopify_orders rows.
    """
    _ensure_columns(
        brand_index, table_name, {"line_item_properties_json": "TEXT"}
    )


def ensure_device_summary_columns(brand_index: int, table_name: str):
    """
    Ensure device-wise session and ATC columns exist in the specific table.
    """
    _ensure_columns(
        brand_index,
        table_name,
        {
            "desktop_sessions": "INT DEFAULT 0",
            "desktop_atc_sessions": "INT DEFAULT 0",
            "mobile_sessions": "INT DEFAULT 0",
            "mobile_atc_sessions": "INT DEFAULT 0",
            "tablet_sessions": "INT DEFAULT 0",
            "tablet_atc_sessions": "INT DEFAULT 0",
            "other_sessions": "INT DEFAULT 0",
            "other_atc_sessions": "INT DEFAULT 0",
        },
    )


def ensure_utm_names_column(brand_index: int, table_name: str = "overall_utm_summary"):
    """
    Ensure 'utm_names' JSON column exists in existing table.
    """
    _ensure_columns(brand_index, table_name, {"utm_names": "JSON"})


def ensure_ci_events_column(
    brand_index: int, table_name: str = "hourly_sessions_summary_shopify"
):
    """
    Ensure ci_events exists in the specific table.
    """
    _ensure_columns(brand_index, table_name, {"ci_events": "INT DEFAULT 0"})


def ensure_buy_now_events_column(
    brand_index: int, table_name: str = "hourly_sessions_summary_shopify"
):
    """
    Ensure buy_now_events exists in the specific table.
    """
    _ensure_columns(brand_index, table_name, {"buy_now_events": "INT DEFAULT 0"})


def ensure_overall_summary_event_columns(brand_index: int) -> None:
    """
    Ensure ci_events and buy_now_events exist in overall_summary.
    """
    _ensure_columns(
        brand_index,
        "overall_summary",
        {"ci_events": "INT DEFAULT 0", "buy_now_events": "INT DEFAULT 0"},
    )


def ensure_citywise_gross_revenue_column(brand_index: int) -> None:
    """gross_revenue (line price x quantity, before discounts) on the two city summaries. An ADD COLUMN with no key
    change (instant on MySQL 8), so it is applied automatically; existing rows read 0 until their dates are rebuilt."""
    for table in ("daily_citywise_summary", "hourly_citywise_summary"):
        _ensure_columns(
            brand_index, table, {"gross_revenue": "DECIMAL(12,2) NOT NULL DEFAULT 0 AFTER total_revenue"}
        )


def ensure_hour_wise_ppcod_column(brand_index: int) -> None:
    """
    Ensure number_of_ppcod_orders exists in hour_wise_sales. PPCOD
    (Gokwik "Prepaid Partial COD") orders are excluded from BOTH
    number_of_prepaid_orders and number_of_cod_orders today, so this is a
    genuinely new bucket, not a split out of an existing one.
    """
    _ensure_columns(
        brand_index, "hour_wise_sales", {"number_of_ppcod_orders": "INT DEFAULT 0"}
    )


def ensure_hour_wise_payment_sales_columns(brand_index: int) -> None:
    """
    Ensure cod_sales, prepaid_sales, partially_prepaid_sales exist in
    hour_wise_sales - the sales-amount counterparts of the existing
    number_of_cod_orders/number_of_prepaid_orders/number_of_ppcod_orders
    order-count columns.
    """
    _ensure_columns(
        brand_index,
        "hour_wise_sales",
        {
            "cod_sales": "DECIMAL(12,2) DEFAULT 0",
            "prepaid_sales": "DECIMAL(12,2) DEFAULT 0",
            "partially_prepaid_sales": "DECIMAL(12,2) DEFAULT 0",
        },
    )


def ensure_overall_summary_payment_sales_columns(brand_index: int) -> None:
    """
    Ensure cod_sales, prepaid_sales, partially_prepaid_sales exist in
    overall_summary - the sales-amount counterparts of the existing
    cod_orders/prepaid_orders/partially_paid_orders order-count columns.
    """
    _ensure_columns(
        brand_index,
        "overall_summary",
        {
            "cod_sales": "DECIMAL(12,2) DEFAULT 0",
            "prepaid_sales": "DECIMAL(12,2) DEFAULT 0",
            "partially_prepaid_sales": "DECIMAL(12,2) DEFAULT 0",
        },
    )


_PAYMENT_MODE_ENUM_TABLES = (
    "dashboard_order_discount_fact",
    "dashboard_discount_payment_daily",
    "dashboard_discount_payment_hourly",
)
_PAYMENT_MODE_ENUM_SQL = "ENUM('prepaid','cod','partially_paid','unmapped') NOT NULL"


def ensure_payment_unmapped_columns(brand_index: int) -> None:
    """
    Add the "unmapped" payment bucket (orders with no payment gateway name)
    next to the existing cod/prepaid/ppcod columns on every summary table
    that carries that breakdown.
    """
    for table_name, columns in {
        "order_summary": {
            "unmapped_orders": "INT DEFAULT 0",
            "overall_unmapped_orders": "INT DEFAULT 0",
            "rto_unmapped_orders_returned": "INT DEFAULT 0",
            "overall_unmapped_sales": "DECIMAL(12,2) DEFAULT 0",
        },
        "hour_wise_sales": {
            "number_of_unmapped_orders": "INT DEFAULT 0",
            "unmapped_sales": "DECIMAL(12,2) DEFAULT 0",
        },
        "overall_summary": {
            "unmapped_orders": "INT DEFAULT 0",
            "unmapped_sales": "DECIMAL(12,2) DEFAULT 0",
        },
        "daily_citywise_summary": {"unmapped_orders": "INT DEFAULT 0"},
        "hourly_citywise_summary": {"unmapped_orders": "INT DEFAULT 0"},
    }.items():
        _ensure_columns(brand_index, table_name, columns)


def ensure_payment_mode_unmapped_enum(brand_index: int) -> None:
    """
    Add 'unmapped' to the payment_mode ENUM on the dashboard discount tables.
    Appending a value at the end of an ENUM is an in-place change (no table
    rebuild). Skips tables that don't exist yet or already have the value.
    """
    engine = sqlalchemy_engines.get(brand_index)
    if not engine:
        return
    brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")
    for table_name in _PAYMENT_MODE_ENUM_TABLES:
        try:
            with engine.connect() as conn:
                row = conn.execute(
                    text(f"SHOW COLUMNS FROM {table_name} LIKE 'payment_mode'")
                ).fetchone()
                if row is None:
                    continue
                column_type = row[1]
                if isinstance(column_type, (bytes, bytearray)):
                    column_type = column_type.decode()
                if "'unmapped'" in str(column_type).lower():
                    continue
                conn.execute(
                    text(
                        f"ALTER TABLE {table_name} MODIFY COLUMN payment_mode "
                        f"{_PAYMENT_MODE_ENUM_SQL}"
                    )
                )
                conn.commit()
                logger.info(
                    f"✅ Added 'unmapped' to {table_name}.payment_mode for {brand_name}"
                )
        except Exception as e:
            logger.warning(
                f"⚠️ Could not extend {table_name}.payment_mode for {brand_name}: {e}"
            )


def run_brand_preflight_schema_migrations(brand_index: int, force: bool = False) -> None:
    """Idempotent column checks for one brand. Runs once per brand per process (a restart re-checks); a pass that
    hit a failed check/ALTER is not remembered, so it is retried on the next call. ``force=True`` always runs."""
    with _schema_lock:
        if not force and brand_index in _preflight_done:
            return
        _ensure_failures.discard(brand_index)
    _run_brand_preflight_schema_migrations(brand_index)
    with _schema_lock:
        if brand_index not in _ensure_failures:
            _preflight_done.add(brand_index)


def _run_brand_preflight_schema_migrations(brand_index: int) -> None:
    brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")
    logger.info(f"🧱 Running preflight schema migrations for {brand_name}")
    ensure_user_agent_column(brand_index, "shopify_orders")
    ensure_user_agent_column(brand_index, "shopify_orders_update")
    ensure_landing_page_columns(brand_index, "shopify_orders")
    ensure_landing_page_columns(brand_index, "shopify_orders_update")
    ensure_customer_tag_column(brand_index, "shopify_orders")
    ensure_bundle_property_columns(brand_index, "shopify_orders")
    ensure_bundle_property_columns(brand_index, "shopify_orders_update")
    ensure_device_summary_columns(brand_index, "hourly_sessions_summary")
    ensure_device_summary_columns(brand_index, "hourly_sessions_summary_shopify")
    ensure_ci_events_column(brand_index, "hourly_sessions_summary_shopify")
    ensure_buy_now_events_column(brand_index, "hourly_sessions_summary_shopify")
    ensure_overall_summary_event_columns(brand_index)
    ensure_hour_wise_ppcod_column(brand_index)
    ensure_hour_wise_payment_sales_columns(brand_index)
    ensure_overall_summary_payment_sales_columns(brand_index)
    ensure_utm_names_column(brand_index, "overall_utm_summary")
    ensure_payment_unmapped_columns(brand_index)
    ensure_payment_mode_unmapped_enum(brand_index)
    ensure_citywise_gross_revenue_column(brand_index)
    logger.info(f"✅ Preflight schema migrations complete for {brand_name}")


def ensure_summary_tables(cursor, connection, brand_index=None):
    """Create all summary tables if they don't exist.

    With a ``brand_index`` the work is done once per brand per process (only a fully successful pass is
    remembered). Without one it always runs, as before."""
    if brand_index is None:
        _create_summary_tables(cursor, connection)
        return
    with _schema_lock:
        if brand_index in _summary_tables_done:
            return
    _create_summary_tables(cursor, connection)
    with _schema_lock:
        _summary_tables_done.add(brand_index)


def _ensure_overall_summary_columns(cursor):
    """Add the overall_summary columns that older tables may lack, but only the missing ones.

    Replaces three blind ``ALTER TABLE ... ADD COLUMN`` statements whose "duplicate column" errors were swallowed:
    on an up-to-date table each one was a guaranteed failure that still took a metadata lock."""
    wanted = {
        "adjusted_total_sessions": "INT DEFAULT 0",
        "ci_events": "INT DEFAULT 0",
        "buy_now_events": "INT DEFAULT 0",
    }
    cursor.execute("SHOW COLUMNS FROM overall_summary")
    existing = set()
    for row in cursor.fetchall() or []:
        existing.add(str(row.get("Field") if isinstance(row, dict) else row[0]).lower())
    for column, definition in wanted.items():
        if column not in existing:
            cursor.execute(f"ALTER TABLE overall_summary ADD COLUMN {column} {definition}")


def _create_summary_tables(cursor, connection):
    # Keep summary schema setup silent (no console timing log).
    if True:
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sales_summary (
                date DATE PRIMARY KEY,
                gokwik_sales DECIMAL(12,2) DEFAULT 0,
                gokwik_returns DECIMAL(12,2) DEFAULT 0,
                actual_gokwik_sale DECIMAL(12,2) DEFAULT 0,
                KwikEngageSales DECIMAL(12,2) DEFAULT 0,
                KwikEngageReturns DECIMAL(12,2) DEFAULT 0,
                actual_KwikEngage_sale DECIMAL(12,2) DEFAULT 0,
                online_store_sales DECIMAL(12,2) DEFAULT 0,
                online_store_returns DECIMAL(12,2) DEFAULT 0,
                actual_online_store_sale DECIMAL(12,2) DEFAULT 0,
                hypd_store_sales DECIMAL(12,2) DEFAULT 0,
                hypd_store_returns DECIMAL(12,2) DEFAULT 0,
                actual_hypd_store_sale DECIMAL(12,2) DEFAULT 0,
                draft_order_sales DECIMAL(12,2) DEFAULT 0,
                draft_order_returns DECIMAL(12,2) DEFAULT 0,
                actual_draft_order_sale DECIMAL(12,2) DEFAULT 0,
                dpanda_sales DECIMAL(12,2) DEFAULT 0,
                dpanda_returns DECIMAL(12,2) DEFAULT 0,
                actual_dpanda_sale DECIMAL(12,2) DEFAULT 0,
                gkappbrew_sales DECIMAL(12,2) DEFAULT 0,
                gkappbrew_returns DECIMAL(12,2) DEFAULT 0,
                actual_gkappbrew_sale DECIMAL(12,2) DEFAULT 0,
                buykaro_sales DECIMAL(12,2) DEFAULT 0,
                buykaro_returns DECIMAL(12,2) DEFAULT 0,
                actual_buykaro_sale DECIMAL(12,2) DEFAULT 0,
                appbrewplus_sales DECIMAL(12,2) DEFAULT 0,
                appbrewplus_returns DECIMAL(12,2) DEFAULT 0,
                actual_appbrewplus_sale DECIMAL(12,2) DEFAULT 0,
                shopflo_sales DECIMAL(12,2) DEFAULT 0,
                shopflo_returns DECIMAL(12,2) DEFAULT 0,
                actual_shopflo_sale DECIMAL(12,2) DEFAULT 0,
                overall_sales_WO_hypd DECIMAL(12,2) DEFAULT 0,
                overall_returns_WO_hypd DECIMAL(12,2) DEFAULT 0,
                actual_overall_sales_WO_hypd DECIMAL(12,2) DEFAULT 0,
                overall_sales DECIMAL(12,2) DEFAULT 0,
                overall_returns DECIMAL(12,2) DEFAULT 0,
                rto_gokwik_returns DECIMAL(12,2) DEFAULT 0,
                rto_kwik_engage_returns DECIMAL(12,2) DEFAULT 0,
                rto_online_store_returns DECIMAL(12,2) DEFAULT 0,
                rto_hypd_store_returns DECIMAL(12,2) DEFAULT 0,
                rto_draft_order_returns DECIMAL(12,2) DEFAULT 0,
                rto_dpanda_returns DECIMAL(12,2) DEFAULT 0,
                rto_gkappbrew_returns DECIMAL(12,2) DEFAULT 0,
                rto_buykaro_returns DECIMAL(12,2) DEFAULT 0,
                rto_appbrewplus_returns DECIMAL(12,2) DEFAULT 0,
                rto_shopflo_returns DECIMAL(12,2) DEFAULT 0,
                rto_overall_returns_WO_hypd DECIMAL(12,2) DEFAULT 0,
                actual_overall_sales DECIMAL(12,2) DEFAULT 0,
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        # --- Migration: Add/align sales_summary columns if they are missing from an existing table ---
        try:
            cursor.execute("SHOW COLUMNS FROM sales_summary")
            rows = cursor.fetchall()
            existing_cols = {
                row["Field"] if isinstance(row, dict) else row[0] for row in rows
            }

            migrations = {
                "shopflo_sales": "DECIMAL(12,2) DEFAULT 0 AFTER actual_appbrewplus_sale",
                "shopflo_returns": "DECIMAL(12,2) DEFAULT 0 AFTER shopflo_sales",
                "actual_shopflo_sale": "DECIMAL(12,2) DEFAULT 0 AFTER shopflo_returns",
                "rto_gokwik_returns": "DECIMAL(12,2) DEFAULT 0 AFTER overall_returns",
                "rto_kwik_engage_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_gokwik_returns",
                "rto_online_store_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_kwik_engage_returns",
                "rto_hypd_store_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_online_store_returns",
                "rto_draft_order_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_hypd_store_returns",
                "rto_dpanda_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_draft_order_returns",
                "rto_gkappbrew_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_dpanda_returns",
                "rto_buykaro_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_gkappbrew_returns",
                "rto_appbrewplus_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_buykaro_returns",
                "rto_shopflo_returns": "DECIMAL(12,2) DEFAULT 0 AFTER rto_appbrewplus_returns",
                "rto_overall_returns_WO_hypd": "DECIMAL(12,2) DEFAULT 0 AFTER rto_shopflo_returns",
            }

            for col, definition in migrations.items():
                if col not in existing_cols:
                    cursor.execute(
                        f"ALTER TABLE sales_summary ADD COLUMN {col} {definition}"
                    )

            connection.commit()
        except Exception as e:
            logger.warning(f"⚠️ Migration check for sales_summary failed: {e}")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS order_summary (
                date DATE PRIMARY KEY,
                number_of_orders_created INT DEFAULT 0,
                number_of_orders_returned INT DEFAULT 0,
                actual_number_of_orders INT DEFAULT 0,
                cod_orders INT DEFAULT 0,
                prepaid_orders INT DEFAULT 0,
                partially_paid_orders INT DEFAULT 0,
                overall_cod_orders INT DEFAULT 0,
                overall_prepaid_orders INT DEFAULT 0,
                overall_partially_paid_orders INT DEFAULT 0,
                rto_number_of_orders_returned INT DEFAULT 0,
                rto_cod_orders_returned INT DEFAULT 0,
                rto_prepaid_orders_returned INT DEFAULT 0,
                rto_partially_paid_orders_returned INT DEFAULT 0,
                overall_cod_sales DECIMAL(12,2) DEFAULT 0,
                overall_prepaid_sales DECIMAL(12,2) DEFAULT 0,
                overall_partially_paid_sales DECIMAL(12,2) DEFAULT 0,
                unmapped_orders INT DEFAULT 0,
                overall_unmapped_orders INT DEFAULT 0,
                rto_unmapped_orders_returned INT DEFAULT 0,
                overall_unmapped_sales DECIMAL(12,2) DEFAULT 0,
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        try:
            cursor.execute("SHOW COLUMNS FROM order_summary")
            rows = cursor.fetchall()
            existing_cols = {
                row["Field"] if isinstance(row, dict) else row[0] for row in rows
            }
            migrations = {
                "rto_number_of_orders_returned": "INT DEFAULT 0 AFTER overall_partially_paid_orders",
                "rto_cod_orders_returned": "INT DEFAULT 0 AFTER rto_number_of_orders_returned",
                "rto_prepaid_orders_returned": "INT DEFAULT 0 AFTER rto_cod_orders_returned",
                "rto_partially_paid_orders_returned": "INT DEFAULT 0 AFTER rto_prepaid_orders_returned",
                "overall_cod_sales": "DECIMAL(12,2) DEFAULT 0 AFTER rto_partially_paid_orders_returned",
                "overall_prepaid_sales": "DECIMAL(12,2) DEFAULT 0 AFTER overall_cod_sales",
                "overall_partially_paid_sales": "DECIMAL(12,2) DEFAULT 0 AFTER overall_prepaid_sales",
            }
            for col, definition in migrations.items():
                if col not in existing_cols:
                    cursor.execute(
                        f"ALTER TABLE order_summary ADD COLUMN {col} {definition}"
                    )
            connection.commit()
        except Exception as e:
            logger.warning(f"⚠️ Migration check for order_summary failed: {e}")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS discount_summary (
                date DATE PRIMARY KEY,
                total_discounts_given DECIMAL(12,2) DEFAULT 0,
                total_discount_on_returns DECIMAL(12,2) DEFAULT 0,
                rto_total_discount_on_returns DECIMAL(12,2) DEFAULT 0,
                actual_discounts DECIMAL(12,2) DEFAULT 0,
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        try:
            cursor.execute("SHOW COLUMNS FROM discount_summary")
            rows = cursor.fetchall()
            existing_cols = {
                row["Field"] if isinstance(row, dict) else row[0] for row in rows
            }
            if "rto_total_discount_on_returns" not in existing_cols:
                cursor.execute(
                    "ALTER TABLE discount_summary ADD COLUMN rto_total_discount_on_returns DECIMAL(12,2) DEFAULT 0 AFTER total_discount_on_returns"
                )
            connection.commit()
        except Exception as e:
            logger.warning(f"⚠️ Migration check for discount_summary failed: {e}")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS gross_summary (
                date DATE PRIMARY KEY,
                overall_sale DECIMAL(12,2) DEFAULT 0,
                shipping_total DECIMAL(12,2) DEFAULT 0,
                discounts_total DECIMAL(12,2) DEFAULT 0,
                tax_total DECIMAL(12,2) DEFAULT 0,
                gross_sales DECIMAL(12,2) DEFAULT 0,
                actual_discounts DECIMAL(12,2) DEFAULT 0,
                net_sales DECIMAL(12,2) DEFAULT 0,
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS hour_wise_sales (
                date DATE NOT NULL,
                hour TINYINT UNSIGNED NOT NULL,
                number_of_orders INT DEFAULT 0,
                total_sales DECIMAL(12,2) DEFAULT 0,
                number_of_prepaid_orders INT DEFAULT 0,
                number_of_cod_orders INT DEFAULT 0,
                number_of_ppcod_orders INT DEFAULT 0,
                cod_sales DECIMAL(12,2) DEFAULT 0,
                prepaid_sales DECIMAL(12,2) DEFAULT 0,
                partially_prepaid_sales DECIMAL(12,2) DEFAULT 0,
                number_of_unmapped_orders INT DEFAULT 0,
                unmapped_sales DECIMAL(12,2) DEFAULT 0,
                number_of_sessions INT DEFAULT 0,
                number_of_atc_sessions INT DEFAULT 0,
                PRIMARY KEY (date, hour),
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_city_sessions_summary_shopify (
                date DATE NOT NULL,
                city VARCHAR(100) NOT NULL,
                state VARCHAR(100) NOT NULL DEFAULT 'Unknown',
                sessions INT DEFAULT 0,
                atc_sessions INT DEFAULT 0,
                PRIMARY KEY (date, city, state),
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS hourly_city_sessions_summary_shopify (
                date DATE NOT NULL,
                hour TINYINT UNSIGNED NOT NULL,
                city VARCHAR(100) NOT NULL,
                state VARCHAR(100) NOT NULL DEFAULT 'Unknown',
                sessions INT DEFAULT 0,
                atc_sessions INT DEFAULT 0,
                PRIMARY KEY (date, hour, city, state),
                KEY idx_date (date),
                KEY idx_date_hour (date, hour)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_citywise_summary (
                date DATE NOT NULL,
                city VARCHAR(100) NOT NULL,
                state VARCHAR(100) NOT NULL DEFAULT 'Unknown',
                total_orders INT DEFAULT 0,
                total_revenue DECIMAL(12,2) DEFAULT 0,
                gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0,
                cod_orders INT DEFAULT 0,
                prepaid_orders INT DEFAULT 0,
                partially_paid_orders INT DEFAULT 0,
                unmapped_orders INT DEFAULT 0,
                sessions INT DEFAULT 0,
                atc_sessions INT DEFAULT 0,
                PRIMARY KEY (date, city, state),
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS hourly_citywise_summary (
                date DATE NOT NULL,
                hour TINYINT UNSIGNED NOT NULL,
                city VARCHAR(100) NOT NULL,
                state VARCHAR(100) NOT NULL DEFAULT 'Unknown',
                total_orders INT DEFAULT 0,
                total_revenue DECIMAL(12,2) DEFAULT 0,
                gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0,
                cod_orders INT DEFAULT 0,
                prepaid_orders INT DEFAULT 0,
                partially_paid_orders INT DEFAULT 0,
                unmapped_orders INT DEFAULT 0,
                sessions INT DEFAULT 0,
                atc_sessions INT DEFAULT 0,
                PRIMARY KEY (date, hour, city, state),
                KEY idx_date (date),
                KEY idx_date_hour (date, hour)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS product_traffic_split (
                date DATE NOT NULL,
                product_id VARCHAR(50) NOT NULL,
                utm_source JSON NOT NULL,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                PRIMARY KEY (date, product_id),
                KEY idx_product_date (product_id, date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        try:
            citywise_migrations = {
                "daily_citywise_summary": {
                    "total_revenue": "DECIMAL(12,2) DEFAULT 0 AFTER total_orders",
                },
                "hourly_citywise_summary": {
                    "total_revenue": "DECIMAL(12,2) DEFAULT 0 AFTER total_orders",
                },
            }

            for table_name, columns in citywise_migrations.items():
                cursor.execute(f"SHOW COLUMNS FROM {table_name}")
                rows = cursor.fetchall()
                existing_cols = {
                    row["Field"] if isinstance(row, dict) else row[0] for row in rows
                }

                for col, definition in columns.items():
                    if col not in existing_cols:
                        cursor.execute(
                            f"ALTER TABLE {table_name} ADD COLUMN {col} {definition}"
                        )

            connection.commit()
        except Exception as e:
            logger.warning(f"⚠️ Migration check for citywise summary tables failed: {e}")

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS overall_summary (
                date DATE PRIMARY KEY,
                gross_sales DECIMAL(12,2) DEFAULT 0,
                total_discount_amount DECIMAL(12,2) DEFAULT 0,
                total_sales DECIMAL(12,2) DEFAULT 0,
                net_sales DECIMAL(12,2) DEFAULT 0,
                total_orders INT DEFAULT 0,
                cod_orders INT DEFAULT 0,
                prepaid_orders INT DEFAULT 0,
                partially_paid_orders INT DEFAULT 0,
                cod_sales DECIMAL(12,2) DEFAULT 0,
                prepaid_sales DECIMAL(12,2) DEFAULT 0,
                partially_prepaid_sales DECIMAL(12,2) DEFAULT 0,
                unmapped_orders INT DEFAULT 0,
                unmapped_sales DECIMAL(12,2) DEFAULT 0,
                total_sessions INT DEFAULT 0,
                total_atc_sessions INT DEFAULT 0,
                adjusted_total_sessions INT DEFAULT 0,
                ci_events INT DEFAULT 0,
                buy_now_events INT DEFAULT 0,
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS rto_summary (
                summary_date DATE PRIMARY KEY,
                total_orders INT NOT NULL DEFAULT 0,
                rto_orders INT NOT NULL DEFAULT 0,
                rto_percentage DECIMAL(8,2) NOT NULL DEFAULT 0,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                KEY idx_summary_date (summary_date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_order_discount_fact (
                order_id VARCHAR(50) NOT NULL,
                order_name VARCHAR(50),
                created_at DATETIME,
                created_date DATE NOT NULL,
                created_hour TINYINT UNSIGNED NOT NULL,
                discount_code VARCHAR(255) NOT NULL,
                discount_amount DECIMAL(12,2) DEFAULT 0,
                payment_gateway_names TEXT,
                payment_mode ENUM('prepaid', 'cod', 'partially_paid', 'unmapped') NOT NULL,
                total_price DECIMAL(12,2) NOT NULL DEFAULT 0,
                PRIMARY KEY (order_id, discount_code),
                KEY idx_discount_date (discount_code, created_date),
                KEY idx_date_discount (created_date, discount_code),
                KEY idx_discount_hour (discount_code, created_date, created_hour),
                KEY idx_payment_discount_date (payment_mode, discount_code, created_date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_discount_daily (
                date DATE NOT NULL,
                discount_code VARCHAR(255) NOT NULL,
                total_orders INT NOT NULL DEFAULT 0,
                gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0,
                aov DECIMAL(12,2) NOT NULL DEFAULT 0,
                PRIMARY KEY (date, discount_code),
                KEY idx_discount_date (discount_code, date),
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_discount_hourly (
                date DATE NOT NULL,
                hour TINYINT UNSIGNED NOT NULL,
                discount_code VARCHAR(255) NOT NULL,
                total_orders INT NOT NULL DEFAULT 0,
                gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0,
                aov DECIMAL(12,2) NOT NULL DEFAULT 0,
                PRIMARY KEY (date, hour, discount_code),
                KEY idx_discount_date_hour (discount_code, date, hour),
                KEY idx_date_hour (date, hour)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_discount_payment_daily (
                date DATE NOT NULL,
                discount_code VARCHAR(255) NOT NULL,
                payment_mode ENUM('prepaid', 'cod', 'partially_paid', 'unmapped') NOT NULL,
                total_orders INT NOT NULL DEFAULT 0,
                gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0,
                PRIMARY KEY (date, discount_code, payment_mode),
                KEY idx_discount_date (discount_code, date),
                KEY idx_payment_discount_date (payment_mode, discount_code, date),
                KEY idx_date_payment (date, payment_mode)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_discount_payment_hourly (
                date DATE NOT NULL,
                hour TINYINT UNSIGNED NOT NULL,
                discount_code VARCHAR(255) NOT NULL,
                payment_mode ENUM('prepaid', 'cod', 'partially_paid', 'unmapped') NOT NULL,
                total_orders INT NOT NULL DEFAULT 0,
                gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0,
                aov DECIMAL(12,2) NOT NULL DEFAULT 0,
                PRIMARY KEY (date, hour, discount_code, payment_mode),
                KEY idx_discount_date_hour (discount_code, date, hour),
                KEY idx_payment_discount_date_hour (payment_mode, discount_code, date, hour),
                KEY idx_date_hour_payment (date, hour, payment_mode)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        # Older overall_summary tables may lack these columns; add only what is missing.
        _ensure_overall_summary_columns(cursor)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_ci_events_summary (
                id INT AUTO_INCREMENT PRIMARY KEY,
                date DATE NOT NULL,
                variant_id VARCHAR(255) NOT NULL,
                checkout_initiated_count INT DEFAULT 0,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                UNIQUE KEY idx_date_variant (date, variant_id),
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_buy_now_events_summary (
                id INT AUTO_INCREMENT PRIMARY KEY,
                date DATE NOT NULL,
                variant_id VARCHAR(255) NOT NULL,
                buy_now_count INT DEFAULT 0,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                UNIQUE KEY idx_date_variant (date, variant_id),
                KEY idx_date (date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS web_vitals_summary (
                mongo_object_id VARCHAR(24) PRIMARY KEY,
                brand_name VARCHAR(255) NOT NULL,
                brand_key VARCHAR(255) NOT NULL,
                page_name VARCHAR(512) NULL,
                url TEXT NOT NULL,
                `rank` INT NULL,
                sessions INT NULL,
                `date` DATE NULL,
                `time` TIME NULL,
                performance INT NULL,
                lcp DECIMAL(10,3) NULL,
                inp DECIMAL(10,3) NULL,
                cls DECIMAL(10,3) NULL,
                fcp DECIMAL(10,3) NULL,
                ttfb DECIMAL(10,3) NULL,
                created_at DATETIME(6) NOT NULL,
                updated_at DATETIME(6) NULL,
                KEY idx_brand_date (brand_key, date),
                KEY idx_created_at (created_at),
                KEY idx_url_date (url(255), date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_web_vitals_summary (
                `date` DATE NOT NULL,
                url_hash CHAR(64) NOT NULL,
                url VARCHAR(1024) NOT NULL,
                page_name VARCHAR(512) NULL,
                brand_name VARCHAR(255) NOT NULL,
                brand_key VARCHAR(255) NOT NULL,
                avg_performance DECIMAL(10,3) NULL,
                avg_fcp DECIMAL(10,3) NULL,
                avg_lcp DECIMAL(10,3) NULL,
                avg_inp DECIMAL(10,3) NULL,
                avg_ttfb DECIMAL(10,3) NULL,
                avg_cls DECIMAL(10,3) NULL,
                sample_count INT NOT NULL DEFAULT 0,
                PRIMARY KEY (`date`, url_hash),
                KEY idx_brand_date (brand_key, `date`),
                KEY idx_url (`url`(255))
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        connection.commit()
