"""gross_revenue on the city summaries, and multi-item orders no longer leaking into city 'Unknown'.

The SELECT the rebuild generates is EXECUTED on in-memory SQLite (with STR_TO_DATE / HOUR / REGEXP_REPLACE registered),
on rows shaped like shopify_orders: only an order's first line row has the address and total_price. No MySQL, no
Shopify."""
import importlib.util
import os
import re
import sqlite3
import unittest
from datetime import date
from unittest import mock

# Safe import order (see other tests): aws_background first.
import aws_background  # noqa: F401
from pipeline import schema_migrations as sm, summary_incremental as si

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DAY = "2026-11-30"


class Recorder:
    def __init__(self):
        self.calls = []

    def execute(self, sql, params=None):
        self.calls.append((sql, tuple(params or ())))


def generated_insert(fn, brand="BBB"):
    cursor = Recorder()
    with mock.patch.object(si, "merge_staging_to_main_by_date"), \
         mock.patch.object(si, "city_tables_have_state", return_value=True):
        fn(cursor, mock.Mock(), brand, {DAY})
    return next(c for c in cursor.calls if c[0].strip().startswith("INSERT INTO"))


def line_rows(order_id, items, city="Pune", state="Maharashtra", total=None, gateway="Cash on Delivery (COD)",
              time="10:15:00"):
    """Rows as transform_orders_to_df_optimized stores them: address and total_price on the first line only."""
    total = sum(p * q for p, q in items) if total is None else total
    out = []
    for i, (price, qty) in enumerate(items):
        first = i == 0
        out.append((DAY, time, order_id, city if first else None, state if first else None, gateway,
                    total if first else None, price, qty))
    return out


def run(fn, rows):
    sql, params = generated_insert(fn)
    columns = [c.strip() for c in re.search(r"_stage \((.*?)\)", sql, re.S).group(1).split(",")]
    select = sql[sql.index("WITH OrderLines"):].replace("%%", "%").replace("%s", "?")

    db = sqlite3.connect(":memory:")
    db.create_function("STR_TO_DATE", 2, lambda value, _fmt: value)
    db.create_function("HOUR", 1, lambda value: int(value.split(":")[0]))
    db.create_function("REGEXP_REPLACE", 3, lambda value, _p, repl: None if value is None else re.sub(r"\s+", repl, value))
    db.execute("CREATE TABLE shopify_orders (created_date, created_time, order_id, shipping_city, shipping_province,"
               " payment_gateway_names, total_price, line_item_price, line_item_quantity)")
    db.executemany("INSERT INTO shopify_orders VALUES (?,?,?,?,?,?,?,?,?)", rows)
    for table in ("daily_city_sessions_summary_shopify", "hourly_city_sessions_summary_shopify"):
        db.execute(f"CREATE TABLE {table} (date, hour, city, state, sessions, atc_sessions)")
    return [dict(zip(columns, r)) for r in db.execute(select, params)]


ORDERS = (
    line_rows("1", [(100.0, 2), (50.0, 1), (25.0, 4)], total=320.0)  # 3 items; discounted order total
    + line_rows("2", [(500.0, 1)], city="Aurangabad", state="Bihar", gateway="razorpay")
    + line_rows("3", [(10.0, 1), (20.0, 1)], city=None, state=None)  # no address at all
)
DAILY = si.update_daily_citywise_summary_incremental
HOURLY = si.update_hourly_citywise_summary_incremental


class RebuildResultTests(unittest.TestCase):
    def _by_city(self, fn):
        return {(r["city"], r["state"]): r for r in run(fn, ORDERS)}

    def test_each_order_counts_once_in_its_own_city_with_both_revenues(self):
        for fn in (DAILY, HOURLY):
            with self.subTest(fn=fn.__name__):
                rows = self._by_city(fn)
                pune = rows[("pune", "maharashtra")]
                self.assertEqual((pune["total_orders"], pune["total_revenue"], pune["gross_revenue"]), (1, 320.0, 350.0))
                self.assertEqual(rows[("aurangabad", "bihar")]["gross_revenue"], 500.0)

    def test_unknown_holds_only_orders_without_an_address(self):
        for fn in (DAILY, HOURLY):
            with self.subTest(fn=fn.__name__):
                unknown = self._by_city(fn)[("Unknown", "Unknown")]
                # before the fix: orders 1 and 3 both appeared here (order 1 via its 2nd and 3rd rows)
                self.assertEqual((unknown["total_orders"], unknown["total_revenue"], unknown["gross_revenue"]), (1, 30.0, 30.0))

    def test_totals_across_cities_match_the_orders_table(self):
        rows = run(DAILY, ORDERS)
        self.assertEqual(sum(r["total_orders"] for r in rows), 3)
        self.assertEqual(sum(r["gross_revenue"] for r in rows), 350.0 + 500.0 + 30.0)
        self.assertEqual(sum(r["total_revenue"] for r in rows), 320.0 + 500.0 + 30.0)

    def test_payment_mode_counts_stay_one_per_order(self):
        rows = run(DAILY, ORDERS)
        self.assertEqual(sum(r["cod_orders"] for r in rows), 2)  # orders 1 and 3
        self.assertEqual(sum(r["prepaid_orders"] for r in rows), 1)  # order 2

    def test_hourly_keeps_the_order_hour(self):
        self.assertEqual({r["hour"] for r in run(HOURLY, ORDERS)}, {10})

    def test_parameter_count_is_unchanged(self):
        for fn in (DAILY, HOURLY):
            sql, params = generated_insert(fn)
            self.assertEqual(len(params), 2)
            self.assertEqual(len(re.findall(r"(?<!%)%s", sql)), 2)


class SchemaTests(unittest.TestCase):
    def _read(self, *parts):
        with open(os.path.join(ROOT, *parts), encoding="utf-8") as handle:
            return handle.read()

    def test_new_tables_have_the_column(self):
        source = self._read("pipeline", "schema_migrations.py")
        for table in ("daily_citywise_summary", "hourly_citywise_summary"):
            block = source[source.index(f"CREATE TABLE IF NOT EXISTS {table} ("):]
            self.assertIn("gross_revenue DECIMAL(12,2) NOT NULL DEFAULT 0", block[:block.index("ENGINE=InnoDB")], table)

    def test_existing_tables_get_it_from_the_preflight(self):
        with mock.patch.object(sm, "_ensure_columns") as ensure:
            sm.ensure_citywise_gross_revenue_column(3)
        self.assertEqual([c.args[1] for c in ensure.call_args_list], ["daily_citywise_summary", "hourly_citywise_summary"])
        self.assertEqual(ensure.call_args_list[0].args[2], {"gross_revenue": "DECIMAL(12,2) NOT NULL DEFAULT 0 AFTER total_revenue"})
        self.assertIn("    ensure_citywise_gross_revenue_column(brand_index)\n", self._read("pipeline", "schema_migrations.py"))


class BackfillScriptTests(unittest.TestCase):
    def _load(self):
        spec = importlib.util.spec_from_file_location(
            "backfill_citywise", os.path.join(ROOT, "backfill scripts", "backfill_citywise_summary.py"))
        module = importlib.util.module_from_spec(spec)
        with mock.patch("dotenv.load_dotenv"):  # never read the repo's .env in a test
            spec.loader.exec_module(module)
        return module

    def _run(self, summaries_only):
        module = self._load()
        cursor_ctx = mock.MagicMock()
        cursor_ctx.return_value.__enter__.return_value = (mock.Mock(), mock.Mock())
        names = ["initialize_brand_configs", "ensure_summary_tables", "ensure_citywise_gross_revenue_column",
                 "get_brand_timezone", "update_daily_city_sessions_summary_from_shopifyql",
                 "update_hourly_city_sessions_summary_from_shopifyql", "update_daily_citywise_summary_incremental",
                 "update_hourly_citywise_summary_incremental"]
        mocks = {name: mock.Mock(return_value=set()) for name in names}
        with mock.patch.multiple(module, active_brand_indices=[3], get_db_cursor=cursor_ctx, **mocks), \
             mock.patch.dict(os.environ, {"SHOP_NAME_3": "s", "ACCESS_TOKEN_3": "t"}):
            module.run_backfill(date(2026, 11, 1), date(2026, 11, 9), [3], summaries_only=summaries_only)
        return mocks

    def test_summaries_only_makes_no_shopify_calls_and_still_rebuilds_in_weekly_blocks(self):
        mocks = self._run(True)
        mocks["update_daily_city_sessions_summary_from_shopifyql"].assert_not_called()
        mocks["update_hourly_city_sessions_summary_from_shopifyql"].assert_not_called()
        rebuilt = [sorted(c.args[3]) for c in mocks["update_daily_citywise_summary_incremental"].call_args_list]
        self.assertEqual([len(b) for b in rebuilt], [7, 2])
        mocks["ensure_citywise_gross_revenue_column"].assert_called_once_with(3)

    def test_a_normal_backfill_still_fetches_each_day(self):
        mocks = self._run(False)
        self.assertEqual(mocks["update_daily_city_sessions_summary_from_shopifyql"].call_count, 9)


if __name__ == "__main__":
    unittest.main()
