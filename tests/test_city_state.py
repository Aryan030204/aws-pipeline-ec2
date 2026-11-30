"""State in the city-wise tables: normalisation shared by Python and SQL, ShopifyQL session_region, replace-then-upsert
(so pre-existing rows are not double counted), the rebuild SQL, the missing-column guard and the migration file.
Fakes only: no database, no Shopify."""
import os
import re
import unittest
from datetime import date
from unittest import mock
from zoneinfo import ZoneInfo

# Safe import order (see other tests): aws_background first.
import aws_background  # noqa: F401
from pipeline import region, schema_migrations as sm, shopifyql_sessions as ql, summary_incremental as si

IST = ZoneInfo("Asia/Kolkata")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATE_COLUMNS = [{"Field": c} for c in ("date", "city", "state", "sessions")]


class Cursor:
    def __init__(self, columns=STATE_COLUMNS):
        self.columns, self.calls, self.events = columns, [], []
        self.batches = []

    def execute(self, sql, params=None):
        text = " ".join(sql.split())
        self.calls.append((text, tuple(params or ())))
        self.events.append(text.split()[0])

    def executemany(self, sql, rows):
        text = " ".join(sql.split())
        assert not text.endswith(";"), "a trailing ';' would stop the connector batching the insert"
        self.batches.append(list(rows))
        for params in rows:
            self.calls.append((text, tuple(params)))
        self.events.append(text.split()[0])

    def fetchall(self):
        return list(self.columns)

    def sql(self, verb):
        return [c for c in self.calls if c[0].startswith(verb)]


class Conn:
    def __init__(self, cursor):
        self.cursor = cursor

    def commit(self):
        self.cursor.events.append("COMMIT")


class Base(unittest.TestCase):
    def setUp(self):
        sm.reset_schema_memo()
        self.addCleanup(sm.reset_schema_memo)


class StateNameTests(unittest.TestCase):
    def test_trimmed_lowercased_collapsed_and_blank_is_unknown(self):
        self.assertEqual(region.normalize_state_name("  Tamil   Nadu "), "tamil nadu")
        for blank in (None, "", "   "):
            self.assertEqual(region.normalize_state_name(blank), "Unknown")

    def test_aliases_apply_in_python_and_in_sql(self):
        with mock.patch.dict(region.STATE_ALIASES, {"nct of delhi": "delhi", "o'x 100%": "y"}):
            self.assertEqual(region.normalize_state_name("NCT of  Delhi"), "delhi")
            sql = region.normalized_state_sql_expr("shipping_province")
        self.assertIn("= 'nct of delhi' THEN 'delhi'", sql)
        self.assertIn("'o''x 100%%'", sql)  # quote escaped, % doubled for the parameterised statement
        self.assertIn("THEN 'Unknown'", sql)

    def test_without_aliases_the_sql_has_only_the_blank_rule(self):
        self.assertEqual(region.normalized_state_sql_expr("p").count("WHEN"), 1)


def ql_response():
    response = mock.Mock(status_code=200)
    response.json.return_value = {"data": {"shopifyqlQuery": {"tableData": {"rows": []}, "parseErrors": []}}}
    return response


def row(city, region_name, sessions, day="2026-11-30", **extra):
    return {"day": day, "session_city": city, "session_region": region_name, "sessions": sessions,
            "sessions_with_cart_additions": 1, **extra}


class SessionFetchTests(unittest.TestCase):
    def _fetch(self, fn, rows, status=None):
        session = mock.Mock()
        session.post.return_value = ql_response()
        with mock.patch.object(ql, "_make_shopifyql_session", return_value=session), \
             mock.patch.object(ql, "_format_shopifyql_table", return_value=rows):
            out = fn("shop", "2025-10", "tok", status=status)
        return out, session.post.call_args.kwargs["data"]

    def test_same_city_in_two_states_stays_two_rows_and_duplicates_are_summed(self):
        rows = [row("Aurangabad", "Maharashtra", 5), row("aurangabad", "Bihar", 2),
                row("AURANGABAD ", "maharashtra", 3), row("Pune", None, 1)]
        out, query = self._fetch(ql.fetch_shopify_daily_city_sessions_via_shopifyql, rows)
        got = sorted((r["city"], r["state"], r["sessions"]) for r in out)
        self.assertEqual(got, [("aurangabad", "bihar", 2), ("aurangabad", "maharashtra", 8), ("pune", "Unknown", 1)])
        self.assertIn("session_city, session_region", query)
        self.assertIn("GROUP BY day, session_city, session_region", query)

    def test_hourly_is_keyed_by_state_too(self):
        rows = [row("X", "A", 1, hour=9), row("X", "B", 1, hour=9)]
        out, query = self._fetch(ql.fetch_shopify_hourly_city_sessions_via_shopifyql, rows)
        self.assertEqual(sorted(r["state"] for r in out), ["a", "b"])
        self.assertIn("GROUP BY day, hour, session_city, session_region", query)

    def test_a_response_at_the_row_limit_is_flagged_truncated(self):
        status = {}
        with mock.patch.object(ql, "CITY_QUERY_ROW_LIMIT", 2):
            self._fetch(ql.fetch_shopify_daily_city_sessions_via_shopifyql, [row("a", "s", 1), row("b", "s", 1)], status)
        self.assertEqual(status, {"truncated": True})


DAILY = [{"date": "2026-11-30", "city": "pune", "state": "maharashtra", "sessions": 4, "atc_sessions": 1}]
HOURLY = [dict(DAILY[0], hour=9), dict(DAILY[0], hour=10)]


class ReplaceTests(Base):
    def test_daily_rows_are_deleted_and_inserted_in_one_transaction(self):
        cursor = Cursor()
        self.assertTrue(ql._do_upsert_daily_city_sessions_shopify(DAILY, cursor, Conn(cursor), "B", ["2026-11-30"]))
        self.assertEqual(cursor.sql("DELETE")[0][1], ("2026-11-30",))
        self.assertEqual(cursor.sql("INSERT")[0][1], ("2026-11-30", "pune", "maharashtra", 4, 1))
        self.assertEqual(cursor.events[cursor.events.index("DELETE"):], ["DELETE", "INSERT", "COMMIT"])

    def test_rows_are_inserted_in_batches_not_one_by_one_and_committed_once(self):
        many = [dict(DAILY[0], city=f"c{i}") for i in range(2500)]
        cursor = Cursor()
        ql._do_upsert_daily_city_sessions_shopify(many, cursor, Conn(cursor), "B", ["2026-11-30"])
        self.assertEqual([len(b) for b in cursor.batches], [1000, 1000, 500])
        self.assertEqual(cursor.events.count("COMMIT"), 1)

    def test_hourly_replaces_only_the_hours_in_the_response(self):
        cursor = Cursor()
        replace = ql._replaceable_hours(HOURLY, date(2026, 11, 30), date(2026, 11, 30), {}, "B")
        ql._do_upsert_hourly_city_sessions_shopify(HOURLY, cursor, Conn(cursor), "B", replace)
        sql, params = cursor.sql("DELETE")[0]
        self.assertIn("(date, hour) IN ((%s, %s),(%s, %s))", sql)
        self.assertEqual(params, ("2026-11-30", 9, "2026-11-30", 10))

    def test_nothing_is_replaced_outside_the_requested_range_or_when_truncated(self):
        outside = DAILY + [dict(DAILY[0], date="2026-11-29")]
        today = date(2026, 11, 30)
        self.assertEqual(ql._replaceable_dates(outside, today, today, {}, "B"), ["2026-11-30"])
        with self.assertLogs(ql.logger, level="WARNING"):
            self.assertEqual(ql._replaceable_dates(DAILY, today, today, {"truncated": True}, "B"), [])
            self.assertEqual(ql._replaceable_hours(HOURLY, today, today, {"truncated": True}, "B"), [])
        cursor = Cursor()
        ql._do_upsert_daily_city_sessions_shopify(DAILY, cursor, Conn(cursor), "B", [])
        self.assertEqual(cursor.sql("DELETE"), [])

    def test_without_the_state_column_nothing_is_written_and_it_is_logged(self):
        old = Cursor(columns=[{"Field": "date"}, {"Field": "city"}])
        with self.assertLogs(sm.logger, level="ERROR") as logs:
            self.assertFalse(ql._do_upsert_daily_city_sessions_shopify(DAILY, old, Conn(old), "B", ["2026-11-30"]))
        self.assertIn("migrations/010", "\n".join(logs.output))
        self.assertEqual((old.sql("DELETE"), old.sql("INSERT")), ([], []))
        # not remembered: once the migration is run the next call writes without a restart
        new = Cursor()
        self.assertTrue(ql._do_upsert_daily_city_sessions_shopify(DAILY, new, Conn(new), "B", []))


class RebuildSqlTests(Base):
    def _run(self, fn, columns=STATE_COLUMNS):
        cursor = Cursor(columns)
        with mock.patch.object(si, "merge_staging_to_main_by_date") as merge:
            fn(cursor, Conn(cursor), "Brand", {"2026-11-30"})
        inserts = cursor.sql("INSERT")
        return (inserts[0] if inserts else None), merge

    def test_state_is_carried_through_every_part_of_both_rebuilds(self):
        for fn, hour in ((si.update_daily_citywise_summary_incremental, ""),
                         (si.update_hourly_citywise_summary_incremental, "hour, ")):
            with self.subTest(fn=fn.__name__):
                (sql, params), _ = self._run(fn)
                self.assertIn(f"date, {hour}city, state, total_orders", sql)
                self.assertIn("shipping_province", sql)
                self.assertIn("AS state", sql)
                self.assertIn(f"GROUP BY created_date, {hour}city, state", sql)
                self.assertIn(f"GROUP BY date, {hour}city, state", sql)
                self.assertIn(f"SELECT date, {hour}city, state FROM OrderAgg UNION SELECT date, {hour}city, state FROM SessionAgg", sql)
                self.assertIn("ak.city = oa.city AND ak.state = oa.state", sql)
                self.assertIn("ak.city = sa.city AND ak.state = sa.state", sql)
                self.assertEqual(len(params), 2)  # the two date lists, as before
                self.assertEqual(len(re.findall(r"(?<!%)%s", sql)), len(params))

    def test_rebuild_is_skipped_on_a_database_without_the_column(self):
        with self.assertLogs(sm.logger, level="ERROR"):
            insert, merge = self._run(si.update_daily_citywise_summary_incremental, columns=[{"Field": "city"}])
        self.assertIsNone(insert)
        merge.assert_not_called()


class SchemaTests(unittest.TestCase):
    TABLES = {
        "daily_city_sessions_summary_shopify": "date, city, state",
        "daily_citywise_summary": "date, city, state",
        "hourly_city_sessions_summary_shopify": "date, hour, city, state",
        "hourly_citywise_summary": "date, hour, city, state",
    }

    def _read(self, *parts):
        with open(os.path.join(ROOT, *parts), encoding="utf-8") as handle:
            return handle.read()

    def test_new_databases_get_state_in_the_key(self):
        source = self._read("pipeline", "schema_migrations.py")
        for table, key in self.TABLES.items():
            block = source[source.index(f"CREATE TABLE IF NOT EXISTS {table} ("):]
            block = block[:block.index("ENGINE=InnoDB")]
            self.assertIn("state VARCHAR(100) NOT NULL DEFAULT 'Unknown'", block, table)
            self.assertIn(f"PRIMARY KEY ({key})", block, table)

    def test_the_migration_covers_all_four_tables_with_the_same_keys(self):
        sql = self._read("migrations", "010_add_state_to_city_tables.sql")
        for table, key in self.TABLES.items():
            quoted = ", ".join(f"`{c}`" for c in key.split(", "))
            self.assertIn(f"CALL _add_city_state_010('{table}', '{quoted}');", sql)
        self.assertIn("DROP PRIMARY KEY", sql)


if __name__ == "__main__":
    unittest.main()
