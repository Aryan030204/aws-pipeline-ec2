import datetime
import os
import unittest
from unittest import mock
from unittest.mock import MagicMock

# Safe import order (see other tests): aws_background first.
import aws_background  # noqa: F401
from pipeline import app_channels, orchestration


LONGWAY_STYLE = '{\n    "580111": "Online Store",\n    "1354745": "Draft Orders",\n}'


class ParseTests(unittest.TestCase):
    def test_valid_json(self):
        self.assertEqual(app_channels.parse_app_id_mapping('{"1": "A"}'), ({"1": "A"}, False, True))

    def test_empty_is_usable(self):
        self.assertEqual(app_channels.parse_app_id_mapping(""), ({}, False, True))
        self.assertEqual(app_channels.parse_app_id_mapping(None), ({}, False, True))

    def test_trailing_comma_is_repaired(self):
        mapping, repaired, usable = app_channels.parse_app_id_mapping(LONGWAY_STYLE)
        self.assertEqual(mapping, {"580111": "Online Store", "1354745": "Draft Orders"})
        self.assertTrue(repaired)
        self.assertTrue(usable)

    def test_garbage_is_unusable(self):
        self.assertEqual(app_channels.parse_app_id_mapping("{not json"), ({}, False, False))
        self.assertEqual(app_channels.parse_app_id_mapping("[1, 2]"), ({}, False, False))


class CleanNameTests(unittest.TestCase):
    def test_rules(self):
        self.assertEqual(app_channels.clean_app_name("Gokwik <> Bla Bli Blu", "Bla Bli Blu"), "Gokwik")
        self.assertEqual(app_channels.clean_app_name("Bla Bli Blu <> Gokwik", "bla bli blu"), "Gokwik")
        self.assertEqual(app_channels.clean_app_name("X <> Y", "Other"), "X")
        self.assertEqual(app_channels.clean_app_name(" Online Store ", "B"), "Online Store")


class UnknownIdsTests(unittest.TestCase):
    def test_only_missing_ids_one_sample_each(self):
        orders = [
            {"id": 1, "app_id": 580111},
            {"id": 2, "app_id": 999},
            {"id": 3, "app_id": 999},
            {"id": 4, "app_id": None},
        ]
        self.assertEqual(app_channels.unknown_app_ids(orders, {"580111": "Online Store"}), {"999": "2"})


def _resp(status=200, payload=None):
    r = MagicMock(status_code=status)
    r.json.return_value = payload
    return r


class LookupTests(unittest.TestCase):
    def test_one_aliased_query_and_names_matched_by_gid(self):
        payload = {"data": {
            "o0": {"app": {"id": "gid://shopify/App/111", "name": "Gokwik <> Brand"}},
            "o1": {"app": None},
            "o2": {"app": {"id": "gid://shopify/App/999", "name": "Wrong app"}},
        }}
        with mock.patch.object(app_channels.http_session, "post", return_value=_resp(payload=payload)) as post:
            names = app_channels.lookup_app_names("shop", "tok", {"111": "10", "222": "20", "333": "30"}, "Brand")
        self.assertEqual(names, {"111": "Gokwik"})
        post.assert_called_once()
        query = post.call_args.kwargs["json"]["query"]
        for alias, oid in (("o0", 10), ("o1", 20), ("o2", 30)):
            self.assertIn(f'{alias}: order(id: "gid://shopify/Order/{oid}")', query)

    def test_cap(self):
        ids = {str(i): str(i) for i in range(1, 30)}
        with mock.patch.object(app_channels, "APP_CHANNEL_MAX_LOOKUPS", 3), \
             mock.patch.object(app_channels.http_session, "post", return_value=_resp(payload={"data": {}})) as post:
            app_channels.lookup_app_names("shop", "tok", ids)
        query = post.call_args.kwargs["json"]["query"]
        self.assertIn("o2:", query)
        self.assertNotIn("o3:", query)

    def test_errors_return_empty(self):
        with mock.patch.object(app_channels.http_session, "post", return_value=_resp(status=500)):
            self.assertEqual(app_channels.lookup_app_names("shop", "tok", {"1": "1"}), {})
        with mock.patch.object(app_channels.http_session, "post", side_effect=Exception("timeout")):
            self.assertEqual(app_channels.lookup_app_names("shop", "tok", {"1": "1"}), {})

    def test_nothing_to_look_up_makes_no_request(self):
        with mock.patch.object(app_channels.http_session, "post") as post:
            self.assertEqual(app_channels.lookup_app_names("shop", "tok", {}), {})
        post.assert_not_called()


class FakeCollection:
    """Mimics find_one / update_one compare-and-set on app_id_mapping. `interfere` holds strings to swap in
    (a concurrent dashboard edit) right before each of the next update_one calls."""

    def __init__(self, raw, interfere=()):
        self.raw = raw
        self.interfere = list(interfere)
        self.updates = 0

    def find_one(self, query, _projection=None):
        return {"brand_id": query["brand_id"], "app_id_mapping": self.raw}

    def update_one(self, query, update):
        self.updates += 1
        if self.interfere:
            self.raw = self.interfere.pop(0)
        matched = query["app_id_mapping"] == self.raw
        if matched:
            self.raw = update["$set"]["app_id_mapping"]
        return MagicMock(matched_count=1 if matched else 0)


class SaveTests(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.dict(os.environ, {}, clear=False)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _loads(self, raw):
        return app_channels.parse_app_id_mapping(raw)[0]

    def test_adds_only_missing_keys_and_updates_env(self):
        coll = FakeCollection('{"1": "Online Store"}')
        ok = app_channels.save_app_id_mapping(5, {"1": "Renamed", "2": "Gokwik"}, collection=coll)
        self.assertTrue(ok)
        self.assertEqual(self._loads(coll.raw), {"1": "Online Store", "2": "Gokwik"})
        self.assertEqual(os.environ["APP_ID_MAPPING_5"], coll.raw)

    def test_repairs_invalid_json_even_with_nothing_new(self):
        coll = FakeCollection(LONGWAY_STYLE)
        self.assertTrue(app_channels.save_app_id_mapping(5, {}, collection=coll))
        self.assertEqual(coll.updates, 1)
        self.assertEqual(self._loads(coll.raw), {"580111": "Online Store", "1354745": "Draft Orders"})
        self.assertTrue(app_channels.parse_app_id_mapping(coll.raw)[1] is False)

    def test_no_write_when_nothing_changes(self):
        coll = FakeCollection('{"1": "A"}')
        self.assertTrue(app_channels.save_app_id_mapping(5, {"1": "B"}, collection=coll))
        self.assertEqual(coll.updates, 0)

    def test_concurrent_edit_is_reread_and_merged(self):
        coll = FakeCollection('{"1": "A"}', interfere=['{"1": "A", "3": "Edited"}'])
        self.assertTrue(app_channels.save_app_id_mapping(5, {"2": "New"}, collection=coll))
        self.assertEqual(self._loads(coll.raw), {"1": "A", "2": "New", "3": "Edited"})
        self.assertEqual(coll.updates, 2)

    def test_gives_up_after_repeated_conflicts(self):
        edits = [f'{{"1": "A", "x{i}": "E"}}' for i in range(app_channels.SAVE_ATTEMPTS)]
        coll = FakeCollection('{"1": "A"}', interfere=edits)
        self.assertFalse(app_channels.save_app_id_mapping(5, {"2": "New"}, collection=coll))

    def test_unusable_stored_mapping_is_never_overwritten(self):
        coll = FakeCollection("{broken")
        self.assertFalse(app_channels.save_app_id_mapping(5, {"2": "New"}, collection=coll))
        self.assertEqual(coll.raw, "{broken")
        self.assertEqual(coll.updates, 0)

    def test_missing_document(self):
        coll = MagicMock()
        coll.find_one.return_value = None
        self.assertFalse(app_channels.save_app_id_mapping(5, {"2": "New"}, collection=coll))
        coll.update_one.assert_not_called()

    def test_without_mongo_config_returns_false(self):
        with mock.patch.object(app_channels, "APP_ID_MAPPING_MONGO_URI", ""):
            self.assertFalse(app_channels.mongo_configured())
            self.assertFalse(app_channels.save_app_id_mapping(5, {"2": "New"}))


class RenameTests(unittest.TestCase):
    def test_updates_both_tables_and_returns_dates(self):
        cursor, connection = MagicMock(), MagicMock()
        cursor.fetchall.side_effect = [
            [{"created_date": datetime.date(2026, 12, 1)}],
            [{"created_date": datetime.date(2026, 12, 1)}, {"created_date": datetime.date(2026, 12, 2)}],
        ]
        cursor.rowcount = 2
        dates = app_channels.rename_rows_with_bare_ids(cursor, connection, {"999": "Gokwik"}, "B")
        self.assertEqual(dates, {"2026-12-01", "2026-12-02"})
        updates = [c for c in cursor.execute.call_args_list if c.args[0].startswith("UPDATE")]
        self.assertEqual([u.args[0].split()[1] for u in updates], ["shopify_orders", "shopify_orders_update"])
        for u in updates:
            self.assertEqual(u.args[1], ("Gokwik", "999", "999"))
        connection.commit.assert_called_once()


class LearnHookTests(unittest.TestCase):
    def test_learned_names_go_into_the_mapping_in_place(self):
        mapping, learned = {"1": "Online Store"}, {}
        orders = [{"id": 10, "app_id": 1}, {"id": 11, "app_id": 999}]
        with mock.patch.object(orchestration, "lookup_app_names", return_value={"999": "Gokwik"}) as lookup:
            orchestration._learn_new_channels(orders, mapping, learned, "shop", "tok", "B")
        lookup.assert_called_once_with("shop", "tok", {"999": "11"}, brand_name="B")
        self.assertEqual(mapping, {"1": "Online Store", "999": "Gokwik"})
        self.assertEqual(learned, {"999": "Gokwik"})

    def test_lookup_failure_never_raises(self):
        mapping, learned = {}, {}
        with mock.patch.object(orchestration, "lookup_app_names", side_effect=RuntimeError("x")):
            orchestration._learn_new_channels([{"id": 1, "app_id": 2}], mapping, learned, "s", "t", "B")
        self.assertEqual((mapping, learned), ({}, {}))


if __name__ == "__main__":
    unittest.main()
