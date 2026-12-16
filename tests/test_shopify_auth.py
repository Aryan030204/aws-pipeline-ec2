"""A rejected token is renewed once; a failed Shopify fetch is never treated as "no data"."""
import asyncio
import unittest
from unittest import mock

from pipeline import orchestration, shopify_auth, shopify_orders, shopifyql_sessions as ql, utm_traffic


def response(status, body=None):
    r = mock.MagicMock(status_code=status)
    r.json.return_value = body if body is not None else {}
    return r


def rows(*items):
    return response(200, {"data": {"shopifyqlQuery": {"tableData": {
        "columns": [{"name": "day"}, {"name": "sessions"}, {"name": "sessions_with_cart_additions"}],
        "rows": list(items),
    }}}})


class Base(unittest.TestCase):
    def setUp(self):
        for state in (shopify_auth._brand_ids, shopify_auth._fresh, shopify_auth._locks):
            state.clear()
        shopify_auth.register("acme", 7)
        env = mock.patch.dict("os.environ", {"SHOPIFY_TOKEN_SERVICE_URL": "http://tokens:8001",
                                             "SHOPIFY_TOKEN_SERVICE_KEY": "key"})
        env.start()
        self.addCleanup(env.stop)

    def token_service(self, *responses):
        post = mock.patch.object(shopify_auth.requests, "post", side_effect=list(responses))
        self.addCleanup(post.stop)
        return post.start()


class SendTests(Base):
    def call(self, *statuses):
        used = []
        replies = iter(statuses)

        def request(token):
            used.append(token)
            return response(next(replies))

        return used, lambda: shopify_auth.send("acme", "A1", request)

    def test_success_does_not_ask_for_a_token(self):
        service = self.token_service()
        used, run = self.call(200)
        self.assertEqual(run().status_code, 200)
        self.assertEqual((used, service.call_count), (["A1"], 0))

    def test_401_renews_once_and_keeps_the_new_token(self):
        service = self.token_service(response(200, {"access_token": "A2"}))
        used, run = self.call(401, 200, 200)
        run()
        run()
        self.assertEqual(used, ["A1", "A2", "A2"])
        self.assertEqual(service.call_count, 1)
        self.assertEqual(service.call_args.kwargs["json"], {"brand_id": 7, "stale_token": "A1"})

    def test_second_401_fails_without_looping(self):
        service = self.token_service(response(200, {"access_token": "A2"}))
        used, run = self.call(401, 401, 401)
        with self.assertRaises(shopify_auth.ShopifyAuthError):
            run()
        self.assertEqual((used, service.call_count), (["A1", "A2"], 1))

    def test_permanent_token_is_not_retried(self):
        self.token_service(response(200, {"access_token": "A1"}))
        used, run = self.call(401)
        with self.assertRaises(shopify_auth.ShopifyAuthError):
            run()
        self.assertEqual(used, ["A1"])

    def test_reauthorization_required_fails(self):
        self.token_service(response(409, {"error": "REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED"}))
        _, run = self.call(401)
        with self.assertRaisesRegex(shopify_auth.ShopifyAuthError, "REAUTH_REQUIRED"):
            run()

    def test_without_a_configured_service_no_call_is_made(self):
        service = self.token_service()
        with mock.patch.dict("os.environ", {"SHOPIFY_TOKEN_SERVICE_URL": ""}):
            _, run = self.call(401)
            with self.assertRaises(shopify_auth.ShopifyAuthError):
                run()
        self.assertEqual(service.call_count, 0)


class FailureIsNotDataTests(Base):
    def ql_session(self, *responses):
        session = mock.MagicMock()
        session.post.side_effect = list(responses)
        return session

    def test_sessions_raise_on_http_error_but_not_on_an_empty_day(self):
        for fetch in (ql.fetch_shopify_sessions_via_shopifyql, ql.fetch_shopify_hourly_sessions_via_shopifyql):
            with mock.patch.object(ql, "_make_shopifyql_session", return_value=self.ql_session(response(500))):
                with self.assertRaises(shopify_auth.ShopifyFetchError):
                    fetch("acme", "v", "A1", start_date="2026-12-04", end_date="2026-12-04")
            with mock.patch.object(ql, "_make_shopifyql_session", return_value=self.ql_session(rows())):
                self.assertEqual(fetch("acme", "v", "A1", start_date="2026-12-04", end_date="2026-12-04"), [])

    def test_sessions_recover_from_401(self):
        self.token_service(response(200, {"access_token": "A2"}))
        session = self.ql_session(response(401), rows(["2026-12-04", "5", "1"]))
        with mock.patch.object(ql, "_make_shopifyql_session", return_value=session):
            result = ql.fetch_shopify_sessions_via_shopifyql("acme", "v", "A1")
        self.assertEqual(result, [{"date": "2026-12-04", "sessions": 5, "atc_sessions": 1}])
        self.assertEqual(session.post.call_args.kwargs["headers"]["X-Shopify-Access-Token"], "A2")

    def test_utm_and_referrer_raise_instead_of_returning_nothing(self):
        self.token_service(*[response(200, {"access_token": "A1"})] * 2)
        for fetch in (utm_traffic.fetch_shopify_utm_sessions_daily, utm_traffic.fetch_shopify_referrer_sessions_daily):
            for failure in (response(401), response(500), response(200, {"errors": [{"message": "no"}]})):
                shopify_auth._fresh.clear()
                if failure.status_code == 401:
                    self.token_service(response(200, {"access_token": "A1"}))
                with mock.patch.object(utm_traffic, "_make_shopifyql_session",
                                       return_value=self.ql_session(failure)):
                    with self.assertRaises(shopify_auth.ShopifyFetchError):
                        fetch("acme", "A1", "2026-12-04", "2026-12-04")

    def test_sold_units_failure_is_not_zero(self):
        session = self.ql_session(response(500), response(500), response(500))
        with self.assertRaises(shopify_auth.ShopifyFetchError):
            shopify_orders._fetch_product_sold_units_from_shopifyql("acme", "A1", 1, 7, session)


class FakeOrdersSession:
    """aiohttp session stand-in: replies in order and records the token of each request."""

    def __init__(self, *replies):
        self.replies, self.tokens = list(replies), []

    def __call__(self, **_kwargs):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    def get(self, url, headers):
        self.tokens.append(headers["X-Shopify-Access-Token"])
        status, orders = self.replies.pop(0)
        reply = mock.MagicMock(status=status, headers={})
        reply.json = mock.AsyncMock(return_value={"orders": orders})
        context = mock.MagicMock()
        context.__aenter__ = mock.AsyncMock(return_value=reply)
        context.__aexit__ = mock.AsyncMock(return_value=False)
        return context


class OrderFetchTests(Base):
    def fetch(self, session, status, strict=False):
        with mock.patch.object(shopify_orders.aiohttp, "ClientSession", session), \
             mock.patch.object(shopify_orders.aiohttp, "TCPConnector"):
            return asyncio.run(shopify_orders.fetch_orders_async(
                "https://acme.myshopify.com/admin/api/2025-10", "A1", "s", "e", "created_at_min",
                strict=strict, status=status,
            ))

    def test_401_retries_the_same_page_with_the_new_token(self):
        self.token_service(response(200, {"access_token": "A2"}))
        session, status = FakeOrdersSession((401, []), (200, [{"id": 1}])), {}
        with mock.patch.object(shopify_orders.asyncio, "sleep", new=mock.AsyncMock()):
            self.assertEqual(self.fetch(session, status), [{"id": 1}])
        self.assertEqual(session.tokens, ["A1", "A2"])
        self.assertTrue(status["complete"])

    def test_persistent_401_marks_the_fetch_incomplete(self):
        self.token_service(response(200, {"access_token": "A2"}))
        session, status = FakeOrdersSession((401, []), (401, [])), {}
        self.fetch(session, status)
        self.assertEqual(session.tokens, ["A1", "A2"])
        self.assertEqual((status["complete"], status["failure"]), (False, "HTTP 401"))

    def test_strict_fetch_raises(self):
        self.token_service(response(200, {"access_token": "A1"}))
        with self.assertRaises(shopify_orders.OrderFetchIncomplete):
            self.fetch(FakeOrdersSession((401, [])), {}, strict=True)


class RunOutcomeTests(unittest.TestCase):
    def run_sessions(self, daily):
        """update_sessions_summary with everything around the Shopify fetches faked out."""
        names = ["ensure_session_tables", "update_hourly_sessions_summary_from_shopifyql", "sync_web_vitals_summary",
                 "push_web_vitals_metrics_to_qstash", "revive_connection", "update_last_fetch_timestamp",
                 "update_hour_wise_sales_incremental", "update_daily_city_sessions_summary_from_shopifyql",
                 "update_hourly_city_sessions_summary_from_shopifyql"]
        fakes = {name: mock.MagicMock(return_value=set()) for name in names}
        fakes["update_sessions_summary_from_shopifyql"] = mock.MagicMock(**daily)
        fakes["get_db_cursor"] = mock.MagicMock()
        fakes["get_db_cursor"].return_value.__enter__.return_value = (mock.MagicMock(), mock.MagicMock())
        with mock.patch.multiple(orchestration, **fakes), \
             mock.patch.object(orchestration.alerts, "report"), \
             mock.patch.object(orchestration.aws_background, "is_backfill_active_for", return_value=False):
            result = orchestration.update_sessions_summary(
                1, "Acme", "", "", "", "acme", "v", "A1", orchestration.ZoneInfo("Asia/Kolkata"))
        return result, fakes

    def test_failed_sessions_are_reported_and_the_timestamp_stays(self):
        result, fakes = self.run_sessions({"side_effect": shopify_auth.ShopifyAuthError("HTTP 401")})
        self.assertIn("daily sessions", result["errors"][0])
        fakes["update_last_fetch_timestamp"].assert_not_called()
        fakes["sync_web_vitals_summary"].assert_called_once()  # unrelated steps still run

    def test_successful_sessions_advance_the_timestamp(self):
        result, fakes = self.run_sessions({"return_value": (3, 1)})
        self.assertEqual(result["errors"], [])
        fakes["update_last_fetch_timestamp"].assert_called_once()

    def test_products_with_a_failed_baseline_are_not_written(self):
        cursor = mock.MagicMock()
        cursor.fetchall.return_value = []

        def sold(_shop, _token, product_id, _days, _session):
            if product_id == 2:
                raise shopify_auth.ShopifyFetchError("sold units unavailable")
            return 4

        units = ({(1, 10): {"7d": 1, "30d": 1, "90d": 1}, (2, 20): {"7d": 1, "30d": 1, "90d": 1}},
                 {1: {}, 2: {}})
        with mock.patch.object(shopify_orders, "_ensure_products_sold_units_daily"), \
             mock.patch.object(shopify_orders.aws_background, "get_brand_timezone",
                               return_value=orchestration.ZoneInfo("Asia/Kolkata")), \
             mock.patch.object(shopify_orders, "_fetch_product_sold_units_from_shopifyql", side_effect=sold), \
             mock.patch.object(shopify_orders, "executemany_chunked") as write:
            failed = shopify_orders.upsert_products_sold_units_daily_from_orders(
                1, [], "Acme", "acme", "A1", cursor=cursor, connection=mock.MagicMock(), precomputed_units=units)
        self.assertEqual(failed, 1)
        self.assertEqual([row[:5] for row in write.call_args.args[3]], [(1, 10, 4, 4, 4)])


if __name__ == "__main__":
    unittest.main()
