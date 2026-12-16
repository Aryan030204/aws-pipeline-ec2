"""
Recovery from a rejected (expired) Shopify access token.

Tokens are loaded once at startup, but new brands have expiring tokens. When Shopify answers 401, ask
deployment-service (the only place tokens are refreshed) for the current one, remember it for the shop and
send the request once more. Permanent tokens come back unchanged, so the 401 is simply reported.

A request that cannot be authenticated raises ShopifyAuthError: it is never "no data".
"""

import os
import threading
from typing import Callable, Dict

import requests

from pipeline.state import logger

TOKEN_REQUEST_TIMEOUT_S = 120  # longer than the service can wait for another worker's refresh


class ShopifyFetchError(RuntimeError):
    """Shopify did not return the data. An empty but successful response is not an error."""


class ShopifyAuthError(ShopifyFetchError):
    """Shopify rejected the token and no working one could be obtained."""


_brand_ids: Dict[str, int] = {}  # shop -> brand_id
_fresh: Dict[str, str] = {}  # shop -> token that replaced the one loaded at startup
_locks: Dict[str, threading.Lock] = {}
_guard = threading.Lock()


def _shop(shop_or_url: str) -> str:
    host = str(shop_or_url or "").split("://")[-1].split("/")[0].lower()
    return host[: -len(".myshopify.com")] if host.endswith(".myshopify.com") else host


def register(shop_name: str, brand_id: int) -> None:
    """Call whenever a brand's token is (re)loaded."""
    with _guard:
        _brand_ids[_shop(shop_name)] = int(brand_id)
        _fresh.pop(_shop(shop_name), None)


def current_token(shop_or_url: str, access_token: str) -> str:
    return _fresh.get(_shop(shop_or_url), access_token)


def refresh(shop_or_url: str, rejected_token: str) -> str:
    """A token that differs from the rejected one, or ShopifyAuthError."""
    shop = _shop(shop_or_url)
    with _guard:
        lock = _locks.setdefault(shop, threading.Lock())
    with lock:
        cached = _fresh.get(shop)
        if cached and cached != rejected_token:
            return cached  # another thread already replaced it

        base_url = os.environ.get("SHOPIFY_TOKEN_SERVICE_URL", "").rstrip("/")
        key = os.environ.get("SHOPIFY_TOKEN_SERVICE_KEY", "")
        brand_id = _brand_ids.get(shop)
        if not base_url or not key or brand_id is None:
            raise ShopifyAuthError(f"Shopify rejected the token for {shop} (HTTP 401) and it cannot be renewed here")
        try:
            response = requests.post(
                f"{base_url}/internal/shopify/token",
                json={"brand_id": brand_id, "stale_token": rejected_token},
                headers={"x-token-service-key": key},
                timeout=TOKEN_REQUEST_TIMEOUT_S,
                allow_redirects=False,
            )
            body = response.json()
        except Exception as error:
            raise ShopifyAuthError(f"token service request failed for brand {brand_id}: {type(error).__name__}") from None
        if response.status_code != 200:
            code = str(body.get("error", ""))[:60] if isinstance(body, dict) else ""
            logger.error(f"Token service returned HTTP {response.status_code} {code} for brand {brand_id}")
            raise ShopifyAuthError(f"token service returned {response.status_code} {code} for brand {brand_id}")

        token = body.get("access_token")
        if not token or token == rejected_token:
            raise ShopifyAuthError(f"Shopify rejected the token for brand {brand_id} (HTTP 401) and there is no newer one")
        _fresh[shop] = token
        logger.info(f"Picked up a new Shopify token for brand {brand_id}")
        return token


def send(shop_or_url: str, access_token: str, request: Callable[[str], object]):
    """request(token) -> response. On 401, renew the token and send exactly once more."""
    token = current_token(shop_or_url, access_token)
    response = request(token)
    if getattr(response, "status_code", None) != 401:
        return response
    response = request(refresh(shop_or_url, token))
    if response.status_code == 401:
        raise ShopifyAuthError(f"Shopify rejected the renewed token for {_shop(shop_or_url)} (HTTP 401)")
    return response
