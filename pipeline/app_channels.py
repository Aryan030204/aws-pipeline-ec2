"""
Sales-channel (app ID) mapping upkeep.

Each brand's `app_id_mapping` (Shopify app ID -> sales-channel name) is built once at onboarding from a small sample
of recent orders. An order from a channel that is not in it is stored with the bare app ID as `order_app_name`, and
the dashboard's Channel filter then shows numbers. During every order run this module:

  1. parses the stored mapping leniently (a trailing comma no longer silently empties it),
  2. looks up the name of every order app ID missing from it (Shopify Admin GraphQL `order.app.name`; the REST orders
     the pipeline fetches carry only `app_id`), one aliased query per window,
  3. saves the new entries to the brand's `pipelinecreds` document in Mongo (only missing keys are added, existing
     names are never changed; compare-and-set so a concurrent dashboard edit is not overwritten),
  4. renames rows already stored with the bare ID, returning their dates so the summaries get rebuilt.
"""

import json
import os
import re
from typing import Dict, Iterable, Optional, Set, Tuple

from pipeline.state import http_session, logger

APP_CHANNEL_SYNC = os.environ.get("APP_CHANNEL_SYNC", "true").strip().lower() == "true"
APP_ID_MAPPING_MONGO_URI = os.environ.get("APP_ID_MAPPING_MONGO_URI", "").strip()
APP_ID_MAPPING_MONGO_DB = os.environ.get("APP_ID_MAPPING_MONGO_DB", "").strip()
APP_ID_MAPPING_MONGO_COLLECTION = (
    os.environ.get("APP_ID_MAPPING_MONGO_COLLECTION", "pipelinecreds").strip() or "pipelinecreds"
)
try:
    APP_CHANNEL_MAX_LOOKUPS = max(1, int(os.environ.get("APP_CHANNEL_MAX_LOOKUPS", "20")))
except ValueError:
    APP_CHANNEL_MAX_LOOKUPS = 20

GRAPHQL_API_VERSION = "2026-01"
SAVE_ATTEMPTS = 3
ORDER_TABLES = ("shopify_orders", "shopify_orders_update")

_TRAILING_COMMA = re.compile(r",\s*([}\]])")
_warned_no_mongo = False


# ---------------------------
# Parsing
# ---------------------------
def parse_app_id_mapping(raw: Optional[str]) -> Tuple[Dict[str, str], bool, bool]:
    """(mapping, repaired, usable). `repaired` = it only parsed after dropping trailing commas (so the corrected JSON
    should be saved back). `usable` = False when it could not be parsed at all: the caller must not learn into it or
    save over it, because that would wipe whatever the original held."""
    text = (raw or "").strip()
    if not text:
        return {}, False, True
    try:
        parsed = json.loads(text)
        repaired = False
    except ValueError:
        try:
            parsed = json.loads(_TRAILING_COMMA.sub(r"\1", text))
            repaired = True
        except ValueError:
            return {}, False, False
    if not isinstance(parsed, dict):
        return {}, False, False
    return {str(k): str(v) for k, v in parsed.items()}, repaired, True


def clean_app_name(raw_name: str, brand_name: Optional[str]) -> str:
    """Same rule as onboarding (deployment-service shopify_utils.get_dynamic_app_id_mapping):
    "Gokwik <> Bla Bli Blu" -> "Gokwik" (drop the side that is the brand, else keep the first part)."""
    name = (raw_name or "").strip()
    if " <> " not in name:
        return name
    parts = [p.strip() for p in name.split("<>")]
    brand = (brand_name or "").strip().lower()
    if len(parts) > 1 and parts[1].lower() == brand:
        return parts[0]
    if len(parts) > 1 and parts[0].lower() == brand:
        return parts[1]
    return parts[0]


# ---------------------------
# Discovery
# ---------------------------
def unknown_app_ids(orders: Iterable[Dict], mapping: Dict[str, str]) -> Dict[str, str]:
    """{app_id: id of one order from that app} for order app IDs missing from the mapping."""
    found: Dict[str, str] = {}
    for order in orders:
        app_id = order.get("app_id")
        order_id = order.get("id")
        if not app_id or not order_id:
            continue
        key = str(app_id)
        if key not in mapping and key not in found:
            found[key] = str(order_id)
    return found


def lookup_app_names(
    shop_name: str,
    access_token: str,
    order_ids_by_app_id: Dict[str, str],
    brand_name: Optional[str] = None,
) -> Dict[str, str]:
    """{app_id: channel name} for as many of the given app IDs as Shopify names, in ONE aliased GraphQL call (capped
    at APP_CHANNEL_MAX_LOOKUPS). An ID Shopify does not name, or any request error, is simply left out: its orders
    keep the bare ID for now and it is retried on the next run."""
    items = list(order_ids_by_app_id.items())[:APP_CHANNEL_MAX_LOOKUPS]
    if not items or not shop_name or not access_token:
        return {}
    fields = "\n".join(
        f'  o{i}: order(id: "gid://shopify/Order/{int(order_id)}") {{ app {{ id name }} }}'
        for i, (_, order_id) in enumerate(items)
    )
    url = f"https://{shop_name}.myshopify.com/admin/api/{GRAPHQL_API_VERSION}/graphql.json"
    try:
        resp = http_session.post(
            url,
            json={"query": f"query {{\n{fields}\n}}"},
            headers={"X-Shopify-Access-Token": access_token, "Content-Type": "application/json"},
            timeout=30,
        )
        if resp.status_code != 200:
            logger.warning(f"[{brand_name}] app name lookup failed: HTTP {resp.status_code}")
            return {}
        data = (resp.json() or {}).get("data") or {}
    except Exception as e:
        logger.warning(f"[{brand_name}] app name lookup failed: {e}")
        return {}

    names: Dict[str, str] = {}
    for i, (app_id, _) in enumerate(items):
        app = ((data.get(f"o{i}") or {}).get("app")) or {}
        gid, raw_name = app.get("id"), app.get("name")
        # The order's app must be the one we asked about (the gid ends with the REST app_id).
        if not gid or not raw_name or str(gid).rsplit("/", 1)[-1] != app_id:
            continue
        name = clean_app_name(raw_name, brand_name)
        if name:
            names[app_id] = name
    return names


# ---------------------------
# Persistence (Mongo pipelinecreds)
# ---------------------------
def mongo_configured() -> bool:
    return bool(APP_ID_MAPPING_MONGO_URI and APP_ID_MAPPING_MONGO_DB)


def _mapping_collection():
    """(client, collection), or (None, None) when Mongo is not configured."""
    global _warned_no_mongo
    if not (APP_ID_MAPPING_MONGO_URI and APP_ID_MAPPING_MONGO_DB):
        if not _warned_no_mongo:
            logger.warning(
                "APP_ID_MAPPING_MONGO_URI / APP_ID_MAPPING_MONGO_DB not set: learned sales channels are used for the "
                "current run but NOT saved, so they are looked up again on every run"
            )
            _warned_no_mongo = True
        return None, None
    from pymongo import MongoClient

    client = MongoClient(APP_ID_MAPPING_MONGO_URI, serverSelectionTimeoutMS=10000)
    return client, client[APP_ID_MAPPING_MONGO_DB][APP_ID_MAPPING_MONGO_COLLECTION]


def save_app_id_mapping(
    brand_index: int,
    new_entries: Dict[str, str],
    brand_name: Optional[str] = None,
    collection=None,
) -> bool:
    """Adds the missing entries to the brand's stored mapping and saves it (also rewriting a repaired mapping as
    valid JSON). Existing names are never changed. The write is compare-and-set on the exact string just read, so
    a dashboard edit in between makes it re-read and merge again instead of being overwritten. On success the
    process env is updated, so the next run uses the new mapping without a restart."""
    client = None
    if collection is None:
        client, collection = _mapping_collection()
        if collection is None:
            return False
    try:
        for _ in range(SAVE_ATTEMPTS):
            doc = collection.find_one({"brand_id": brand_index}, {"app_id_mapping": 1})
            if doc is None:
                logger.error(f"[{brand_name}] no pipelinecreds document for brand_id={brand_index}; mapping not saved")
                return False
            current_raw = doc.get("app_id_mapping") or ""
            current, repaired, usable = parse_app_id_mapping(current_raw)
            if not usable:
                logger.error(
                    f"[{brand_name}] stored app_id_mapping is not valid JSON and could not be repaired; "
                    "not overwriting it - fix it by hand"
                )
                return False
            merged = dict(current)
            for app_id, name in new_entries.items():
                merged.setdefault(app_id, name)
            if merged == current and not repaired:
                os.environ[f"APP_ID_MAPPING_{brand_index}"] = current_raw
                return True
            new_raw = json.dumps(merged, indent=4, ensure_ascii=False)
            result = collection.update_one(
                {"brand_id": brand_index, "app_id_mapping": current_raw},
                {"$set": {"app_id_mapping": new_raw}},
            )
            if result.matched_count:
                os.environ[f"APP_ID_MAPPING_{brand_index}"] = new_raw
                added = sorted(set(merged) - set(current))
                logger.info(
                    f"[{brand_name}] saved app_id_mapping: added {added}"
                    f"{' (also repaired invalid JSON)' if repaired else ''}"
                )
                return True
            logger.info(f"[{brand_name}] app_id_mapping changed while saving; re-reading and merging again")
        logger.error(f"[{brand_name}] app_id_mapping not saved: it kept changing during {SAVE_ATTEMPTS} attempts")
        return False
    except Exception as e:
        logger.error(f"[{brand_name}] saving app_id_mapping failed: {e}")
        return False
    finally:
        if client is not None:
            client.close()


# ---------------------------
# Rows already stored with the bare ID
# ---------------------------
def rename_rows_with_bare_ids(cursor, connection, learned: Dict[str, str], brand_name: Optional[str] = None) -> Set[str]:
    """Sets order_app_name for rows that still hold the bare app ID (name == ID), in both order tables. Returns the
    created dates touched, so their summaries (sales_summary matches channel names) get rebuilt."""
    dates: Set[str] = set()
    renamed = 0
    for app_id, name in learned.items():
        for table in ORDER_TABLES:
            cursor.execute(
                f"SELECT DISTINCT created_date FROM {table} WHERE order_app_id = %s AND order_app_name = %s",
                (app_id, app_id),
            )
            for row in cursor.fetchall() or []:
                value = row.get("created_date") if isinstance(row, dict) else row[0]
                if value:
                    dates.add(value.isoformat() if hasattr(value, "isoformat") else str(value))
            cursor.execute(
                f"UPDATE {table} SET order_app_name = %s WHERE order_app_id = %s AND order_app_name = %s",
                (name, app_id, app_id),
            )
            renamed += cursor.rowcount or 0
    connection.commit()
    if renamed:
        logger.info(f"[{brand_name}] renamed {renamed} order row(s) from bare app IDs to channel names ({len(dates)} date(s))")
    return dates
