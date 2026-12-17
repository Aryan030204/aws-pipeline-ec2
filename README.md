<!-- title: Shopify Pipeline -->

# Shopify Pipeline

A multi-brand Shopify data pipeline. It pulls orders, sessions, checkout events, and page-speed data for every configured brand, keeps each brand's own MySQL database up to date, and sends live alerts for sales and site performance.

![Architecture](docs/images/architecture.png)

## What it does

For every brand it manages, the pipeline:

- Fetches new and updated Shopify orders and loads them into that brand's own MySQL database.
- Pulls session and traffic data via ShopifyQL (Shopify's analytics query language).
- Syncs checkout-initiated and buy-now events from MongoDB.
- Syncs page-speed ("web vitals") data from MongoDB.
- Rebuilds dashboard summary tables — but only for the dates that actually changed, not the whole table — including a full payment-mode breakdown (COD, prepaid, partially-prepaid) for both order counts and sales amounts.
- Tracks any checkout/session event type per product variant, not just checkout-initiated and buy-now — new event types are discovered automatically and get their own column, via a separate daily worker.
- Rolls up "bundle" product sales (currently TMC and PTS) — bundle products are discovered automatically from the Shopify product catalog (active products only), not a hardcoded list.
- Sends live alerts to QStash: sales/session numbers and page-speed averages, per brand.
- Triggers the downstream cache pipeline directly after each run finishes, so dashboards pick up fresh data.

Each brand is fully isolated — its own database, its own Shopify store, its own failure boundary. If one brand's run fails, the others still complete.

## How it runs

- **Automatically**, via APScheduler using each brand's configured cron minutes.
- **On demand**, via `POST /trigger` (used for manual runs or by an external pipeline manager).
- Packaged as a Docker container, deployed on an EC2 instance.

## Project structure

The pipeline used to be a single ~10,000-line file. It's now split into focused modules under `pipeline/`, all tied together through `aws_background.py`, which remains the entrypoint.

![Project structure](docs/images/project-structure.png)

| Module | Responsibility |
|---|---|
| `aws_background.py` | Entrypoint, brand configuration, and the facade that re-exports everything below (so nothing else in the repo had to change) |
| `pipeline/state.py` | Shared config and long-lived objects (logger, Flask app, scheduler, brand registries) |
| `pipeline/db.py` | Database connections, retries, and cleanup |
| `pipeline/schema_migrations.py` | Table creation / schema upkeep |
| `pipeline/shopify_orders.py` | Order fetching, transforming, and loading |
| `pipeline/summary_incremental.py` | Rebuilding dashboard summary tables |
| `pipeline/mongo_events.py` | Checkout-initiated / buy-now event sync |
| `pipeline/web_vitals.py` | Page-speed data sync |
| `pipeline/shopifyql_sessions.py` | Session and city-level traffic analytics |
| `pipeline/utm_traffic.py` | UTM and referrer attribution |
| `pipeline/notifications.py` | QStash alerts and webhook triggers |
| `pipeline/orchestration.py` | Runs everything above, per brand, per pipeline tick |
| `bundle_rollups.py` | Bundle product discovery (via the Shopify Admin API, active products only) and sales rollups (TMC, PTS) |
| `workers/events_summary_worker.py` | A separate, smaller worker that rolls up daily event totals — runs as its own Docker container |
| `workers/variant_wise_events_worker.py` | A separate worker that rolls up any Mongo event type, per product variant, into each brand's own database — runs as its own Docker container |
| `workers/checkout_login_status_worker.py` | A separate worker that rolls up daily checkout counts by logged-in/non-logged-in status, per brand and per variant — runs as its own Docker container |
| `backfill scripts/` | Standalone scripts for re-running specific pieces of the pipeline over a historical date range |

## Configuration

Brands are configured through numbered environment variables — one full set per brand index:

```
BRAND_NAME_0=PTS
BRAND_TAG_0=pts
DB_HOST_0=...
DB_USER_0=...
DB_PASSWORD_0=...
SHOP_NAME_0=...
ACCESS_TOKEN_0=...
```

In production, brand configuration is instead pulled from an internal brand-config API. Local/dev runs use `TEST_MODE=true`, which loads brand config from `.env.local` instead and disables outbound QStash calls.

Other important flags:

| Variable | Purpose |
|---|---|
| `SELF_RUN` | `true` runs the configured brand schedules, or runs one job at startup with `BACKFILL_MODE=true`. `false` uses manual triggers only. |
| `BRANDS_CRON_MAP` | Optional JSON map of per-brand cron minute overrides, such as `{"3":"15,45","1":"0,30"}`. A missing, null, or blank override uses the brand's `pipelinecreds.cron` value from the brand-config API. Both sources are read at startup. |
| `BACKFILL_MODE` | `true` = process a specific historical date window instead of "since last run". **Runs once, immediately, whenever the container starts (restart/rebuild)** and then stays idle until restarted or triggered; no recurring ticks (needs `SELF_RUN=true`) |
| `BACKFILL_BRAND_INDICES` | Restrict a backfill run to specific brands |
| `ORDER_FETCH_WINDOW_HOURS` | `24`. Order fetches (normal ticks, catch-up after downtime, backfills) are walked in ascending sub-windows of this many hours, each fetched, loaded and **released** before the next, so memory is bounded by one window instead of the whole date range. A window shorter than this (every normal 10-minute tick) is still one request. `0` = one unbounded window (the pre-fix behaviour). Lower it (e.g. `6`) for brands with very many orders per day |
| `ORDERS_INSERT_MAX_PARAMS` | `20000`. Cap on bound parameters per multi-row INSERT when loading orders (rows per chunk = this / number of columns, never above `BATCH_SIZE` or 2000): about 230 rows for the 86-column orders frame, instead of the old 1000-row (86,000-parameter) statements |
| `PRODUCT_TRAFFIC_DATE_BATCH` | `14`. Dates rebuilt per pass when refreshing `product_traffic_split` (each date is independent). The rows of all dates used to be fetched into memory at once, so a long backfill window grew memory with dates x products x sources (about +130 MB for 30 dates at 2,000 rows/date in the synthetic benchmark); batching bounds it. `0` = all dates at once (the old behaviour) |
| `BACKFILL_MAX_CONCURRENT_BRANDS` | `1`. Brand threads while `BACKFILL_MODE=true` (each thread holds its own sub-window plus an insert chunk, so peak memory is roughly threads x per-thread peak). Normal runs keep `MAX_CONCURRENT_BRANDS` (default `3`) |
| `MEM_PROBE` | `false`. `true` logs one numbers-only line per order sub-window / stream (`MEM_PROBE stage=... brand_index=... rss_mb=... hwm_mb=... threads=... orders=...`) from `/proc/self/status`; `MEM_PROBE_TRACEMALLOC=true` adds the Python heap (slower, diagnosis only) |
| `BRAND_RUN_TIMEOUT_S` | `360` (6 minutes). Time limit per brand in regular (scheduled and manual) runs; backfill runs have none. A brand still running after it is logged as `BRAND_TIMEOUT`, reported as failed in the run metrics, and told to stop at its next step; the run moves on without waiting, so one stuck brand no longer blocks its cron group. While a cut-off brand's thread is still alive, later runs skip that brand (`BRAND_SKIPPED`). `0` disables the limit |
| `SHOPIFY_429_MAX_RETRIES` | `10`. Consecutive "too many requests" (429) replies tolerated per order fetch. Each waits the `Retry-After` Shopify sends (decimals like `2.0` included, kept between 1 and 60 s); past the limit the window is treated as incomplete and retried next run |
| `MONGO_CONNECT_TIMEOUT_MS` / `MONGO_SOCKET_TIMEOUT_MS` / `MONGO_SERVER_SELECTION_TIMEOUT_MS` / `MONGO_QUERY_MAX_TIME_MS` | `10000` / `120000` / `10000` / `120000`. Timeouts on every Mongo client and query the pipeline uses (web vitals, events, app ID mapping), so a stalled Mongo can no longer hang a brand |
| `PENDING_SUMMARY_MAX_DATES` / `PENDING_SUMMARY_MAX_ATTEMPTS` | `60` / `10`. Every loaded order window records its dates in `pipeline_pending_summary_dates` (created automatically in each brand database); they are deleted once every summary rebuilt them. Dates whose rebuild failed (or whose run was cut off) are rebuilt on the next run, at most this many per run, oldest first, and dropped with an error log after this many failed attempts. Each summary now runs on its own, so one failure no longer skips the others, and failures appear in the run metrics |
| `DB_READ_TIMEOUT_S` / `DB_WRITE_TIMEOUT_S` | `300` / `300` (were `120`). MySQL read/write timeouts. Each brand run uses ONE database connection, opened when its turn comes, checked before each step and replaced if the NLB dropped it while idle, and closed when the run ends |
| `APP_CHANNEL_SYNC` | `true`. During every order run, order app IDs missing from the brand's `app_id_mapping` are named via Shopify GraphQL (`order.app.name`), added to the mapping, saved to Mongo. Orders loaded from then on get the channel name; orders already stored with the bare ID are left as they are. A stored mapping with trailing commas is repaired and saved back. `false` turns all of this off |
| `APP_ID_MAPPING_MONGO_URI` | Mongo URI of tenant-router's database (the one holding `pipelinecreds`). Without it and the next var, learned channels are used for the current run only and looked up again every run |
| `APP_ID_MAPPING_MONGO_DB` | Database name from tenant-router's `MONGODB_URI` |
| `APP_ID_MAPPING_MONGO_COLLECTION` | `pipelinecreds` |
| `APP_CHANNEL_MAX_LOOKUPS` | `20`. Unknown app IDs looked up per order window (one aliased GraphQL request) |
| `ALERTS_WEBHOOK_URL` | Where QStash-forwarded sales/web-vitals alerts get delivered |
| `UNMAPPED_PAYMENT_BRANDS` | Comma-separated brand names/tags that use the **unmapped** payment rule (default `editeveryday`): an order with no gateway name at all is reported in `unmapped_orders`/`unmapped_sales`, not as COD. **Every other brand keeps the original rule: a blank gateway name counts as COD** (so brands whose COD orders reach Shopify without a gateway name, such as BBB, still report COD). Names are compared ignoring case and punctuation; set it to an empty string to turn the unmapped rule off everywhere. Defined once in `pipeline/payment_mode.py`; applies to `order_summary`, `hour_wise_sales`, `overall_summary`, the city-wise tables and the discount dashboard's `payment_mode` |
| `PIPELINE_METRICS_SHEET_SWITCH` | `true` (default) = log each run's per-brand metrics to Google Sheets (see below); `false` disables it entirely |
| `PIPELINE_METRICS_SHEET_ID` | The destination spreadsheet's ID (the long id in its URL) |
| `GOOGLE_SHEETS_SERVICE_ACCOUNT_FILE` | Path to a service-account JSON key file, mounted into the container. Use this **or** the next var, not both |
| `GOOGLE_SHEETS_SERVICE_ACCOUNT_JSON_B64` | The same service-account JSON key, base64-encoded, as an env var instead of a mounted file |
| `SLACK_ALERTS_WEBHOOK_URL` | Slack Incoming Webhook for critical pipeline alerts (see "Critical alerts" below). Unset = alerts are only logged. A secret: keep it in `.env` only |
| `SLACK_ALERTS_SWITCH` | `true` (default) = send critical alerts to Slack; `false` = never call Slack (alerts are still logged) |
| `ALERT_ENV_LABEL` | Optional label shown in each alert (Slack and email), e.g. `production` / `staging` (in the email it is the `Environment:` line; every email subject is tagged `[ORDERS-PIPELINE]`) |
| `EMAIL_ALERTS_SWITCH` | `true` (default) = also email every critical alert (Gmail SMTP or AWS SES); `false` = send no email |
| `ALERT_EMAIL_TO` | Alert email recipient(s), comma-separated. Unset = no alert emails |
| `ALERT_EMAIL_FROM` | Sender address for alert emails: the Gmail login, or for SES a verified identity. Unset = no alert emails |
| `GMAIL_APP_PASS` | Google app password of `ALERT_EMAIL_FROM`. Set = alert emails go through Gmail SMTP instead of SES. A secret: keep it in `.env` only |
| `AWS_REGION` | Region of the SES endpoint used for alert emails (falls back to `AWS_DEFAULT_REGION`). AWS credentials are **not** configured here: boto3 uses the default credential chain (the EC2 instance role) |

### Backfill windows (`BACKFILL_MODE`)

With `BACKFILL_MODE=true` the pipeline replaces `shopify_orders` / `shopify_orders_update` for the window `BACKFILL_START_IST` .. `BACKFILL_END_IST` (both **inclusive**, interpreted in each brand's store timezone):

- Shopify is asked for orders whose `created_at` (new orders) / `updated_at` (updated orders) lies in that **exact time range**, and the same range - and only that range - is deleted before the re-fetched rows are inserted. Rows outside the range, even on the same date, are never touched.
- Each **sub-window** (see below) is replaced by its own transaction: the exact range of that sub-window is deleted and its re-fetched rows inserted together, or not at all. A failure part-way leaves the earlier sub-windows replaced and the later ones untouched; re-running the same backfill is idempotent.
- The Shopify fetch is **strict** in backfill mode: an HTTP error or exception mid-pagination aborts the brand's run instead of replacing a window with a partial list. In **every** mode (normal ticks included) the pages of an incomplete fetch are no longer loaded - see "Memory and large order windows".
- Nothing is deleted for a sub-window whose fetch returns no orders (so stale rows in a day Shopify now reports empty are left alone).
- **A date without a time means midnight.** `BACKFILL_END_IST=2026-11-12` means `2026-11-12 00:00:00`, so orders *on* Nov 12 are not in the window (a startup warning says so). To include a whole day use `2026-11-12T23:59:59`. To backfill whole days use `START=<first day>` (or `T00:00:00`) and `END=<last day>T23:59:59`.
- **Backfill mode is a single run.** The pipeline starts the backfill immediately every time the container starts (restart or rebuild), instead of waiting for the next `:00/:10/...` tick, and registers no recurring ticks (they would only repeat the same window and ingest nothing new). `BACKFILL_BRAND_INDICES` still selects the brands. With `SELF_RUN=false` nothing starts by itself (use `POST /trigger`). When the backfill has finished set `BACKFILL_MODE=false` and restart to resume the regular 10-minute schedule - until then no new orders are ingested, and **every restart re-runs the backfill**.

### Memory and large order windows

The order path used to fetch the **whole** window into one list (and a DataFrame, and insert chunks) before releasing anything, so a long backfill - or a catch-up after downtime - needed memory proportional to its size, and up to three brand threads multiplied it. Now (`pipeline/orchestration.py` `_process_order_stream`):

- The overall window is unchanged (`BACKFILL_START_IST..END`, or `last order + 1s .. now`), but it is walked in ascending half-open sub-windows of `ORDER_FETCH_WINDOW_HOURS` (default 24h). Adjacent sub-windows share a boundary, so there is no gap and no overlap; Shopify is asked for `[start, next_start - 1s]` (its bounds are inclusive and whole-second) and a backfill deletes `col >= start AND col < next_start` (the last sub-window keeps the original inclusive end). Boundaries are computed on absolute instants, so DST changes cannot skip or repeat an hour.
- One sub-window is fetched, transformed, loaded and released before the next is fetched. Date sets and counts are aggregated across sub-windows; `products_sold_units_daily` (an **additive** update) is aggregated across them and applied **once** at the end of the stream.
- **An incomplete Shopify fetch is never loaded.** The incremental watermark is just `MAX(created_at / updated_at)` of the table, so loading the pages of an incomplete window could move it past orders that were never fetched. Earlier complete sub-windows stay loaded, the stream stops (and the brand's run reports the error), and the next run resumes at `watermark + 1s`, retrying the failed window and everything after it. A failed SQL load stops the stream the same way.
- Inserts use `to_sql(method="multi")` chunks capped by *parameter count* (`ORDERS_INSERT_MAX_PARAMS`), not just rows.
- `product_traffic_split` (rebuilt for every date of the window after the orders) is rebuilt `PRODUCT_TRAFFIC_DATE_BATCH` dates at a time, each batch in its own stage-table pass and transaction, instead of fetching every date at once.
- During `BACKFILL_MODE` brands run with `BACKFILL_MAX_CONCURRENT_BRANDS` (default 1) threads; normal runs keep `MAX_CONCURRENT_BRANDS`.

A single sub-window is still held in memory, so for a brand with a very large number of orders per day lower `ORDER_FETCH_WINDOW_HOURS`. Monitor with `MEM_PROBE=true` or directly:

```bash
docker exec aws-pipeline sh -c 'grep -E "VmRSS|VmHWM|Threads" /proc/1/status'
docker exec aws-pipeline sh -c 'cat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.events'
docker stats --no-stream aws-pipeline
```

`scripts/memory_benchmark.py` compares the old (whole-window list) and new (bounded sub-window) paths on synthetic orders in fresh subprocesses and reports peak RSS. `MALLOC_ARENA_MAX=2` (an environment variable, not set by default) is the only allocator knob worth an A/B test if `VmHWM` still ratchets after these changes; the pipeline does not call `malloc_trim`.

No secrets or real credentials are ever meant to live in source control — see `.env.local`/`.env` locally, and the deployment's own secret store in production.

### Pipeline run metrics (Google Sheets)

After each run, `pipeline/metrics_logging.py` appends one row per brand (new/updated order counts, affected-date count, sessions/ATC sessions synced, success/error, that brand's own duration) plus one `ALL BRANDS` summary row (aggregated counts, overall run duration), to a monthly worksheet (`Runs-2026-09`, etc., created automatically) in the spreadsheet at `PIPELINE_METRICS_SHEET_ID`. It's entirely best-effort — a Sheets outage, bad credentials, or quota error is logged and never fails or delays the pipeline run.

One-time setup:
1. In Google Cloud Console, create a service account and download its JSON key.
2. Enable the Google Sheets API for that project.
3. Share your destination spreadsheet with the service account's email (found in the JSON key, `client_email`) as **Editor**.
4. Set `PIPELINE_METRICS_SHEET_ID` (from the spreadsheet's URL) and either `GOOGLE_SHEETS_SERVICE_ACCOUNT_FILE` or `GOOGLE_SHEETS_SERVICE_ACCOUNT_JSON_B64`.

### Critical alerts (email + Slack)

`pipeline/alerts.py` delivers every critical operational failure (and every recovery) to **both** channels, in this order: an email through Gmail SMTP or AWS SES (`ALERT_EMAIL_TO`), then Slack (`SLACK_ALERTS_WEBHOOK_URL`). Neither is a fallback for the other: if the email fails, Slack is still sent, and a Slack failure does not affect the email. Both are rendered from the same alert event. It is separate from the QStash business alerts (`ALERTS_WEBHOOK_URL`).

| Alert | When |
|---|---|
| `BRAND_FAILED` | A brand's run crashed, or its sessions step failed |
| `BRAND_TIMEOUT` | A brand hit `BRAND_RUN_TIMEOUT_S` and was cut off (a later `BRAND_SKIPPED` of that brand counts on the same alert) |
| `DB_FAILURE` | A brand's run ended on a database error, or its orders load / summary rebuild / pending-date bookkeeping failed |
| `SHOPIFY_API_FAILURE` | The Shopify order fetch gave up after its retries; the alert carries the HTTP status (`HTTP 401`, `HTTP 503`, ...) or `timeout` / `network error` |
| `RUN_ABORTED` | A whole run failed before its brands ran, e.g. a preflight schema migration error |
| `DISCOVERY_FAILED` | At startup, the brand list or a brand's config could not be loaded, so brands are not being processed until a restart. `/health` returns 503 when no brand could be discovered |
| `SUMMARY_DATES_DROPPED` | Summary dates failed `PENDING_SUMMARY_MAX_ATTEMPTS` times and are no longer retried (rebuild them by hand) |

Each failure email (not Slack, not recoveries) ends with a **Recent log** block: the last 50 log lines from the failing brand's thread up to the error, plus the 2 lines right after it. The worker waits up to 3 s for those trailing lines, and the block is capped at 20,000 characters (the oldest lines are dropped first). `ALERT_*` lines are left out.

Each failure (type + brand + component) is sent **once**; repeats are only counted. When the same brand later completes a run without it, one `✅ RECOVERED` message is sent. Delivery is best effort: one background thread takes each alert from a bounded queue (100) and sends the email, then the Slack message. The SES client uses 5 s connect / 5 s read timeouts and 2 attempts, and Slack a 5 s timeout. Those bound each network call, not the total time, so a slow SES endpoint delays the Slack message for that alert (and the alerts queued behind it), never the pipeline: `report()` only queues, and a full queue drops the alert with `ALERT_QUEUE_FULL`. An SES or Slack outage, missing credentials or a bad URL is logged and never affects the pipeline. Alert state is in memory, so a restart forgets it. Failures of the UTM / referrer / traffic split / bundle steps are not alerted (they stay in the run metrics sheet). Log lines: `ALERT_EMITTED`, `ALERT_DEDUPED`, `ALERT_RECOVERED`, `ALERT_QUEUE_FULL`, `ALERT_EMAIL_SENT`, `ALERT_EMAIL_FAILED` (with the SES error code, e.g. `MessageRejected`), `ALERT_SLACK_FAILED`, `RUN_OUTCOME`. Container/process death, OOM and host failure cannot be alerted from inside the app and need external monitoring.

**Gmail SMTP for alert emails** (used when `GMAIL_APP_PASS` is set): create an app password for the `ALERT_EMAIL_FROM` account (it needs 2-Step Verification) and put it in `.env`. The host must reach `smtp.gmail.com:587`. A failed Gmail send is logged as `ALERT_EMAIL_FAILED ... via=gmail_smtp` and is not retried through SES.

**SES setup for alert emails** (used when `GMAIL_APP_PASS` is unset):
1. Verify `ALERT_EMAIL_FROM` (address or domain) in SES, in the region set by `AWS_REGION`.
2. While the account is in the SES sandbox, also verify each `ALERT_EMAIL_TO` address, or request production access.
3. Give the EC2 instance role `ses:SendEmail` permission.
4. The container must reach the instance role through instance metadata. With IMDSv2, set the instance's metadata hop limit to 2; otherwise boto3 finds no credentials inside Docker (logged as `ALERT_EMAIL_FAILED error=NoCredentialsError`).

## Running it locally

```bash
pip install -r requirements.txt
python aws_background.py
```

With `TEST_MODE=true`, this loads brand config from `.env.local`, starts the scheduler, and serves the API on port 5000.

Check it's alive:

```bash
curl http://localhost:5000/health
```

Trigger a run manually:

```bash
curl -X POST http://localhost:5000/trigger \
  -H "Content-Type: application/json" \
  -H "x-pipeline-key: <PIPELINE_AUTH_HEADER>" \
  -d '{"runId": "manual-test-1"}'
```

## API endpoints

| Endpoint | Method | Purpose |
|---|---|---|
| `/health` | GET | Liveness check, returns `{"status": "healthy", ...}`; HTTP 503 `{"status": "degraded", ...}` when brand discovery failed at startup |
| `/trigger` | POST | Runs the pipeline immediately. Requires an `x-pipeline-key` header and a JSON body with a `runId`. Optional `brandIds` (a list, or a single `brandId`) restricts the run to just those brands, independent of `BRANDS_CRON_MAP` grouping - omitted, it runs every active brand as before |

## Deployment

Runs as four Docker services (see `docker-compose.yml`):

- **`shopify-pipeline`** — the main pipeline described above.
- **`events-summary-worker`** — a separate container running two independent schedules. The master `events_summary` table (daily event totals across all brands) keeps its original once-daily schedule. On top of that, every 15 minutes it incrementally ingests raw `alerts.sessions` events (watermark-based, per brand) into each CI-events-enabled brand's own `raw_mongo_events` table (every document key becomes a column, nested `data` is flattened, new keys add columns automatically, `createdAt`/`updatedAt` kept as UTC and IST), deletes the now-ingested documents from Mongo so the cluster doesn't fill up on storage, and rolls the newly-ingested dates up into `hourly_sessions_summary_shopify`/`daily_ci_events_summary`/`daily_buy_now_events_summary`/`overall_summary`. Every dynamic column is text, so a value is never turned into NULL for not fitting a type; a value that can't get its own column (column cap, MySQL row-size limit, colliding key names) is kept as JSON in that row's `extra_data` column, so nothing is lost before the Mongo document is deleted. The table is created per brand on first use, with only the indexes the rollups and the purge need (`event_type, created_at_utc`, `created_at_utc` and `created_at_ist`). Tables created earlier are upgraded automatically (what `migrations/008` and `009` do): the worker checks each brand's indexes once per process and, if any is missing, runs one online `ALTER` (`ALGORITHM=INPLACE, LOCK=NONE`, so reads and inserts continue) on a background thread, one brand at a time, on its own connection without the pool's read timeout. It adds `idx_type_created` and `idx_created_at_ist` and drops the redundant `idx_event_type`; `idx_session_id` / `idx_cart_token` are never dropped automatically. The build reads the whole table once (an I/O burst; watch the EBS balance). A MySQL named lock stops two processes building the same table, the ALTER waits at most `MONGO_EVENTS_INDEX_LOCK_WAIT_S` (default 300) for the table's metadata lock, and a failed build is retried after `MONGO_EVENTS_INDEX_RETRY_S` (default 6 h). Set `MONGO_EVENTS_AUTO_INDEXES=false` to turn it off and apply the migration files by hand instead. Log lines: `RAW_EVENTS_INDEX_UPGRADE_QUEUED` / `_STARTED` / `_DONE` / `_FAILED` / `_SKIPPED`. Each cycle the rollups read the checkout_initiated / buy_now rows of the affected window once (a cycle-scoped cache in `pipeline/mongo_events_sql.py`, capped by `MONGO_EVENTS_ROW_CACHE_MAX_ROWS`, default 300000, falling back to per-rollup queries above it) instead of once per rollup, and they only run when the ingested batch contained one of those two event types. Copying the legacy `mongo_events_summary` history into `raw_mongo_events` is OFF by default (`MONGO_EVENTS_LEGACY_COPY=true` starts it; it resumes where it stopped and is throttled by `MONGO_EVENTS_LEGACY_COPY_MAX_SECONDS`) because the summary tables already hold every past day and the copy is a heavy sustained write load; the legacy table is left untouched, so old dates can still be recomputed from it. Older history can be loaded with `backfill scripts/backfill_mongo_events_summary.py`. **Rollups are durable and all-or-nothing:** the dates of every ingested `checkout_initiated` / `buy_now` event are written to the brand's `ci_rollup_pending_dates` table *before* the Mongo documents are deleted, and a date is removed only after all five rollups of its window committed (consecutive dates are rolled up as one window, never across a gap). A rollup that fails is rolled back (it never leaves zeroed counts for the next one to commit), logged as `CI_ROLLUP_INCOMPLETE`, and retried every cycle (`MONGO_EVENTS_ROLLUP_MAX_ATTEMPTS`, default 48, then it waits for the next event on that date). The hourly `ci_events` / `buy_now_events` write only touches the hours that changed instead of zeroing the whole range first. After the slow ingest the connection is revived if the NLB dropped it, and on the first cycle after a start the last `MONGO_EVENTS_STARTUP_RECONCILE_DAYS` (default 2) days are queued again, so days whose rollup was lost earlier or during a restart are repaired.
- **`variant-wise-events-worker`** — a separate container that rolls up any event type (read from `raw_mongo_events`, not Mongo directly), per product variant, into each brand's own database, every 30 minutes.
- **`checkout-login-status-worker`** — a separate container that rolls up daily checkout counts by logged-in/non-logged-in status, per brand, every 6 hours (00:00/06:00/12:00/18:00 IST).
- **`pnl-worker`** — a separate container that builds the daily brand-level P&L (`overall_pnl`) in each brand DB at 00:10 IST, from the summary tables plus the brand's cost config in the arch-auth Mongo `total_config` collection. Right before that it syncs paid-ads spend for exactly the dates it is rebuilding: for every brand with a credential document in Mongo (`meta_ads_credentials` / `google_ads_credentials`, pasted on the dashboard's P&L page) it pulls that channel's daily spend and upserts it into `pnl_meta_ad_spend_rollup` / `pnl_google_ad_spend_rollup` (`migrations/004_pnl_ad_spend_rollups.sql`, per brand DB). Brands without a document for a channel are skipped for it. Needs `PASSWORD_AES_KEY` (same as the dashboard, to decrypt tokens) and, for Google only, `GOOGLE_ADS_CLIENT_ID`, `GOOGLE_ADS_CLIENT_SECRET` and `GOOGLE_ADS_DEVELOPER_TOKEN`; `META_API_VERSION` / `GOOGLE_ADS_API_VERSION` are optional. A failed pull is logged, written to the document's `last_error`, and that line falls back to the configured cost.

The behavioral/click/session intent-events worker that used to run here now runs as its own service outside this repo; its retired code is kept under [`dead_code/`](dead_code/README.md).

To deploy an update on the server: pull the latest code on the branch that's live, rebuild, and restart:

```bash
cd ~/pipelines/aws-pipeline-ec2
git pull origin master
docker compose build shopify-pipeline events-summary-worker variant-wise-events-worker checkout-login-status-worker
docker compose up -d shopify-pipeline events-summary-worker variant-wise-events-worker checkout-login-status-worker
```

`checkout-login-status-worker`'s own schedule is every 6 hours, so after deploying a change to it, optionally trigger one immediate run instead of waiting for the next scheduled tick:

```bash
docker compose exec -T checkout-login-status-worker \
  python -c "from workers.checkout_login_status_worker import run_worker; run_worker()"
```

### Cache pipeline trigger

The cache pipeline runs as its own container (`cache-pipeline`) on the same EC2 host, joined to the same Docker network (`pipeline-net`) as `shopify-pipeline`. After each full run finishes, the pipeline fires a plain `GET http://cache-pipeline:8080/trigger-pipeline` — no QStash involved, just a direct container-to-container call over the shared network.

This request runs in a background thread, so the pipeline doesn't wait for the cache rebuild to finish before moving on. Whenever the response does come back, only a short summary (status + brand count) is logged — not the full per-brand/per-date result body.

### Per-brand cron groups

Each brand uses its nonempty `BRANDS_CRON_MAP` override first, then the `cron` field returned by the brand-config API. Values are cron minute expressions, so `0,30` runs at :00 and :30 each hour in Asia/Kolkata. Brands sharing the same expression run in one scheduler job with `max_instances=1`. A brand with no effective schedule or an invalid selected expression runs via `POST /trigger`. Restart the pipeline to pick up changes to either source. A manual trigger queues its own one-off job.

## Triggering a worker manually

Every standalone worker (`pnl`, `events-summary`, `variant-wise-events`, `checkout-login-status`) can be run on demand, once, without waiting for its own schedule. Both knobs below use the same registry in `workers/registry.py`, so adding a worker there makes it available to both.

### From a shell

```bash
python -m workers.run list                                      # what's available
python -m workers.run pnl                                       # default window
python -m workers.run pnl --start 2026-09-01 --end 2026-09-15   # backfill a range
python -m workers.run checkout-login-status --as-of 2026-09-10T00:05:00+05:30
python -m workers.run pnl --env-file env                        # load a specific dotenv file
```

It loads `.env` (or a file named `env`) unless `--env-file` says otherwise, forces the worker's `*_SELF_RUN` flag off, runs it in the foreground, and exits 0/1. Inside Docker:

```bash
docker compose exec -T shopify-pipeline python -m workers.run pnl
```

### Over HTTP (main pipeline container, port 5000)

```bash
curl http://localhost:5000/workers                                       # list + last run per worker
curl -X POST http://localhost:5000/workers/pnl/trigger \
  -H "x-pipeline-key: $PIPELINE_AUTH_HEADER" \
  -H "Content-Type: application/json" \
  -d '{"start": "2026-09-01", "end": "2026-09-15"}'                      # body optional
curl http://localhost:5000/workers/pnl/status                            # running / succeeded / failed
```

The trigger spawns `python -m workers.run <name>` as a child process of the pipeline container, so the worker's output shows up in `docker logs shopify-pipeline`. One run per worker at a time; a second trigger while one is running returns 409.

## Data purge

The data purge is no longer part of this repo: it is its own pipeline in the sibling folder `data-purge-pipeline/`
(archive old rows to S3, verify, optionally delete; runs on the 1st and 16th). See that project's README and `.env.example`.
Nothing in this pipeline reads the `DATA_PURGE_*` / `PURGE_*` variables any more.

## State in the city-wise tables

`daily_city_sessions_summary_shopify`, `hourly_city_sessions_summary_shopify`, `daily_citywise_summary` and `hourly_citywise_summary` have a `state` column, and it is **part of the primary key**: one row per date (and hour), city **and state**, because the same city name exists in several states.

- **Readers must aggregate** if they want city totals: `SELECT date, city, SUM(total_orders), ... GROUP BY date, city`.
- Orders take the state from the shipping address (`shipping_province`); sessions from ShopifyQL `session_region` (IP location). The two can legitimately differ. Values are lowercase, `Unknown` when blank.
- If one source spells a state differently, orders and sessions land in separate rows. Add the mapping to `STATE_ALIASES` in `pipeline/region.py` and rebuild the affected dates.
- Each sync now **replaces** the city session rows for the dates (hourly: the hours) it fetched, so older rows are not counted twice. A response that hits the 10,000-row query limit is only upserted, with a warning.

**Rollout order:** run `migrations/010_add_state_to_city_tables.sql` on every brand database (off-peak; it rebuilds the tables), **then** deploy. On a database without it the pipeline writes no city-wise data and logs an error naming the migration.

**History:** rows from before the deploy have `state = 'Unknown'`. To fill them, per brand and in short ranges (it fetches one day at a time):

```bash
python "backfill scripts/backfill_citywise_summary.py" --start-date 2026-11-01 --end-date 2026-11-07 --brand-index 3
```

The old `backfill scripts/aws_data_update.py` copy was not updated; do not use it to write city-wise data.

**`gross_revenue`** (both city summaries) = line price x quantity, before discounts and without shipping - the same definition as `gross_summary.overall_sale`. `total_revenue` is unchanged (order totals). The column is added automatically at startup. Cancelled and refunded orders are included in both.

**Multi-item orders and `Unknown`:** only an order's first line row in `shopify_orders` stores the address, so the rebuild used to count every multi-item order under city `Unknown` as well. It now takes one row per order first, so `Unknown` order counts are lower and city totals add up to the number of orders.

Rows rebuilt before this change show `gross_revenue = 0` and the old `Unknown` counts. To correct past dates from the database alone (no Shopify calls):

```bash
python "backfill scripts/backfill_citywise_summary.py" --summaries-only --start-date 2026-11-01 --end-date 2026-11-30 --brand-index 3
```

## Testing

```bash
python -m unittest discover -p "test_*.py"
```

Covers brand-activation filtering, bundle rollup logic, UTM source mapping, and the events summary worker.

## Backfill scripts

`backfill scripts/` holds standalone tools for re-running one specific piece of the pipeline over a chosen date range — useful for fixing a gap in historical data without re-running everything.

| Category | Examples |
|---|---|
| Orders & addresses | `backfill_shopify.py`, `backfill_shopify_order_addresses.py`, `backfill_shopify_order_tags.py` |
| Returns / RTO | `backfill_returns_fact_order_created_date.py`, `backfill_rto_summary.py` |
| Checkout / buy-now events | `backfill_checkout_initiated_ci_events.py`, `backfill_buy_now_events.py`, and their variant-level counterparts |
| Variant-wise events | `backfill_variant_wise_events_summary.py` |
| Sessions & web vitals | `backfill_hourly_sessions.py`, `backfill_web_vitals_summary.py`, `backfill_daily_web_vitals_summary.py` |
| UTM & traffic | `utm_sessions_backfill.py`, `referrer_sessions_backfill.py`, `backfill_product_traffic_split.py` |
| Bundles | `bundle_rollup_backfill.py` |
| Payment mode breakdown | `backfill_payment_mode_breakdown_columns.py` — cod/prepaid/ppcod order counts and sales amounts only, on `hour_wise_sales` and `overall_summary` |

Each script is run directly with Python and reads the same brand configuration as the main pipeline.

## Once-per-process schema checks

The ETL's idempotent schema work (the per-brand preflight column checks, `ensure_summary_tables`, the `returns_fact` check) used to re-run on every 10-minute tick: ~24 `SHOW COLUMNS`, ~21 `CREATE TABLE IF NOT EXISTS`, several more `SHOW COLUMNS` and three `ALTER TABLE overall_summary ADD COLUMN` statements that always failed on an up-to-date table, per brand per tick. They now run once per brand per process and are remembered only when they succeeded (a failed check is retried next tick). A restart/redeploy re-checks everything, so new migrations still apply on deploy. `overall_summary` columns are added only when `SHOW COLUMNS` says they are missing.

`SET SESSION autocommit=1` in the incremental summary run is now scoped by `autocommit_session` and reset to `0` before the pooled connection is returned (it used to leak into every later user of the connection).
