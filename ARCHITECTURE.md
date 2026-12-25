# Tomato Live — System Architecture

## 1. High-Level Overview

Tomato Live is a single-city food delivery dispatch and live tracking backend designed for 50,000+ orders/day (~0.6 orders/sec average, 2–5 orders/sec peak burst) and high-frequency rider GPS ingestion (pings every 5 seconds).

The system ships as **one deployable (`uvicorn app.main:app`)** with clear module boundaries. The HTTP API and the async dispatch worker never share call stacks — they communicate exclusively through a **PostgreSQL Transactional Outbox** and **Redis Streams**. Setting `ENABLE_WORKER=false` lets additional API replicas run purely stateless while separate worker replicas consume the same queue.

```mermaid
flowchart LR
    Clients["Customers / Restaurants / Eval Suite"] --> API["FastAPI HTTP API (/docs)"]
    Riders["Riders (GPS ping / 5s)"] --> API
    Payments["Payment Provider (HMAC Webhook)"] --> API

    API --> PG["PostgreSQL (Source of Truth + Outbox)"]
    API --> Redis["Redis / Valkey (GEO + TTL + Streams + Pub/Sub)"]

    PG --> Relay["Outbox Relay (250ms / Event wake)"]
    Relay --> Stream["Redis Stream: dispatch:stream"]
    Stream --> Worker["Async Dispatch Worker (XREADGROUP)"]
    Worker --> PG
    Worker --> Redis

    Sweeper["1s Sweeper (Expiry + Recovery + Flush + Prune)"] --> PG
    Sweeper --> Redis

    Redis --> SSE["SSE Gateway (GET /api/orders/:id/track)"]
    SSE --> Clients

    API --> Groq["Groq API (openai/gpt-oss-120b)"]
    API --> Classifier["Deterministic Delay Classifier"]
    Classifier --> PG
    Classifier --> Redis
```

---

## 2. Module Layout

```text
app/
├── main.py                      # App factory, lifespan (DB migrate, Redis, DispatchWorker), middleware
├── config.py                    # Pydantic settings (normalizes postgres:// -> postgresql://)
├── db/
│   ├── schema.sql               # Idempotent DDL with partial unique indexes & CHECK constraints
│   ├── pool.py                  # asyncpg pool + pg_advisory_lock migration runner
│   └── redis_client.py          # redis.asyncio pool + canonical Redis key helpers
├── common/
│   ├── deps.py                  # Bearer + SSE query-token JWT auth & RBAC dependencies
│   ├── errors.py                # Uniform error JSON envelope & exception handlers
│   ├── geo.py                   # Haversine distance, ETA, 2-order batching detour, surge math
│   ├── rate_limit.py            # Atomic Redis Lua fixed-window rate limiter
│   └── security.py              # Argon2 password hashing, JWT encode/decode, HMAC-SHA256 verifier
└── modules/
    ├── auth/router.py           # /api/auth/* and env-gated POST /api/eval/actors
    ├── orders/                  # Idempotent creation, strict state machine, outbox writes
    ├── payments/router.py       # Raw-body HMAC verification, replay defense, webhook idempotency
    ├── riders/router.py         # Redis GEO ingestion, active offers, race-safe accept/reject
    ├── dispatch/worker.py       # Outbox relay, stream consumer, sweeper, batching, surge scoring
    ├── tracking/router.py       # Redis Pub/Sub -> SSE streaming gateway
    ├── support/                 # Groq tool-calling assistant + ops delay reason classifier
    └── ops/router.py            # Admin /api/ops/overview, /delays, /surge endpoints
```

---

## 3. Core Flows

### 3.1 Order Lifecycle & Transactional Outbox

`order.status` stays strictly within the legal state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus `CANCELLED` rules). Dispatch progress is tracked separately in `rider_id` and `dispatch_status` (`UNASSIGNED`, `OFFERING`, `ASSIGNED`, `RETRYING`, `FAILED`) so assignment never introduces illegal intermediate statuses.

```mermaid
stateDiagram-v2
    [*] --> PLACED
    PLACED --> ACCEPTED : payment.succeeded (or Restaurant after paid)
    ACCEPTED --> READY : Restaurant (writes outbox_events row)
    READY --> PICKED_UP : Assigned Rider
    PICKED_UP --> DELIVERED : Assigned Rider (releases capacity)
    PLACED --> CANCELLED : Customer / Restaurant / Admin
    ACCEPTED --> CANCELLED : Customer / Restaurant / Admin
    READY --> CANCELLED : Restaurant / Admin (expires offers, releases load)
    PICKED_UP --> CANCELLED : Admin (releases load)
    DELIVERED --> [*]
    CANCELLED --> [*]
```

- **Idempotent Creation (`POST /api/orders`):** Requires `Idempotency-Key`. A SHA-256 hash of the canonical request body is stored alongside `UNIQUE (customer_id, idempotency_key)`. Concurrent duplicate requests hit the DB constraint safely: matching payload returns the existing order (`200 OK`, `X-Idempotency-Replayed: true`); mismatched payload returns `409 Conflict`.
- **Reliable Async Dispatch:** Transitioning to `READY` commits `orders.status = 'READY'` and inserts an `outbox_events` row (`order.ready`) in **one PostgreSQL transaction**, then signals an in-process wake event. HTTP returns immediately without waiting for rider selection.

### 3.2 Payment Webhook Security (`POST /api/payments/webhook`)

1. Reads the exact **raw request body bytes** (never re-serialized JSON).
2. Parses `X-Signature: t=<unix_seconds>,v1=<hex>`.
3. Enforces a replay timestamp window (`|now - t| <= 300s`).
4. Computes `HMAC-SHA256(PAYMENT_WEBHOOK_SECRET, "<t>.<raw_body>")` and compares with `hmac.compare_digest` (constant-time).
5. Inserts provider `event_id` into `webhook_events` (PRIMARY KEY) inside the same DB transaction — duplicate replays return `200 OK` (`replayed: true`) with zero side effects.
6. Verifies `Decimal` amount converted to integer cents matches `orders.total_cents`.
7. Marks `payment_status = 'SUCCEEDED'` and auto-transitions `PLACED → ACCEPTED`. (`PLACED → ACCEPTED` via `/status` is rejected with `409 PAYMENT_REQUIRED` before payment succeeds.)

### 3.3 Async Dispatch, Timeout Cascade & Concurrency Guarantees

The background `DispatchWorker` runs three cooperative asyncio tasks:

1. **Outbox Relay (`250 ms` poll / instant event wake):** Reads `outbox_events WHERE published_at IS NULL` with `FOR UPDATE SKIP LOCKED`, publishes to Redis Stream `dispatch:stream` (`MAXLEN ~ 2000`), and marks `published_at = NOW()`.
2. **Stream Consumer (`XREADGROUP`):** Processes dispatch events with bounded concurrency (`DISPATCH_CONCURRENCY=16`):
   - Queries Redis `GEOSEARCH riders:geo` across expanding radii (`2 → 5 → 10 → 20 km`).
   - Pipelines `EXISTS rider:alive:<id>` to exclude riders silent >60s.
   - Excludes riders already offered this order in `order_offers`.
   - Filters PostgreSQL `riders` where `active_orders_count < capacity` and pending offers < `max_pending_offers_per_rider`.
   - Computes cell-level **surge multiplier** (`1.0x–2.0x`) from unassigned `READY` orders vs free online riders.
   - Supports **2-order route batching**: riders holding 1 active order (with `capacity >= 2`) remain eligible if the extra detour added to the first customer's leg stays ≤ `2.5 km`.
   - Inserts a `PENDING` offer with `expires_at = NOW() + 30 seconds` inside a locked order transaction.
3. **Sweeper (`1 s` interval):**
   - Expires `order_offers WHERE status = 'PENDING' AND expires_at <= NOW()` using `FOR UPDATE SKIP LOCKED`, resets `dispatch_status = 'UNASSIGNED'`, tags `delay_reason = 'OFFER_TIMEOUT_CASCADE'`, and enqueues the next nearest rider via `outbox_events`.
   - Recovers any `READY` order with no active offer (survives a full Redis restart/wipe).
   - Flushes buffered GPS snapshots from `rider:loc:flush` to PostgreSQL every 15s.
   - Prunes expired rider members from `riders:geo` every 30s.

#### Concurrency & Invariant Layers

| Invariant | Enforcement Mechanism |
| :--- | :--- |
| Max 1 active/accepted offer per order | Partial unique index `uniq_active_offer_per_order` on `order_offers(order_id) WHERE status IN ('PENDING', 'ACCEPTED')` |
| Deadlock-free offer acceptance | Global lock order: **`orders` (`FOR UPDATE`) → `riders`** inside one transaction |
| Zero double assignment | Conditional `UPDATE order_offers ... WHERE status = 'PENDING' AND expires_at > NOW()` + `order.rider_id IS NULL` |
| Late accept after 30s rejected | Database clock check (`expires_at > NOW()`) returns `410 OFFER_EXPIRED` even if the sweeper lags |
| Rider never exceeds capacity | Conditional `UPDATE riders SET active_orders_count = active_orders_count + 1 WHERE active_orders_count < capacity` + table `CHECK (active_orders_count <= capacity)` |
| Capacity always released | `GREATEST(active_orders_count - 1, 0)` runs in the same transaction as `DELIVERED` / `CANCELLED` |

### 3.4 Rider Location Ingestion & Realtime Tracking (`SSE`)

Every `POST /api/riders/:id/location` executes **one Redis pipeline** (`O(log N)`):

- `GEOADD riders:geo <lng> <lat> <rider_id>` (longitude first)
- `SET rider:alive:<rider_id> <ts_ms> EX 60` (automatic 60s offline detection)
- `HSET rider:meta:<rider_id>` + `EXPIRE 3600` (latest coords, speed, heading, timestamp)
- `XADD rider:loc:flush MAXLEN ~ 5000` (async batched persistence to `rider_location_history` and `riders.last_*`)

Idle riders trigger **zero synchronous PostgreSQL writes** per 5s ping. For riders carrying active orders (tracked in Redis set `rider:active_orders:<rider_id>` with cached route hash `order:route:<order_id>`), ETA is recalculated via road-adjusted Haversine (`distance × 1.3 / clamped_speed_kmh`) and published to Redis Pub/Sub `order:track:<order_id>`.

`GET /api/orders/:id/track` subscribes to `order:track:<order_id>` and streams:
- Immediate `snapshot` event on connect
- `order.status_changed`, `dispatch.offered`, `order.assigned`, `rider.location`
- `: ping` keep-alive comments every 15s (headers include `X-Accel-Buffering: no`)
- Clean termination after `DELIVERED` or `CANCELLED`

### 3.5 Grounded AI Support (`POST /api/support/ask`)

- Verifies caller ownership (customers can only query their own orders; admins can query any order) before calling Groq.
- Executes an `AsyncGroq` tool-calling loop (`openai/gpt-oss-120b`, `temperature=0.0`, up to 4 turns) with 5 read-only tools:
  - `get_order_status`
  - `get_order_timeline`
  - `get_dispatch_details`
  - `get_rider_tracking`
  - `classify_delay_reason`
- If the model attempts to answer without tool calls, the handler fetches authoritative status and delay telemetry before generating the response. If `GROQ_API_KEY` is missing or Groq fails transiently, a deterministic tool-only fallback answers strictly from real DB/Redis data (`mode: "tool_fallback_*"`) rather than failing or hallucinating.
- `GET /api/ops/delays` aggregates the same deterministic delay classifier (`ON_TIME`, `AWAITING_PAYMENT`, `PAYMENT_FAILED`, `RESTAURANT_PREP_DELAY`, `OFFER_TIMEOUT_CASCADE`, `NO_RIDER_AVAILABLE`, `DISPATCH_ASSIGNMENT_DELAY`, `RIDER_OFFLINE`, `RIDER_PICKUP_DELAY`, `TRANSIT_DELAY`, `COMPLETED`, `CANCELLED`).

---

## 4. Data Model Summary

| Table | Purpose & Key Constraints |
| :--- | :--- |
| `users` | Accounts for `customer`, `restaurant`, `rider`, `admin` (unique email, Argon2 hash) |
| `restaurants` | Coordinates (`lat`, `lng`), owner FK, `avg_prep_seconds` |
| `riders` | `capacity`, `active_orders_count` (`0 <= count <= capacity`), batched `last_*` coords |
| `orders` | State machine `CHECK`, `UNIQUE (customer_id, idempotency_key)`, `payment_status`, `dispatch_status`, `total_cents`, `batch_id`, `surge_multiplier`, `eta_seconds`, timestamps |
| `order_status_history` | Append-only audit log of every transition |
| `order_offers` | Offer lifecycle, `uniq_active_offer_per_order` partial unique index, expiry index |
| `outbox_events` | Durable async dispatch queue (`published_at IS NULL` partial index) |
| `webhook_events` | PK on provider `event_id` for replay/idempotency protection |
| `rider_location_history` | Batched trail snapshots flushed every 15s |

### Redis Key Layout

| Key Pattern | Type | TTL / Bound | Purpose |
| :--- | :--- | :--- | :--- |
| `riders:geo` | Geo / Sorted Set | Pruned every 30s | Active rider coordinates for `GEOSEARCH` |
| `rider:alive:<id>` | String | `EX 60` | Heartbeat for 60s offline detection |
| `rider:meta:<id>` | Hash | `EX 3600` | Latest lat, lng, speed, heading, timestamp |
| `rider:active_orders:<id>` | Set | `EX 3600` | Orders currently assigned to rider |
| `order:route:<id>` | Hash | `EX 7200` | Cached status + restaurant/delivery coords for ETA |
| `order:track:<id>` | Pub/Sub Channel | Ephemeral | Real-time SSE fan-out |
| `dispatch:stream` | Stream | `MAXLEN ~ 2000` | Async dispatch jobs |
| `rider:loc:flush` | Stream | `MAXLEN ~ 5000` | Buffered GPS pings for batched Postgres flush |
| `rl:<bucket>:<id>:<slot>` | String | `EX <window>` | Atomic Lua rate-limiting counters |

---

## 5. Free-Tier Resilience & Horizontal Scaling Path

- **Fits Render Free Key Value (25 MB RAM, 50 connections):** Streams are capped (`MAXLEN ~ 2000` / `5000`), Redis pool caps at `max_connections=20`, and heartbeats auto-expire. If free Key Value restarts and drops RAM, PostgreSQL `outbox_events` and the 1s sweeper automatically reconstruct dispatch and expiry state with zero lost orders.
- **Scaling to 10×–100× load:**
  1. Run stateless API replicas with `ENABLE_WORKER=false` behind a load balancer; SSE works unchanged via Redis Pub/Sub.
  2. Scale `DispatchWorker` replicas independently; `XREADGROUP`, `SKIP LOCKED`, and DB row locks already coordinate safely across multiple workers.
  3. Shard `riders:geo` by city or coarse geohash prefix (`riders:geo:<cell>`) and move `rider_location_history` to TimescaleDB / partitioned tables with retention policies.
  4. Throttle SSE location pushes per order (e.g., max 1 update every 2–5s) when fan-out grows.
