# Tomato Live — Order Dispatch & Live Tracking Backend

Backend system for single-city food delivery handling 50,000+ orders/day: idempotent order creation, strict state machine, HMAC-signed payment webhooks, Redis GEO high-frequency rider tracking (60s offline detection), async transactional-outbox + Redis Streams dispatch worker (zero double assignment, capacity enforcement, 30s offer timeout cascade, surge-aware scoring, 2-order route batching), SSE live tracking with ETA, and Groq tool-calling AI support.

## Architecture

```text
Client / Restaurant / Rider / Payment Provider
                  │
                  ▼
      FastAPI HTTP API + /docs
     ┌────────────┼────────────┐
     ▼            ▼            ▼
PostgreSQL      Redis       Groq API
(source of     (GEO, 60s    (tool-calling
 truth,        alive TTL,   AI support,
 outbox,       Streams,     delay reasons)
 constraints)  Pub/Sub)
     │            ▲
     └─► Outbox ──┘
          Relay ──► Async Dispatch Worker (never in HTTP request)
                        └─► 1s Expiry & Recovery Sweeper
```

- **Single deployable (`uvicorn app.main:app`)**: HTTP API and async background worker run cleanly separated via PostgreSQL Transactional Outbox + Redis Streams (`ENABLE_WORKER=true`, toggleable on extra API replicas).
- **Render Free-tier resilient**: Uses capped Redis Streams (`MAXLEN ~ 2000`) to fit inside Render's free 25 MB Key Value (Valkey) tier. Because Postgres is the durable source of truth, the recovery sweeper rebuilds every pending dispatch and expires timed-out offers even if Redis restarts.

## Required Contract & Test Hooks

| Endpoint | Auth | Notes |
| --- | --- | --- |
| `POST /api/eval/actors` | `ENABLE_EVAL_HOOKS=true` | Exact contract returning `{"riders": [{"id","token","capacity"}], "restaurants": [{"id","token"}], "customers": [{"id","token"}]}` |
| `POST /api/orders` | Customer (`Idempotency-Key` header) | Atomic uniqueness on `(customer_id, idempotency_key)`; returns `id`, `status`, `total` |
| `GET /api/orders/:id` | Owner / Assigned Rider / Admin | Returns `id`, `status`, `total`, `payment_status`, `dispatch_status`, `eta_seconds`, etc. |
| `POST /api/orders/:id/status` | Role-checked | Strict `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` (+ cancellation rules); rejects `ACCEPTED` before payment |
| `POST /api/riders/:id/location` | Matching Rider / Admin | Redis `GEOADD` + `EX 60` heartbeat + flush stream + live SSE ETA broadcast |
| `GET /api/riders/:id/offers` | Matching Rider / Admin | Returns `{"offers": [{"offer_id", "order_id", ...}]}` for active non-expired offers |
| `POST /api/riders/:id/offers/:offerId/accept` | Matching Rider / Admin | Atomic `orders → riders` lock, DB `NOW()` expiry check, capacity check |
| `POST /api/riders/:id/offers/:offerId/reject` | Matching Rider / Admin | Declines offer and immediately triggers next nearest rider |
| `GET /api/orders/:id/track` | Owner / Rider / Admin (Bearer or `?token=`) | **SSE** stream emitting `snapshot`, `order.status_changed`, `dispatch.offered`, `order.assigned`, `rider.location`, and `: ping` heartbeats |
| `POST /api/payments/webhook` | `X-Signature: t=<unix>,v1=<hex>` | Raw-body HMAC-SHA256 (`whsec_aiopen_r2_test`), ±300s replay window, idempotent `webhook_events` PK, exact amount check |
| `POST /api/support/ask` | Customer / Admin | Groq tool-calling (`llama-3.3-70b-versatile`) grounded strictly in DB/Redis tools + ops delay classification |
| `GET /docs` | Public | Interactive OpenAPI 3.1 Swagger UI |

Additional endpoints: `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, `GET /api/orders/:id/history`, `GET /api/riders/:id`, `GET /api/ops/overview`, `GET /api/ops/delays`, `GET /api/ops/surge`, `GET /health`, `GET /ready`.

## Bonus Features Implemented

1. **2-order route batching**: When a rider with `capacity >= 2` already holds 1 active order, dispatch scores adding a nearby `READY` order and only batches if the extra detour added to the first customer's leg stays ≤ `2.5 km`.
2. **Surge-aware assignment**: Computes per-cell demand/supply surge multiplier (`1.0x–2.0x`) from unassigned `READY` orders vs alive free riders in coarse ~1.1 km grid cells (`GET /api/ops/surge`).
3. **Redis rate limiting**: Atomic Lua fixed-window limiter with `X-RateLimit-*` headers and `429 Retry-After` (strict on `/api/support/ask` and `/api/auth/*`; bypassed on `/api/eval/*` and generous on location pings).

## Local Setup (Docker Compose)

```bash
cp .env.example .env
# Add your GROQ_API_KEY in .env
docker compose up --build
```

API docs: `http://localhost:8000/docs`

### Running Tests & Simulator

```bash
# Unit tests (no external DB/Redis needed)
pytest tests/test_unit.py -v

# Integration tests (requires Postgres + Redis running)
RUN_INTEGRATION_TESTS=1 pytest tests/test_integration.py -v

# Load simulator (100 moving riders + 200 orders)
python scripts/simulate.py --base-url http://localhost:8000 --riders 100 --orders 200
```

## Free Deployment on Render (`render.yaml`)

1. Push this repo as a **public GitHub repository**.
2. In Render Dashboard → **New +** → **Blueprint**, select your GitHub repo.
3. Render reads `render.yaml` and creates:
   - `tomato-live-api` (Free Web Service, Python 3.12)
   - `tomato-live-db` (Free PostgreSQL, 1 GB)
   - `tomato-live-redis` (Free Key Value / Valkey, 25 MB, private network)
4. Set `GROQ_API_KEY` when prompted (other env vars including `ENABLE_EVAL_HOOKS=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` are pre-set!).
5. Migrations run automatically on startup under a PostgreSQL advisory lock.

> **Free-tier caveat:** Render's free web service spins down after 15 minutes of inactivity (first request wakes it in ~30–60s), and free Postgres expires after 30 days. Hit `/health` to warm it before running automated checks or live demos.

## Walkthrough Q&A

1. **How do you prevent double assignment (and over-capacity)?**
   Three layers: (a) Partial unique index `uniq_active_offer_per_order` allows at most one `PENDING` or `ACCEPTED` offer per order. (b) Offer acceptance runs inside one PostgreSQL transaction locking `orders` → `riders` (consistent global order prevents deadlocks), checking `rider_id IS NULL AND status = 'READY'`, `status = 'PENDING' AND expires_at > NOW()`, and atomically incrementing `active_orders_count WHERE active_orders_count < capacity`. (c) Table constraint `CHECK (active_orders_count <= capacity)` guarantees invariants even under bugs.
2. **What happens when a rider accepts after the 30-second timeout?**
   Two independent guards: the 1s sweeper marks expired offers `EXPIRED` and re-enqueues the next nearest rider; **and** even if the sweeper lags, the accept `UPDATE` enforces `expires_at > NOW()` using the PostgreSQL server clock, returning `410 Gone` (`OFFER_EXPIRED`) so a late accept never steals the order.
3. **How do location writes scale?**
   `POST /api/riders/:id/location` hits only Redis in a single pipeline (`GEOADD` + `SET EX 60` + `HSET` + capped `XADD` flush stream) — idle riders execute **zero** synchronous PostgreSQL writes per 5s ping. History is batch-flushed every 15s, active order routes are cached in Redis hashes, and SSE updates fan out via Redis Pub/Sub across stateless API nodes.
