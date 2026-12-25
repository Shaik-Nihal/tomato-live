-- Tomato Live schema (idempotent; applied automatically on startup under advisory lock)
-- Uses built-in gen_random_uuid() (PostgreSQL 13+) so no elevated extension privileges are needed.

-- 1. Users (customers, restaurants, riders, admins)
CREATE TABLE IF NOT EXISTS users (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email           TEXT NOT NULL UNIQUE,
    name            TEXT NOT NULL,
    password_hash   TEXT NOT NULL,
    role            TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Restaurants
CREATE TABLE IF NOT EXISTS restaurants (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_user_id       UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    lat                 DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng                 DOUBLE PRECISION NOT NULL CHECK (lng BETWEEN -180 AND 180),
    avg_prep_seconds    INTEGER NOT NULL DEFAULT 420 CHECK (avg_prep_seconds >= 0),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_restaurants_owner ON restaurants(owner_user_id);

-- 3. Riders (source of truth for capacity & active load)
CREATE TABLE IF NOT EXISTS riders (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id             UUID NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    capacity            INTEGER NOT NULL DEFAULT 2 CHECK (capacity >= 1 AND capacity <= 20),
    active_orders_count INTEGER NOT NULL DEFAULT 0 CHECK (active_orders_count >= 0),
    last_lat            DOUBLE PRECISION CHECK (last_lat IS NULL OR last_lat BETWEEN -90 AND 90),
    last_lng            DOUBLE PRECISION CHECK (last_lng IS NULL OR last_lng BETWEEN -180 AND 180),
    last_speed_kmh      DOUBLE PRECISION,
    last_seen_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_rider_load_within_capacity CHECK (active_orders_count <= capacity)
);

-- 4. Orders (strict state machine + idempotency + dispatch tracking)
CREATE TABLE IF NOT EXISTS orders (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id             UUID NOT NULL REFERENCES users(id),
    restaurant_id           UUID NOT NULL REFERENCES restaurants(id),
    rider_id                UUID REFERENCES riders(id),
    status                  TEXT NOT NULL CHECK (
                                status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')
                            ),
    payment_status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (
                                payment_status IN ('PENDING', 'SUCCEEDED', 'FAILED')
                            ),
    dispatch_status         TEXT NOT NULL DEFAULT 'UNASSIGNED' CHECK (
                                dispatch_status IN ('UNASSIGNED', 'OFFERING', 'ASSIGNED', 'RETRYING', 'FAILED')
                            ),
    items_json              JSONB NOT NULL DEFAULT '[]'::jsonb,
    total_cents             BIGINT NOT NULL CHECK (total_cents > 0),
    currency                TEXT NOT NULL DEFAULT 'INR',
    delivery_lat            DOUBLE PRECISION NOT NULL CHECK (delivery_lat BETWEEN -90 AND 90),
    delivery_lng            DOUBLE PRECISION NOT NULL CHECK (delivery_lng BETWEEN -180 AND 180),
    idempotency_key         TEXT NOT NULL,
    request_hash            TEXT NOT NULL,
    surge_multiplier        DOUBLE PRECISION NOT NULL DEFAULT 1.0 CHECK (surge_multiplier >= 1.0),
    batch_id                UUID,
    dispatch_attempts       INTEGER NOT NULL DEFAULT 0,
    next_dispatch_at        TIMESTAMPTZ,
    last_dispatch_error     TEXT,
    delay_reason            TEXT,
    eta_seconds             INTEGER,
    distance_km             DOUBLE PRECISION,
    notes                   TEXT,
    placed_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    paid_at                 TIMESTAMPTZ,
    accepted_at             TIMESTAMPTZ,
    ready_at                TIMESTAMPTZ,
    assigned_at             TIMESTAMPTZ,
    picked_up_at            TIMESTAMPTZ,
    delivered_at            TIMESTAMPTZ,
    cancelled_at            TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uniq_customer_idempotency_key UNIQUE (customer_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id, placed_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders(restaurant_id, placed_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_rider_active ON orders(rider_id)
    WHERE status IN ('READY', 'PICKED_UP') AND rider_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_orders_dispatch_pending ON orders(next_dispatch_at)
    WHERE status = 'READY' AND rider_id IS NULL AND dispatch_status IN ('UNASSIGNED', 'RETRYING');

-- 5. Order status audit history
CREATE TABLE IF NOT EXISTS order_status_history (
    id              BIGSERIAL PRIMARY KEY,
    order_id        UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    from_status     TEXT,
    to_status       TEXT NOT NULL,
    actor_id        UUID,
    actor_role      TEXT NOT NULL,
    reason          TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_order_history_order ON order_status_history(order_id, created_at ASC);

-- 6. Dispatch offers (prevents simultaneous pending offers AND double acceptance at DB level)
CREATE TABLE IF NOT EXISTS order_offers (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id            UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status              TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED')),
    attempt_no          INTEGER NOT NULL DEFAULT 1,
    distance_km         DOUBLE PRECISION,
    surge_multiplier    DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    is_batched          BOOLEAN NOT NULL DEFAULT FALSE,
    expires_at          TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    responded_at        TIMESTAMPTZ
);

-- At most ONE active (PENDING or ACCEPTED) offer per order at any instant.
CREATE UNIQUE INDEX IF NOT EXISTS uniq_active_offer_per_order
    ON order_offers(order_id)
    WHERE status IN ('PENDING', 'ACCEPTED');

-- Fast lookup for GET /api/riders/:id/offers
CREATE INDEX IF NOT EXISTS idx_offers_rider_pending
    ON order_offers(rider_id, expires_at)
    WHERE status = 'PENDING';

-- Fast lookup for expiry sweeper
CREATE INDEX IF NOT EXISTS idx_offers_pending_expiry
    ON order_offers(expires_at)
    WHERE status = 'PENDING';

-- Fast exclusion check for already-offered riders per order
CREATE INDEX IF NOT EXISTS idx_offers_order_rider
    ON order_offers(order_id, rider_id);

-- 7. Transactional outbox for reliable async dispatch (survives Redis restarts)
CREATE TABLE IF NOT EXISTS outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    event_type      TEXT NOT NULL,
    aggregate_id    UUID NOT NULL,
    payload_json    JSONB NOT NULL,
    published_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events(id ASC)
    WHERE published_at IS NULL;

-- 8. Payment webhook events (strict replay/idempotency log)
CREATE TABLE IF NOT EXISTS webhook_events (
    event_id        TEXT PRIMARY KEY,
    event_type      TEXT NOT NULL,
    order_id        UUID REFERENCES orders(id),
    amount_cents    BIGINT,
    payload_hash    TEXT NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 9. Batched rider location history snapshots (flushed asynchronously, never per-ping sync)
CREATE TABLE IF NOT EXISTS rider_location_history (
    id              BIGSERIAL PRIMARY KEY,
    rider_id        UUID NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    lat             DOUBLE PRECISION NOT NULL,
    lng             DOUBLE PRECISION NOT NULL,
    speed_kmh       DOUBLE PRECISION,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_rider_loc_hist_rider_time
    ON rider_location_history(rider_id, recorded_at DESC);
