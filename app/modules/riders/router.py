import json
import logging
import time
from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, ConfigDict, Field

from app.common.deps import require_roles
from app.common.errors import AppError
from app.common.geo import compute_eta_seconds
from app.common.rate_limit import enforce_rate_limit
from app.common.security import AuthActor
from app.db.redis_client import (
    LOCATION_FLUSH_STREAM,
    RIDERS_GEO_KEY,
    rider_active_orders_key,
    rider_alive_key,
    rider_meta_key,
)
from app.modules.orders.service import publish_tracking_event

logger = logging.getLogger("tomato.riders")

router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationPingRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    heading: float | None = Field(default=None, ge=0, le=360)
    speed_kmh: float | None = Field(default=None, ge=0, le=200)
    accuracy_m: float | None = Field(default=None, ge=0, le=5000)


class OfferItem(BaseModel):
    offer_id: str
    order_id: str
    expires_at: str
    distance_km: float | None = None
    surge_multiplier: float = 1.0
    is_batched: bool = False


class RiderOffersResponse(BaseModel):
    offers: list[OfferItem]


class AcceptOfferResponse(BaseModel):
    accepted: bool
    offer_id: str
    order_id: str
    rider_id: str
    order_status: str
    dispatch_status: str
    batch_id: str | None = None
    eta_seconds: int | None = None
    distance_km: float | None = None


def _ensure_rider_access(rider_id: UUID, actor: AuthActor) -> None:
    if actor.role == "admin":
        return
    if actor.role == "rider" and actor.actor_id == str(rider_id):
        return
    raise AppError(403, "FORBIDDEN", "You can only access your own rider resource")


@router.get("/{rider_id}")
async def get_rider_status(
    request: Request,
    rider_id: UUID,
    actor: AuthActor = Depends(require_roles("rider", "admin")),
) -> dict[str, object]:
    _ensure_rider_access(rider_id, actor)
    db = request.app.state.db
    redis_client = request.app.state.redis.client

    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT id, name, capacity, active_orders_count, last_lat, last_lng,
                   last_speed_kmh, last_seen_at
            FROM riders WHERE id = $1
            """,
            rider_id,
        )
    if row is None:
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")

    alive = bool(await redis_client.exists(rider_alive_key(str(rider_id))))
    meta = await redis_client.hgetall(rider_meta_key(str(rider_id)))

    return {
        "id": str(row["id"]),
        "name": row["name"],
        "capacity": int(row["capacity"]),
        "active_orders_count": int(row["active_orders_count"]),
        "is_online": alive,
        "location": (
            {"lat": float(meta["lat"]), "lng": float(meta["lng"])}
            if meta.get("lat") and meta.get("lng")
            else (
                {"lat": float(row["last_lat"]), "lng": float(row["last_lng"])}
                if row["last_lat"] is not None and row["last_lng"] is not None
                else None
            )
        ),
        "updated_at": meta.get("updated_at")
        or (row["last_seen_at"].isoformat() if row["last_seen_at"] else None),
    }


@router.post("/{rider_id}/location")
async def update_rider_location(
    request: Request,
    rider_id: UUID,
    body: LocationPingRequest,
    actor: AuthActor = Depends(require_roles("rider", "admin")),
) -> dict[str, object]:
    """High-frequency GPS ingestion: writes to Redis GEO + 60s alive TTL + flush stream."""
    _ensure_rider_access(rider_id, actor)
    await enforce_rate_limit(
        request, bucket="rider_location", limit=600, window_seconds=60, identifier=str(rider_id)
    )
    settings = request.app.state.settings
    redis_client = request.app.state.redis.client
    db = request.app.state.db

    rider_id_str = str(rider_id)
    now_iso = datetime.now(UTC).isoformat()
    now_ms = int(time.time() * 1000)
    speed_val = body.speed_kmh if body.speed_kmh is not None else ""

    # Single Redis pipeline: O(log N) GEO write, 60s offline detection TTL, metadata hash,
    # and compact capped stream entry for asynchronous batched Postgres persistence.
    pipe = redis_client.pipeline(transaction=False)
    pipe.geoadd(RIDERS_GEO_KEY, (body.lng, body.lat, rider_id_str))
    pipe.set(rider_alive_key(rider_id_str), str(now_ms), ex=settings.rider_offline_seconds)
    pipe.hset(
        rider_meta_key(rider_id_str),
        mapping={
            "lat": str(body.lat),
            "lng": str(body.lng),
            "speed_kmh": str(speed_val),
            "heading": str(body.heading if body.heading is not None else ""),
            "updated_at": now_iso,
            "updated_ms": str(now_ms),
        },
    )
    pipe.expire(rider_meta_key(rider_id_str), 3600)
    pipe.xadd(
        LOCATION_FLUSH_STREAM,
        {
            "rider_id": rider_id_str,
            "lat": str(body.lat),
            "lng": str(body.lng),
            "speed_kmh": str(speed_val),
            "recorded_at": now_iso,
        },
        maxlen=5000,
        approximate=True,
    )
    await pipe.execute()

    # Broadcast live location + recalculated ETA for every active order carried by this rider.
    active_order_ids = await redis_client.smembers(rider_active_orders_key(rider_id_str))
    if not active_order_ids:
        # Handle cold cache after Redis restart without hitting Postgres on idle riders every ping:
        # check a short-lived negative cache flag first.
        checked_key = f"rider:ao_checked:{rider_id_str}"
        if not await redis_client.exists(checked_key):
            async with db.pool.acquire() as conn:
                rows = await conn.fetch(
                    """
                    SELECT id FROM orders
                    WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')
                    """,
                    rider_id,
                )
            active_order_ids = {str(r["id"]) for r in rows}
            if active_order_ids:
                await redis_client.sadd(rider_active_orders_key(rider_id_str), *active_order_ids)
                await redis_client.expire(rider_active_orders_key(rider_id_str), 3600)
            else:
                await redis_client.set(checked_key, "1", ex=15)

    broadcast_count = 0
    for oid in active_order_ids:
        route_key = f"order:route:{oid}"
        route = await redis_client.hgetall(route_key)
        if not route:
            async with db.pool.acquire() as conn:
                order_row = await conn.fetchrow(
                    """
                    SELECT o.status, o.delivery_lat, o.delivery_lng,
                           r.lat AS rest_lat, r.lng AS rest_lng
                    FROM orders o
                    JOIN restaurants r ON r.id = o.restaurant_id
                    WHERE o.id = $1
                    """,
                    UUID(oid),
                )
            if order_row is None or order_row["status"] in ("DELIVERED", "CANCELLED"):
                await redis_client.srem(rider_active_orders_key(rider_id_str), oid)
                continue
            route = {
                "status": str(order_row["status"]),
                "delivery_lat": str(order_row["delivery_lat"]),
                "delivery_lng": str(order_row["delivery_lng"]),
                "rest_lat": str(order_row["rest_lat"]),
                "rest_lng": str(order_row["rest_lng"]),
            }
            await redis_client.hset(route_key, mapping=route)
            await redis_client.expire(route_key, 7200)

        eta_sec, dist_km = compute_eta_seconds(
            order_status=route["status"],
            rider_lat=body.lat,
            rider_lng=body.lng,
            restaurant_lat=float(route["rest_lat"]),
            restaurant_lng=float(route["rest_lng"]),
            delivery_lat=float(route["delivery_lat"]),
            delivery_lng=float(route["delivery_lng"]),
            speed_kmh=body.speed_kmh,
            default_speed_kmh=settings.default_rider_speed_kmh,
            road_factor=settings.city_road_factor,
        )
        await publish_tracking_event(
            redis_client,
            oid,
            "rider.location",
            {
                "rider_id": rider_id_str,
                "lat": body.lat,
                "lng": body.lng,
                "heading": body.heading,
                "speed_kmh": body.speed_kmh,
                "eta_seconds": eta_sec,
                "distance_km": dist_km,
            },
        )
        broadcast_count += 1

    return {
        "ok": True,
        "rider_id": rider_id_str,
        "lat": body.lat,
        "lng": body.lng,
        "offline_after_seconds": settings.rider_offline_seconds,
        "orders_notified": broadcast_count,
        "updated_at": now_iso,
    }


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    request: Request,
    rider_id: UUID,
    actor: AuthActor = Depends(require_roles("rider", "admin")),
) -> RiderOffersResponse:
    """Exact contract: returns {"offers": [{"offer_id", "order_id", ...}]} for active pending offers."""
    _ensure_rider_access(rider_id, actor)
    db = request.app.state.db

    async with db.pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, order_id, expires_at, distance_km, surge_multiplier, is_batched
            FROM order_offers
            WHERE rider_id = $1
              AND status = 'PENDING'
              AND expires_at > NOW()
            ORDER BY expires_at ASC
            """,
            rider_id,
        )

    return RiderOffersResponse(
        offers=[
            OfferItem(
                offer_id=str(r["id"]),
                order_id=str(r["order_id"]),
                expires_at=r["expires_at"].astimezone(UTC).isoformat(),
                distance_km=float(r["distance_km"]) if r["distance_km"] is not None else None,
                surge_multiplier=float(r["surge_multiplier"]),
                is_batched=bool(r["is_batched"]),
            )
            for r in rows
        ]
    )


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_offer(
    request: Request,
    rider_id: UUID,
    offer_id: UUID,
    actor: AuthActor = Depends(require_roles("rider", "admin")),
) -> AcceptOfferResponse:
    """Race-safe atomic offer acceptance.

    Global lock order: orders -> riders (prevents deadlocks).
    Guarantees: zero double assignment & never exceeds rider capacity.
    Uses PostgreSQL NOW() so late accepts after 30s always fail even under queue lag.
    """
    _ensure_rider_access(rider_id, actor)
    db = request.app.state.db
    redis_client = request.app.state.redis.client
    settings = request.app.state.settings

    async with db.pool.acquire() as conn:
        # Look up the order_id for this offer first so we can acquire locks in strict order.
        offer_meta = await conn.fetchrow(
            "SELECT id, order_id, rider_id, status, expires_at, is_batched FROM order_offers WHERE id = $1",
            offer_id,
        )
        if offer_meta is None:
            raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
        if offer_meta["rider_id"] != rider_id:
            raise AppError(403, "FORBIDDEN", "Offer belongs to a different rider")

        order_id: UUID = offer_meta["order_id"]

        async with conn.transaction():
            # 1. Lock order row FIRST.
            order_row = await conn.fetchrow(
                "SELECT * FROM orders WHERE id = $1 FOR UPDATE",
                order_id,
            )
            if order_row is None:
                raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

            # 2. Claim offer atomically using DB server clock.
            claimed = await conn.fetchrow(
                """
                UPDATE order_offers
                SET status = 'ACCEPTED', responded_at = NOW()
                WHERE id = $1
                  AND order_id = $2
                  AND rider_id = $3
                  AND status = 'PENDING'
                  AND expires_at > NOW()
                RETURNING *
                """,
                offer_id,
                order_id,
                rider_id,
            )
            if claimed is None:
                # Re-read inside tx to emit a precise domain error code.
                cur_offer = await conn.fetchrow(
                    "SELECT status, expires_at <= NOW() AS is_expired FROM order_offers WHERE id = $1",
                    offer_id,
                )
                if cur_offer is None:
                    raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
                if cur_offer["status"] == "EXPIRED" or cur_offer["is_expired"]:
                    raise AppError(410, "OFFER_EXPIRED", "Offer expired after 30-second window")
                raise AppError(
                    409,
                    "OFFER_UNAVAILABLE",
                    f"Offer is no longer pending (status={cur_offer['status']})",
                )

            # Double-check order invariants inside lock.
            if order_row["rider_id"] is not None or str(order_row["status"]) != "READY":
                raise AppError(
                    409,
                    "ORDER_ALREADY_ASSIGNED",
                    "Order is already assigned or no longer in READY state",
                )

            # 3. Lock & atomically increment rider capacity counter.
            rider_row = await conn.fetchrow(
                """
                UPDATE riders
                SET active_orders_count = active_orders_count + 1
                WHERE id = $1 AND active_orders_count < capacity
                RETURNING id, capacity, active_orders_count, last_lat, last_lng, last_speed_kmh
                """,
                rider_id,
            )
            if rider_row is None:
                raise AppError(
                    409,
                    "RIDER_AT_CAPACITY",
                    "Rider has reached maximum concurrent order capacity",
                )

            # Check if this order is batched with an existing active order of the same rider.
            batch_id = None
            if int(rider_row["active_orders_count"]) > 1:
                existing_batch = await conn.fetchval(
                    """
                    SELECT batch_id FROM orders
                    WHERE rider_id = $1 AND id <> $2 AND status IN ('READY', 'PICKED_UP')
                    LIMIT 1
                    """,
                    rider_id,
                    order_id,
                )
                if existing_batch is not None:
                    batch_id = existing_batch
                else:
                    import uuid as _uuid

                    batch_id = _uuid.uuid4()
                    await conn.execute(
                        """
                        UPDATE orders
                        SET batch_id = $2
                        WHERE rider_id = $1 AND id <> $3 AND status IN ('READY', 'PICKED_UP')
                        """,
                        rider_id,
                        batch_id,
                        order_id,
                    )

            rest_row = await conn.fetchrow(
                "SELECT lat, lng FROM restaurants WHERE id = $1",
                order_row["restaurant_id"],
            )

            # Pull freshest coordinates from Redis meta if available.
            meta = await redis_client.hgetall(rider_meta_key(str(rider_id)))
            r_lat = (
                float(meta["lat"])
                if meta.get("lat")
                else (float(rider_row["last_lat"]) if rider_row["last_lat"] is not None else None)
            )
            r_lng = (
                float(meta["lng"])
                if meta.get("lng")
                else (float(rider_row["last_lng"]) if rider_row["last_lng"] is not None else None)
            )
            speed = float(meta["speed_kmh"]) if meta.get("speed_kmh") else rider_row["last_speed_kmh"]

            eta_sec, dist_km = compute_eta_seconds(
                order_status="READY",
                rider_lat=r_lat,
                rider_lng=r_lng,
                restaurant_lat=float(rest_row["lat"]),
                restaurant_lng=float(rest_row["lng"]),
                delivery_lat=float(order_row["delivery_lat"]),
                delivery_lng=float(order_row["delivery_lng"]),
                speed_kmh=float(speed) if speed is not None else None,
                default_speed_kmh=settings.default_rider_speed_kmh,
                road_factor=settings.city_road_factor,
            )

            # 4. Assign order (status remains READY until rider marks PICKED_UP).
            await conn.execute(
                """
                UPDATE orders
                SET rider_id = $2,
                    dispatch_status = 'ASSIGNED',
                    assigned_at = NOW(),
                    surge_multiplier = $3,
                    batch_id = $4,
                    eta_seconds = $5,
                    distance_km = $6,
                    delay_reason = NULL,
                    updated_at = NOW()
                WHERE id = $1
                """,
                order_id,
                rider_id,
                float(claimed["surge_multiplier"]),
                batch_id,
                eta_sec,
                dist_km,
            )

            # Reject any stray pending offers defensively (DB index already blocks duplicates).
            await conn.execute(
                """
                UPDATE order_offers
                SET status = 'EXPIRED', responded_at = NOW()
                WHERE order_id = $1 AND id <> $2 AND status = 'PENDING'
                """,
                order_id,
                offer_id,
            )

    # Update Redis live tracking caches and emit SSE event after commit.
    pipe = redis_client.pipeline(transaction=False)
    pipe.sadd(rider_active_orders_key(str(rider_id)), str(order_id))
    pipe.expire(rider_active_orders_key(str(rider_id)), 3600)
    pipe.delete(f"rider:ao_checked:{rider_id}")
    pipe.hset(
        f"order:route:{order_id}",
        mapping={
            "status": "READY",
            "delivery_lat": str(order_row["delivery_lat"]),
            "delivery_lng": str(order_row["delivery_lng"]),
            "rest_lat": str(rest_row["lat"]),
            "rest_lng": str(rest_row["lng"]),
        },
    )
    pipe.expire(f"order:route:{order_id}", 7200)
    await pipe.execute()

    await publish_tracking_event(
        redis_client,
        str(order_id),
        "order.assigned",
        {
            "rider_id": str(rider_id),
            "offer_id": str(offer_id),
            "status": "READY",
            "dispatch_status": "ASSIGNED",
            "batch_id": str(batch_id) if batch_id else None,
            "eta_seconds": eta_sec,
            "distance_km": dist_km,
        },
    )

    return AcceptOfferResponse(
        accepted=True,
        offer_id=str(offer_id),
        order_id=str(order_id),
        rider_id=str(rider_id),
        order_status="READY",
        dispatch_status="ASSIGNED",
        batch_id=str(batch_id) if batch_id else None,
        eta_seconds=eta_sec,
        distance_km=dist_km,
    )


@router.post("/{rider_id}/offers/{offer_id}/reject")
async def reject_offer(
    request: Request,
    rider_id: UUID,
    offer_id: UUID,
    actor: AuthActor = Depends(require_roles("rider", "admin")),
) -> dict[str, object]:
    """Allow a rider to decline an offer so dispatch immediately tries the next nearest rider."""
    _ensure_rider_access(rider_id, actor)
    db = request.app.state.db

    async with db.pool.acquire() as conn:
        async with conn.transaction():
            offer = await conn.fetchrow(
                "SELECT id, order_id, rider_id, status FROM order_offers WHERE id = $1 FOR UPDATE",
                offer_id,
            )
            if offer is None:
                raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
            if offer["rider_id"] != rider_id:
                raise AppError(403, "FORBIDDEN", "Offer belongs to a different rider")
            if offer["status"] != "PENDING":
                raise AppError(409, "OFFER_UNAVAILABLE", f"Offer already {offer['status']}")

            await conn.execute(
                "UPDATE order_offers SET status = 'REJECTED', responded_at = NOW() WHERE id = $1",
                offer_id,
            )
            await conn.execute(
                """
                UPDATE orders
                SET dispatch_status = 'UNASSIGNED',
                    next_dispatch_at = NOW(),
                    updated_at = NOW()
                WHERE id = $1 AND rider_id IS NULL AND status = 'READY'
                """,
                offer["order_id"],
            )
            await conn.execute(
                """
                INSERT INTO outbox_events (event_type, aggregate_id, payload_json)
                VALUES ('offer.retry', $1, $2::jsonb)
                """,
                offer["order_id"],
                json.dumps({"order_id": str(offer["order_id"])}),
            )

    wake_event = getattr(request.app.state, "outbox_wake_event", None)
    if wake_event is not None:
        wake_event.set()

    return {
        "rejected": True,
        "offer_id": str(offer_id),
        "order_id": str(offer["order_id"]),
    }
