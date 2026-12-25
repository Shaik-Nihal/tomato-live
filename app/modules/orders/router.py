import json
from uuid import UUID

import asyncpg
from fastapi import APIRouter, Depends, Header, Request, Response

from app.common.deps import get_current_actor, require_roles
from app.common.errors import AppError
from app.common.geo import compute_eta_seconds
from app.common.rate_limit import enforce_rate_limit
from app.common.security import AuthActor
from app.modules.orders.schemas import (
    CreateOrderRequest,
    OrderResponse,
    UpdateOrderStatusRequest,
)
from app.modules.orders.service import (
    compute_request_hash,
    compute_total_cents,
    ensure_order_view_permission,
    notify_order_status_change,
    serialize_order_row,
    transition_order_status,
)

router = APIRouter(prefix="/api/orders", tags=["orders"])


@router.post("", response_model=OrderResponse, status_code=201)
async def create_order(
    request: Request,
    response: Response,
    body: CreateOrderRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: AuthActor = Depends(require_roles("customer", "admin")),
) -> OrderResponse:
    await enforce_rate_limit(
        request, bucket="orders_create", limit=300, window_seconds=60, identifier=actor.actor_id
    )
    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            400,
            "MISSING_IDEMPOTENCY_KEY",
            "Idempotency-Key header is required when creating an order",
        )
    idem_key = idempotency_key.strip()
    if len(idem_key) > 200:
        raise AppError(400, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key exceeds 200 characters")

    items_list = [item.model_dump() for item in body.items]
    total_cents = compute_total_cents(items_list)
    delivery = body.delivery_location
    assert delivery is not None

    canonical_payload = {
        "restaurant_id": str(body.restaurant_id),
        "items": items_list,
        "delivery_lat": round(delivery.lat, 6),
        "delivery_lng": round(delivery.lng, 6),
        "currency": body.currency.upper(),
        "notes": body.notes,
    }
    req_hash = compute_request_hash(canonical_payload)

    db = request.app.state.db
    settings = request.app.state.settings

    async with db.pool.acquire() as conn:
        rest_row = await conn.fetchrow(
            "SELECT id, lat, lng, avg_prep_seconds FROM restaurants WHERE id = $1",
            body.restaurant_id,
        )
        if rest_row is None:
            raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")

        eta_sec, dist_km = compute_eta_seconds(
            order_status="PLACED",
            rider_lat=None,
            rider_lng=None,
            restaurant_lat=float(rest_row["lat"]),
            restaurant_lng=float(rest_row["lng"]),
            delivery_lat=delivery.lat,
            delivery_lng=delivery.lng,
            default_speed_kmh=settings.default_rider_speed_kmh,
            road_factor=settings.city_road_factor,
            remaining_prep_seconds=int(rest_row["avg_prep_seconds"]),
        )

        # Fast-path idempotency check + DB unique constraint safety net for concurrent races.
        existing = await conn.fetchrow(
            """
            SELECT * FROM orders
            WHERE customer_id = $1 AND idempotency_key = $2
            """,
            UUID(actor.user_id),
            idem_key,
        )
        if existing is not None:
            if existing["request_hash"] != req_hash:
                raise AppError(
                    409,
                    "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency-Key was already used with a different request payload",
                )
            response.status_code = 200
            response.headers["X-Idempotency-Replayed"] = "true"
            return OrderResponse(**serialize_order_row(existing))

        try:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    INSERT INTO orders (
                        customer_id, restaurant_id, status, payment_status, dispatch_status,
                        items_json, total_cents, currency, delivery_lat, delivery_lng,
                        idempotency_key, request_hash, eta_seconds, distance_km, notes
                    )
                    VALUES (
                        $1, $2, 'PLACED', 'PENDING', 'UNASSIGNED',
                        $3::jsonb, $4, $5, $6, $7,
                        $8, $9, $10, $11, $12
                    )
                    RETURNING *
                    """,
                    UUID(actor.user_id),
                    body.restaurant_id,
                    json.dumps(items_list),
                    total_cents,
                    body.currency.upper(),
                    delivery.lat,
                    delivery.lng,
                    idem_key,
                    req_hash,
                    eta_sec,
                    dist_km,
                    body.notes,
                )
                await conn.execute(
                    """
                    INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role)
                    VALUES ($1, NULL, 'PLACED', $2, $3)
                    """,
                    row["id"],
                    UUID(actor.user_id),
                    actor.role,
                )
        except asyncpg.UniqueViolationError:
            existing = await conn.fetchrow(
                """
                SELECT * FROM orders
                WHERE customer_id = $1 AND idempotency_key = $2
                """,
                UUID(actor.user_id),
                idem_key,
            )
            if existing is None or existing["request_hash"] != req_hash:
                raise AppError(
                    409,
                    "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency-Key was already used with a different request payload",
                ) from None
            response.status_code = 200
            response.headers["X-Idempotency-Replayed"] = "true"
            return OrderResponse(**serialize_order_row(existing))

    return OrderResponse(**serialize_order_row(row))


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    request: Request,
    order_id: UUID,
    actor: AuthActor = Depends(get_current_actor),
) -> OrderResponse:
    db = request.app.state.db
    async with db.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
    if row is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    ensure_order_view_permission(row, actor)
    return OrderResponse(**serialize_order_row(row))


@router.get("/{order_id}/history")
async def get_order_history(
    request: Request,
    order_id: UUID,
    actor: AuthActor = Depends(get_current_actor),
) -> dict[str, object]:
    db = request.app.state.db
    async with db.pool.acquire() as conn:
        order_row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        if order_row is None:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
        ensure_order_view_permission(order_row, actor)
        events = await conn.fetch(
            """
            SELECT from_status, to_status, actor_id, actor_role, reason, created_at
            FROM order_status_history
            WHERE order_id = $1
            ORDER BY created_at ASC, id ASC
            """,
            order_id,
        )
    return {
        "order_id": str(order_id),
        "history": [
            {
                "from_status": e["from_status"],
                "to_status": e["to_status"],
                "actor_id": str(e["actor_id"]) if e["actor_id"] else None,
                "actor_role": e["actor_role"],
                "reason": e["reason"],
                "created_at": e["created_at"].isoformat(),
            }
            for e in events
        ],
    }


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status(
    request: Request,
    order_id: UUID,
    body: UpdateOrderStatusRequest,
    actor: AuthActor = Depends(get_current_actor),
) -> OrderResponse:
    await enforce_rate_limit(
        request, bucket="orders_status", limit=600, window_seconds=60, identifier=actor.actor_id
    )
    db = request.app.state.db
    redis_client = request.app.state.redis.client

    async with db.pool.acquire() as conn:
        async with conn.transaction():
            order, changed = await transition_order_status(
                conn=conn,
                redis_client=redis_client,
                order_id=order_id,
                new_status=body.status,
                actor_id=actor.actor_id,
                actor_role=actor.role,
                reason=body.reason,
            )

    if changed:
        await notify_order_status_change(redis_client, order)
        # Wake outbox relay immediately on READY so dispatch starts within milliseconds.
        if body.status == "READY":
            wake_event = getattr(request.app.state, "outbox_wake_event", None)
            if wake_event is not None:
                wake_event.set()

    return OrderResponse(**order)
