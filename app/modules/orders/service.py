import hashlib
import json
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any
from uuid import UUID

import asyncpg

from app.common.errors import AppError
from app.common.security import AuthActor, Role
from app.db.redis_client import order_track_channel, rider_active_orders_key

# Strict allowed transitions (M2). Note: dispatch assignment does NOT alter order.status;
# status stays strictly PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED (or CANCELLED).
ALLOWED_TRANSITIONS: dict[str, dict[str, set[Role]]] = {
    "PLACED": {
        "ACCEPTED": {"restaurant", "admin"},
        "CANCELLED": {"customer", "restaurant", "admin"},
    },
    "ACCEPTED": {
        "READY": {"restaurant", "admin"},
        "CANCELLED": {"customer", "restaurant", "admin"},
    },
    "READY": {
        "PICKED_UP": {"rider", "admin"},
        "CANCELLED": {"restaurant", "admin"},
    },
    "PICKED_UP": {
        "DELIVERED": {"rider", "admin"},
        "CANCELLED": {"admin"},
    },
    "DELIVERED": {},
    "CANCELLED": {},
}

_STATUS_TIMESTAMP_COLUMN = {
    "ACCEPTED": "accepted_at",
    "READY": "ready_at",
    "PICKED_UP": "picked_up_at",
    "DELIVERED": "delivered_at",
    "CANCELLED": "cancelled_at",
}


def compute_total_cents(items: list[dict[str, Any]]) -> int:
    total = Decimal("0")
    for item in items:
        qty = Decimal(str(item["quantity"]))
        price = Decimal(str(item["unit_price"]))
        total += qty * price
    cents = int((total * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    if cents <= 0:
        raise AppError(422, "INVALID_TOTAL", "Order total must be greater than zero")
    return cents


def compute_request_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def serialize_order_row(row: asyncpg.Record) -> dict[str, Any]:
    raw_items = row["items_json"]
    items = json.loads(raw_items) if isinstance(raw_items, str) else list(raw_items)
    total_cents = int(row["total_cents"])

    def _iso(val: datetime | None) -> str | None:
        return val.astimezone(UTC).isoformat() if val is not None else None

    return {
        "id": str(row["id"]),
        "status": str(row["status"]),
        "total": round(total_cents / 100.0, 2),
        "total_cents": total_cents,
        "currency": str(row["currency"]),
        "payment_status": str(row["payment_status"]),
        "dispatch_status": str(row["dispatch_status"]),
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
        "rider_id": str(row["rider_id"]) if row["rider_id"] is not None else None,
        "items": items,
        "delivery_location": {
            "lat": float(row["delivery_lat"]),
            "lng": float(row["delivery_lng"]),
        },
        "surge_multiplier": float(row["surge_multiplier"]),
        "batch_id": str(row["batch_id"]) if row["batch_id"] is not None else None,
        "dispatch_attempts": int(row["dispatch_attempts"]),
        "eta_seconds": int(row["eta_seconds"]) if row["eta_seconds"] is not None else None,
        "distance_km": float(row["distance_km"]) if row["distance_km"] is not None else None,
        "delay_reason": row["delay_reason"],
        "notes": row["notes"],
        "placed_at": _iso(row["placed_at"]),
        "paid_at": _iso(row["paid_at"]),
        "accepted_at": _iso(row["accepted_at"]),
        "ready_at": _iso(row["ready_at"]),
        "assigned_at": _iso(row["assigned_at"]),
        "picked_up_at": _iso(row["picked_up_at"]),
        "delivered_at": _iso(row["delivered_at"]),
        "cancelled_at": _iso(row["cancelled_at"]),
    }


def ensure_order_view_permission(row: asyncpg.Record, actor: AuthActor) -> None:
    if actor.role == "admin":
        return
    if actor.role == "customer" and str(row["customer_id"]) == actor.actor_id:
        return
    if actor.role == "restaurant" and str(row["restaurant_id"]) == actor.actor_id:
        return
    if actor.role == "rider" and row["rider_id"] is not None:
        if str(row["rider_id"]) == actor.actor_id:
            return
    raise AppError(403, "FORBIDDEN", "You do not have access to this order")


async def publish_tracking_event(
    redis_client: Any, order_id: str, event_type: str, data: dict[str, Any]
) -> None:
    envelope = json.dumps(
        {
            "event": event_type,
            "order_id": order_id,
            "timestamp": datetime.now(UTC).isoformat(),
            "data": data,
        }
    )
    try:
        await redis_client.publish(order_track_channel(order_id), envelope)
    except Exception:
        # Tracking publish is best-effort; DB remains the source of truth.
        pass


async def transition_order_status(
    *,
    conn: asyncpg.Connection,
    redis_client: Any,
    order_id: UUID,
    new_status: str,
    actor_id: str | None,
    actor_role: Role | str,
    reason: str | None = None,
    from_payment_webhook: bool = False,
) -> tuple[dict[str, Any], bool]:
    """Perform a locked, validated state transition. Returns (serialized_order, changed)."""
    # Lock order row first (global lock ordering: orders -> riders).
    order_row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1 FOR UPDATE", order_id)
    if order_row is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    current_status = str(order_row["status"])
    payment_status = str(order_row["payment_status"])
    assigned_rider_id = order_row["rider_id"]

    # Ownership enforcement for non-admin, non-system actors.
    if not from_payment_webhook and actor_role != "admin":
        if actor_role == "customer" and str(order_row["customer_id"]) != actor_id:
            raise AppError(403, "FORBIDDEN", "Customer does not own this order")
        if actor_role == "restaurant" and str(order_row["restaurant_id"]) != actor_id:
            raise AppError(403, "FORBIDDEN", "Restaurant does not own this order")
        if actor_role == "rider":
            if assigned_rider_id is None or str(assigned_rider_id) != actor_id:
                raise AppError(403, "FORBIDDEN", "Rider is not assigned to this order")

    # Idempotent accept if payment webhook already transitioned PLACED -> ACCEPTED.
    if (
        new_status == "ACCEPTED"
        and current_status == "ACCEPTED"
        and payment_status == "SUCCEEDED"
        and (from_payment_webhook or actor_role in ("restaurant", "admin"))
    ):
        return serialize_order_row(order_row), False

    if from_payment_webhook:
        if current_status != "PLACED" or new_status != "ACCEPTED":
            return serialize_order_row(order_row), False
    else:
        allowed_next = ALLOWED_TRANSITIONS.get(current_status, {})
        allowed_roles = allowed_next.get(new_status)
        if allowed_roles is None:
            raise AppError(
                409,
                "INVALID_STATE_TRANSITION",
                f"Cannot transition order from {current_status} to {new_status}",
                details={"from_status": current_status, "to_status": new_status},
            )
        if actor_role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor_role}' cannot transition order from {current_status} to {new_status}",
            )

    # M6 rule: never accept an order before payment succeeds.
    if new_status == "ACCEPTED" and payment_status != "SUCCEEDED":
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order cannot be accepted until payment succeeds",
            details={"payment_status": payment_status},
        )

    ts_col = _STATUS_TIMESTAMP_COLUMN[new_status]
    actor_uuid = UUID(actor_id) if actor_id else None

    if new_status == "READY":
        updated_row = await conn.fetchrow(
            f"""
            UPDATE orders
            SET status = $2,
                {ts_col} = NOW(),
                dispatch_status = CASE WHEN rider_id IS NULL THEN 'UNASSIGNED' ELSE dispatch_status END,
                next_dispatch_at = CASE WHEN rider_id IS NULL THEN NOW() ELSE next_dispatch_at END,
                updated_at = NOW()
            WHERE id = $1
            RETURNING *
            """,
            order_id,
            new_status,
        )
        # Transactional outbox: guarantees dispatch job is never lost even if Redis fails.
        await conn.execute(
            """
            INSERT INTO outbox_events (event_type, aggregate_id, payload_json)
            VALUES ('order.ready', $1, $2::jsonb)
            """,
            order_id,
            json.dumps({"order_id": str(order_id), "attempt": 1}),
        )
    else:
        updated_row = await conn.fetchrow(
            f"""
            UPDATE orders
            SET status = $2,
                {ts_col} = NOW(),
                eta_seconds = CASE WHEN $2 IN ('DELIVERED', 'CANCELLED') THEN 0 ELSE eta_seconds END,
                distance_km = CASE WHEN $2 IN ('DELIVERED', 'CANCELLED') THEN 0 ELSE distance_km END,
                updated_at = NOW()
            WHERE id = $1
            RETURNING *
            """,
            order_id,
            new_status,
        )

    # Expire any pending offers and release rider capacity when finishing or cancelling.
    rider_released = False
    if new_status in ("DELIVERED", "CANCELLED"):
        if new_status == "CANCELLED":
            await conn.execute(
                """
                UPDATE order_offers
                SET status = 'EXPIRED', responded_at = NOW()
                WHERE order_id = $1 AND status = 'PENDING'
                """,
                order_id,
            )
        if assigned_rider_id is not None:
            await conn.execute(
                """
                UPDATE riders
                SET active_orders_count = GREATEST(active_orders_count - 1, 0)
                WHERE id = $1
                """,
                assigned_rider_id,
            )
            rider_released = True

    await conn.execute(
        """
        INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason)
        VALUES ($1, $2, $3, $4, $5, $6)
        """,
        order_id,
        current_status,
        new_status,
        actor_uuid,
        str(actor_role),
        reason,
    )

    serialized = serialize_order_row(updated_row)

    # Defer side effects for caller to publish after commit when invoked inside outer tx,
    # or publish immediately here if caller commits right after? Better: helper returns
    # metadata — we publish after transaction in router/webhook, or here safely:
    if rider_released and assigned_rider_id is not None:
        try:
            await redis_client.srem(rider_active_orders_key(str(assigned_rider_id)), str(order_id))
        except Exception:
            pass

    # Keep cached route status in Redis synced so rider GPS pings compute accurate ETAs.
    try:
        route_key = f"order:route:{order_id}"
        if new_status == "PICKED_UP":
            if await redis_client.exists(route_key):
                await redis_client.hset(route_key, "status", "PICKED_UP")
        elif new_status in ("DELIVERED", "CANCELLED"):
            await redis_client.delete(route_key)
    except Exception:
        pass

    return serialized, True


async def notify_order_status_change(redis_client: Any, order: dict[str, Any]) -> None:
    await publish_tracking_event(
        redis_client,
        order["id"],
        "order.status_changed",
        {
            "status": order["status"],
            "payment_status": order["payment_status"],
            "dispatch_status": order["dispatch_status"],
            "rider_id": order["rider_id"],
            "eta_seconds": order["eta_seconds"],
            "distance_km": order["distance_km"],
        },
    )
