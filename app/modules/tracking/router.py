import asyncio
import json
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.common.deps import get_current_actor_sse
from app.common.errors import AppError
from app.common.security import AuthActor
from app.db.redis_client import order_track_channel, rider_alive_key, rider_meta_key
from app.modules.orders.service import ensure_order_view_permission, serialize_order_row

router = APIRouter(prefix="/api/orders", tags=["tracking"])


def _format_sse(event: str, data: dict[str, object]) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


@router.get("/{order_id}/track")
async def track_order_sse(
    request: Request,
    order_id: UUID,
    actor: AuthActor = Depends(get_current_actor_sse),
) -> StreamingResponse:
    """Server-Sent Events stream delivering real-time order status, rider location, and ETA."""
    db = request.app.state.db
    redis_client = request.app.state.redis.client
    settings = request.app.state.settings

    async with db.pool.acquire() as conn:
        order_row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
    if order_row is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    ensure_order_view_permission(order_row, actor)

    initial_order = serialize_order_row(order_row)
    initial_rider_loc: dict[str, object] | None = None
    if initial_order["rider_id"]:
        rid = initial_order["rider_id"]
        meta = await redis_client.hgetall(rider_meta_key(rid))
        alive = bool(await redis_client.exists(rider_alive_key(rid)))
        if meta.get("lat") and meta.get("lng"):
            initial_rider_loc = {
                "rider_id": rid,
                "lat": float(meta["lat"]),
                "lng": float(meta["lng"]),
                "is_online": alive,
                "updated_at": meta.get("updated_at"),
            }

    async def event_generator() -> AsyncGenerator[str, None]:
        pubsub = redis_client.pubsub()
        channel = order_track_channel(str(order_id))
        await pubsub.subscribe(channel)
        try:
            # Always emit an immediate snapshot upon connecting.
            yield _format_sse(
                "snapshot",
                {
                    "order_id": str(order_id),
                    "timestamp": datetime.now(UTC).isoformat(),
                    "data": {
                        "order": initial_order,
                        "rider_location": initial_rider_loc,
                    },
                },
            )

            # Terminal orders do not receive further live events; close cleanly after snapshot.
            if initial_order["status"] in ("DELIVERED", "CANCELLED"):
                return

            heartbeat_interval = settings.sse_heartbeat_seconds
            while not await request.is_disconnected():
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=1.0,
                )
                if message is not None and message.get("type") == "message":
                    raw = message.get("data")
                    try:
                        parsed = json.loads(raw) if isinstance(raw, str) else raw
                    except Exception:
                        continue
                    event_name = str(parsed.get("event", "update"))
                    yield _format_sse(event_name, parsed)
                    # Close stream gracefully once order reaches terminal state.
                    status_val = (parsed.get("data") or {}).get("status")
                    if event_name == "order.status_changed" and status_val in (
                        "DELIVERED",
                        "CANCELLED",
                    ):
                        return
                else:
                    heartbeat_interval -= 1.0
                    if heartbeat_interval <= 0:
                        yield ": ping\n\n"
                        heartbeat_interval = settings.sse_heartbeat_seconds
                    await asyncio.sleep(0.05)
        finally:
            try:
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            except Exception:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
