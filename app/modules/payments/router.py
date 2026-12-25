import hashlib
import json
from decimal import ROUND_HALF_UP, Decimal
from uuid import UUID

import asyncpg
from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, Field

from app.common.errors import AppError
from app.common.security import verify_webhook_signature
from app.modules.orders.service import notify_order_status_change, transition_order_status

router = APIRouter(prefix="/api/payments", tags=["payments"])


class PaymentWebhookData(BaseModel):
    model_config = ConfigDict(extra="allow")

    order_id: UUID
    amount: float = Field(gt=0)


class PaymentWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str = Field(min_length=1, max_length=200)
    type: str = Field(min_length=1, max_length=100)
    data: PaymentWebhookData


def _amount_to_cents(amount: float) -> int:
    return int((Decimal(str(amount)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


@router.post("/webhook")
async def payment_webhook(request: Request) -> dict[str, object]:
    """Verify HMAC-SHA256 signature on raw body, enforce replay window, process idempotently."""
    settings = request.app.state.settings
    raw_body = await request.body()
    signature_header = request.headers.get("X-Signature")

    is_valid, reason = verify_webhook_signature(
        secret=settings.payment_webhook_secret,
        header_value=signature_header,
        raw_body=raw_body,
        tolerance_seconds=settings.payment_webhook_tolerance_seconds,
    )
    if not is_valid:
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", reason)

    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookPayload.model_validate(parsed_json)
    except Exception as exc:
        raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", f"Malformed webhook payload: {exc}") from exc

    payload_hash = hashlib.sha256(raw_body).hexdigest()
    amount_cents = _amount_to_cents(payload.data.amount)

    db = request.app.state.db
    redis_client = request.app.state.redis.client
    transitioned_order: dict[str, object] | None = None
    status_changed = False

    async with db.pool.acquire() as conn:
        async with conn.transaction():
            # Idempotency check via primary key on webhook_events.
            existing_event = await conn.fetchrow(
                "SELECT event_id, payload_hash FROM webhook_events WHERE event_id = $1",
                payload.id,
            )
            if existing_event is not None:
                return {
                    "received": True,
                    "event_id": payload.id,
                    "replayed": True,
                    "message": "Event already processed",
                }

            order_row = await conn.fetchrow(
                "SELECT * FROM orders WHERE id = $1 FOR UPDATE",
                payload.data.order_id,
            )
            if order_row is None:
                raise AppError(404, "ORDER_NOT_FOUND", "Order referenced by webhook does not exist")

            try:
                await conn.execute(
                    """
                    INSERT INTO webhook_events (event_id, event_type, order_id, amount_cents, payload_hash)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    payload.id,
                    payload.type,
                    payload.data.order_id,
                    amount_cents,
                    payload_hash,
                )
            except asyncpg.UniqueViolationError:
                return {
                    "received": True,
                    "event_id": payload.id,
                    "replayed": True,
                    "message": "Event already processed",
                }

            if payload.type == "payment.succeeded":
                expected_cents = int(order_row["total_cents"])
                if amount_cents != expected_cents:
                    raise AppError(
                        400,
                        "AMOUNT_MISMATCH",
                        "Payment amount does not match order total",
                        details={
                            "expected_total": round(expected_cents / 100.0, 2),
                            "received_amount": round(amount_cents / 100.0, 2),
                        },
                    )
                await conn.execute(
                    """
                    UPDATE orders
                    SET payment_status = 'SUCCEEDED',
                        paid_at = COALESCE(paid_at, NOW()),
                        updated_at = NOW()
                    WHERE id = $1
                    """,
                    payload.data.order_id,
                )
                transitioned_order, status_changed = await transition_order_status(
                    conn=conn,
                    redis_client=redis_client,
                    order_id=payload.data.order_id,
                    new_status="ACCEPTED",
                    actor_id=None,
                    actor_role="system",
                    reason=f"Payment succeeded (event {payload.id})",
                    from_payment_webhook=True,
                )
            elif payload.type == "payment.failed":
                if str(order_row["payment_status"]) != "SUCCEEDED":
                    await conn.execute(
                        """
                        UPDATE orders
                        SET payment_status = 'FAILED',
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        payload.data.order_id,
                    )
            else:
                # Acknowledge unknown event types safely without side effects.
                return {
                    "received": True,
                    "event_id": payload.id,
                    "replayed": False,
                    "ignored": True,
                    "event_type": payload.type,
                }

    if status_changed and transitioned_order is not None:
        await notify_order_status_change(redis_client, transitioned_order)

    return {
        "received": True,
        "event_id": payload.id,
        "replayed": False,
        "order_id": str(payload.data.order_id),
        "order_status": transitioned_order["status"] if transitioned_order else None,
        "payment_status": "SUCCEEDED" if payload.type == "payment.succeeded" else "FAILED",
    }
