"""Deterministic delay reason classifier backed purely by real order/dispatch/rider telemetry."""

from datetime import UTC, datetime
from typing import Any

import asyncpg

from app.db.redis_client import rider_alive_key, rider_meta_key

# SLA thresholds (seconds) used for ops delay classification.
PAYMENT_DELAY_THRESHOLD_S = 180
PREP_DELAY_THRESHOLD_S = 900  # 15 minutes
DISPATCH_DELAY_THRESHOLD_S = 90
TRANSIT_DELAY_THRESHOLD_S = 1800  # 30 minutes


async def classify_order_delay(
    conn: asyncpg.Connection,
    redis_client: Any,
    order_row: asyncpg.Record,
) -> dict[str, Any]:
    now = datetime.now(UTC)
    status = str(order_row["status"])
    payment_status = str(order_row["payment_status"])
    dispatch_status = str(order_row["dispatch_status"])
    order_id = order_row["id"]

    placed_at: datetime = order_row["placed_at"]
    total_elapsed_s = max(0.0, (now - placed_at.astimezone(UTC)).total_seconds())

    offer_stats = await conn.fetchrow(
        """
        SELECT
            COUNT(*) AS total_offers,
            COUNT(*) FILTER (WHERE status = 'EXPIRED') AS expired_offers,
            COUNT(*) FILTER (WHERE status = 'REJECTED') AS rejected_offers,
            COUNT(*) FILTER (WHERE status = 'PENDING' AND expires_at > NOW()) AS active_pending
        FROM order_offers
        WHERE order_id = $1
        """,
        order_id,
    )
    total_offers = int(offer_stats["total_offers"] or 0)
    expired_offers = int(offer_stats["expired_offers"] or 0)
    rejected_offers = int(offer_stats["rejected_offers"] or 0)
    active_pending = int(offer_stats["active_pending"] or 0)

    rider_online: bool | None = None
    rider_last_seen_age_s: float | None = None
    if order_row["rider_id"] is not None:
        rid_str = str(order_row["rider_id"])
        rider_online = bool(await redis_client.exists(rider_alive_key(rid_str)))
        meta = await redis_client.hgetall(rider_meta_key(rid_str))
        if meta.get("updated_at"):
            try:
                last_dt = datetime.fromisoformat(meta["updated_at"])
                rider_last_seen_age_s = max(0.0, (now - last_dt.astimezone(UTC)).total_seconds())
            except ValueError:
                pass

    reason = "ON_TIME"
    severity = "none"
    summary = f"Order is currently {status} and progressing normally."

    if status == "CANCELLED":
        reason = "CANCELLED"
        severity = "info"
        summary = "Order has been cancelled."
    elif status == "DELIVERED":
        reason = "COMPLETED"
        severity = "none"
        summary = "Order has been delivered."
    elif status == "PLACED" and payment_status != "SUCCEEDED":
        if payment_status == "FAILED":
            reason = "PAYMENT_FAILED"
            severity = "high"
            summary = "Payment failed; order cannot be accepted until payment succeeds."
        elif total_elapsed_s > PAYMENT_DELAY_THRESHOLD_S:
            reason = "AWAITING_PAYMENT"
            severity = "medium"
            summary = (
                f"Order has been awaiting payment confirmation for {round(total_elapsed_s / 60, 1)} min."
            )
        else:
            reason = "AWAITING_PAYMENT"
            severity = "low"
            summary = "Order is awaiting payment confirmation."
    elif status == "ACCEPTED":
        accepted_at: datetime | None = order_row["accepted_at"]
        prep_elapsed = max(0.0, (now - accepted_at.astimezone(UTC)).total_seconds()) if accepted_at else 0.0
        if prep_elapsed > PREP_DELAY_THRESHOLD_S:
            reason = "RESTAURANT_PREP_DELAY"
            severity = "high"
            summary = (
                f"Restaurant preparation has taken {round(prep_elapsed / 60, 1)} min "
                f"(above {PREP_DELAY_THRESHOLD_S // 60} min threshold)."
            )
        else:
            reason = "ON_TIME"
            severity = "none"
            summary = f"Restaurant is preparing the order ({round(prep_elapsed / 60, 1)} min elapsed)."
    elif status == "READY" and order_row["rider_id"] is None:
        ready_at: datetime | None = order_row["ready_at"]
        wait_s = max(0.0, (now - ready_at.astimezone(UTC)).total_seconds()) if ready_at else 0.0
        if expired_offers >= 1:
            reason = "OFFER_TIMEOUT_CASCADE"
            severity = "high" if expired_offers >= 2 else "medium"
            summary = (
                f"{expired_offers} rider offer(s) timed out after 30s "
                f"(rejected={rejected_offers}, active_pending={active_pending}, "
                f"dispatch_status={dispatch_status})."
            )
        elif order_row["last_dispatch_error"] == "NO_RIDER_AVAILABLE" or (
            total_offers == 0 and wait_s > DISPATCH_DELAY_THRESHOLD_S
        ):
            reason = "NO_RIDER_AVAILABLE"
            severity = "high"
            summary = (
                f"Order has been READY for {round(wait_s / 60, 1)} min with no eligible "
                f"online rider within search radius (attempts={order_row['dispatch_attempts']})."
            )
        elif wait_s > DISPATCH_DELAY_THRESHOLD_S:
            reason = "DISPATCH_ASSIGNMENT_DELAY"
            severity = "medium"
            summary = (
                f"Order has been waiting {round(wait_s / 60, 1)} min for rider acceptance "
                f"(offers_sent={total_offers}, active_pending={active_pending})."
            )
        else:
            reason = "ON_TIME"
            severity = "none"
            summary = f"Order is READY and actively being dispatched (dispatch_status={dispatch_status})."
    elif status in ("READY", "PICKED_UP") and order_row["rider_id"] is not None:
        if rider_online is False:
            reason = "RIDER_OFFLINE"
            severity = "high"
            age_note = (
                f" (last ping {round(rider_last_seen_age_s)}s ago)"
                if rider_last_seen_age_s is not None
                else ""
            )
            summary = f"Assigned rider appears offline (silent >60s){age_note}."
        elif status == "READY":
            assigned_at: datetime | None = order_row["assigned_at"]
            pickup_wait = (
                max(0.0, (now - assigned_at.astimezone(UTC)).total_seconds()) if assigned_at else 0.0
            )
            if pickup_wait > 600:
                reason = "RIDER_PICKUP_DELAY"
                severity = "medium"
                summary = (
                    f"Rider was assigned {round(pickup_wait / 60, 1)} min ago and has not "
                    "marked the order PICKED_UP yet."
                )
            else:
                reason = "ON_TIME"
                severity = "none"
                summary = "Rider is assigned and en route to the restaurant for pickup."
        else:
            picked_at: datetime | None = order_row["picked_up_at"]
            transit_s = max(0.0, (now - picked_at.astimezone(UTC)).total_seconds()) if picked_at else 0.0
            if transit_s > TRANSIT_DELAY_THRESHOLD_S:
                reason = "TRANSIT_DELAY"
                severity = "high"
                summary = (
                    f"Order has been in transit for {round(transit_s / 60, 1)} min "
                    f"(above {TRANSIT_DELAY_THRESHOLD_S // 60} min threshold)."
                )
            else:
                reason = "ON_TIME"
                severity = "none"
                summary = f"Order is in transit with the rider ({round(transit_s / 60, 1)} min since pickup)."

    return {
        "order_id": str(order_id),
        "reason": reason,
        "severity": severity,
        "summary": summary,
        "status": status,
        "dispatch_status": dispatch_status,
        "payment_status": payment_status,
        "minutes_elapsed": round(total_elapsed_s / 60.0, 2),
        "offers_total": total_offers,
        "offers_expired": expired_offers,
        "offers_rejected": rejected_offers,
        "rider_online": rider_online,
    }
