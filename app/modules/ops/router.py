from collections import Counter

from fastapi import APIRouter, Depends, Request

from app.common.deps import require_roles
from app.common.geo import compute_surge_multiplier, grid_cell_key
from app.common.security import AuthActor
from app.db.redis_client import RIDERS_GEO_KEY, rider_alive_key
from app.modules.support.classifier import classify_order_delay

router = APIRouter(prefix="/api/ops", tags=["ops"])


@router.get("/overview")
async def ops_overview(
    request: Request,
    _actor: AuthActor = Depends(require_roles("admin")),
) -> dict[str, object]:
    db = request.app.state.db
    redis_client = request.app.state.redis.client

    async with db.pool.acquire() as conn:
        status_rows = await conn.fetch("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status")
        rider_stats = await conn.fetchrow(
            """
            SELECT COUNT(*) AS total_riders,
                   COALESCE(SUM(active_orders_count), 0) AS total_active_assignments,
                   COALESCE(SUM(capacity), 0) AS total_capacity
            FROM riders
            """
        )
        active_offers = await conn.fetchval(
            "SELECT COUNT(*) FROM order_offers WHERE status = 'PENDING' AND expires_at > NOW()"
        )
        outbox_backlog = await conn.fetchval("SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL")

    geo_members = await redis_client.zrange(RIDERS_GEO_KEY, 0, -1)
    online_riders = 0
    if geo_members:
        pipe = redis_client.pipeline(transaction=False)
        for rid in geo_members:
            pipe.exists(rider_alive_key(rid))
        online_riders = sum(1 for flag in await pipe.execute() if flag)

    return {
        "orders_by_status": {str(r["status"]): int(r["cnt"]) for r in status_rows},
        "riders": {
            "total": int(rider_stats["total_riders"] or 0),
            "online": online_riders,
            "active_assignments": int(rider_stats["total_active_assignments"] or 0),
            "total_capacity": int(rider_stats["total_capacity"] or 0),
        },
        "dispatch": {
            "active_pending_offers": int(active_offers or 0),
            "outbox_unpublished": int(outbox_backlog or 0),
        },
    }


@router.get("/delays")
async def ops_delays(
    request: Request,
    _actor: AuthActor = Depends(require_roles("admin")),
) -> dict[str, object]:
    """Ops view classifying delay reasons across all active orders."""
    db = request.app.state.db
    redis_client = request.app.state.redis.client

    async with db.pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT * FROM orders
            WHERE status NOT IN ('DELIVERED', 'CANCELLED')
            ORDER BY placed_at ASC
            LIMIT 200
            """
        )
        classifications = [await classify_order_delay(conn, redis_client, r) for r in rows]

    counts = Counter(c["reason"] for c in classifications)
    return {
        "active_orders_checked": len(classifications),
        "by_reason": dict(counts),
        "delayed": [c for c in classifications if c["reason"] != "ON_TIME"],
    }


@router.get("/surge")
async def ops_surge(
    request: Request,
    _actor: AuthActor = Depends(require_roles("admin")),
) -> dict[str, object]:
    """Per-cell surge multipliers based on live READY demand vs alive riders."""
    db = request.app.state.db
    redis_client = request.app.state.redis.client

    async with db.pool.acquire() as conn:
        demand_rows = await conn.fetch(
            """
            SELECT r.lat, r.lng, COUNT(*) AS cnt
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.status = 'READY' AND o.rider_id IS NULL
            GROUP BY r.lat, r.lng
            """
        )
        free_rider_rows = await conn.fetch("SELECT id FROM riders WHERE active_orders_count < capacity")

    demand_by_cell: Counter[str] = Counter()
    for row in demand_rows:
        demand_by_cell[grid_cell_key(float(row["lat"]), float(row["lng"]))] += int(row["cnt"])

    supply_by_cell: Counter[str] = Counter()
    free_ids = [str(r["id"]) for r in free_rider_rows]
    if free_ids:
        positions = await redis_client.geopos(RIDERS_GEO_KEY, *free_ids)
        pipe = redis_client.pipeline(transaction=False)
        for rid in free_ids:
            pipe.exists(rider_alive_key(rid))
        alive_flags = await pipe.execute()
        for pos, alive in zip(positions, alive_flags, strict=False):
            if alive and pos is not None:
                lng, lat = float(pos[0]), float(pos[1])
                supply_by_cell[grid_cell_key(lat, lng)] += 1

    all_cells = sorted(set(demand_by_cell.keys()) | set(supply_by_cell.keys()))
    return {
        "cells": [
            {
                "cell": cell,
                "unassigned_ready_orders": demand_by_cell[cell],
                "free_online_riders": supply_by_cell[cell],
                "surge_multiplier": compute_surge_multiplier(demand_by_cell[cell], supply_by_cell[cell]),
            }
            for cell in all_cells
        ]
    }
