"""Async dispatch worker driven by PostgreSQL Transactional Outbox + Redis Streams.

Architecture highlights:
- Never executes inside an HTTP request handler.
- Outbox relay publishes durable PostgreSQL events to a capped Redis Stream (fits Render 25MB Valkey).
- Stream consumer runs with bounded concurrency and offers to the nearest alive rider via GEOSEARCH.
- Supports surge-aware scoring and 2-order route batching when rider capacity >= 2.
- 1s recovery/expiry sweeper expires 30s timed-out offers, re-enqueues unassigned READY orders,
  and guarantees full recovery even if Redis is wiped/restarted.
"""

import asyncio
import json
import logging
import os
import time
from datetime import datetime
from uuid import UUID

import asyncpg
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from app.common.geo import batch_detour_km, compute_surge_multiplier, grid_cell_key
from app.config import Settings
from app.db.pool import Database
from app.db.redis_client import (
    DISPATCH_GROUP_NAME,
    DISPATCH_STREAM_KEY,
    LOCATION_FLUSH_STREAM,
    RIDERS_GEO_KEY,
    RedisManager,
    rider_alive_key,
)
from app.modules.orders.service import publish_tracking_event

logger = logging.getLogger("tomato.dispatch")


class DispatchWorker:
    def __init__(self, db: Database, redis_mgr: RedisManager, settings: Settings) -> None:
        self.db = db
        self.redis_mgr = redis_mgr
        self.settings = settings
        self.outbox_wake_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._consumer_name = f"worker-{os.getpid()}-{id(self) % 10000}"
        self._semaphore = asyncio.Semaphore(settings.dispatch_concurrency)
        self._last_prune_at = 0.0
        self._last_flush_at = 0.0

    async def start(self) -> None:
        await self._ensure_consumer_group()
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._outbox_relay_loop(), name="outbox-relay"),
            asyncio.create_task(self._dispatch_consumer_loop(), name="dispatch-consumer"),
            asyncio.create_task(self._sweeper_loop(), name="dispatch-sweeper"),
        ]
        logger.info("Dispatch worker started (consumer=%s)", self._consumer_name)

    async def stop(self) -> None:
        self._stop_event.set()
        self.outbox_wake_event.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("Dispatch worker stopped")

    async def _ensure_consumer_group(self) -> None:
        client = self.redis_mgr.client
        try:
            await client.xgroup_create(
                name=DISPATCH_STREAM_KEY,
                groupname=DISPATCH_GROUP_NAME,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _outbox_relay_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                published = await self._relay_pending_outbox_batch()
                if published == 0:
                    try:
                        await asyncio.wait_for(
                            self.outbox_wake_event.wait(),
                            timeout=self.settings.outbox_poll_interval_seconds,
                        )
                    except TimeoutError:
                        pass
                    self.outbox_wake_event.clear()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in outbox relay loop")
                await asyncio.sleep(0.5)

    async def _relay_pending_outbox_batch(self, batch_size: int = 50) -> int:
        redis_client = self.redis_mgr.client
        async with self.db.pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    SELECT id, event_type, aggregate_id, payload_json
                    FROM outbox_events
                    WHERE published_at IS NULL
                    ORDER BY id ASC
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                    """,
                    batch_size,
                )
                if not rows:
                    return 0

                pipe = redis_client.pipeline(transaction=False)
                ids: list[int] = []
                for row in rows:
                    ids.append(int(row["id"]))
                    payload = (
                        row["payload_json"]
                        if isinstance(row["payload_json"], str)
                        else json.dumps(row["payload_json"])
                    )
                    pipe.xadd(
                        DISPATCH_STREAM_KEY,
                        {
                            "event_type": str(row["event_type"]),
                            "order_id": str(row["aggregate_id"]),
                            "payload": payload,
                        },
                        maxlen=self.settings.dispatch_stream_maxlen,
                        approximate=True,
                    )
                await pipe.execute()

                await conn.execute(
                    "UPDATE outbox_events SET published_at = NOW() WHERE id = ANY($1::bigint[])",
                    ids,
                )
                return len(ids)

    async def _dispatch_consumer_loop(self) -> None:
        in_flight: set[asyncio.Task[None]] = set()
        while not self._stop_event.is_set():
            try:
                client = self.redis_mgr.client
                try:
                    messages = await client.xreadgroup(
                        groupname=DISPATCH_GROUP_NAME,
                        consumername=self._consumer_name,
                        streams={DISPATCH_STREAM_KEY: ">"},
                        count=self.settings.dispatch_concurrency,
                        block=1000,
                    )
                except ResponseError as exc:
                    if "NOGROUP" in str(exc):
                        # Redis restarted and lost stream/group — recreate seamlessly.
                        await self._ensure_consumer_group()
                        continue
                    raise

                if not messages:
                    continue

                for _stream_name, entries in messages:
                    for msg_id, fields in entries:
                        task = asyncio.create_task(self._process_stream_message(msg_id, fields))
                        in_flight.add(task)
                        task.add_done_callback(in_flight.discard)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in dispatch consumer loop")
                await asyncio.sleep(0.5)

        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)

    async def _process_stream_message(self, msg_id: str, fields: dict[str, str]) -> None:
        async with self._semaphore:
            order_id_str = fields.get("order_id")
            try:
                if order_id_str:
                    await self.dispatch_order(UUID(order_id_str))
            except Exception:
                logger.exception("Dispatch failed for order=%s msg=%s", order_id_str, msg_id)
            finally:
                try:
                    await self.redis_mgr.client.xack(DISPATCH_STREAM_KEY, DISPATCH_GROUP_NAME, msg_id)
                except Exception:
                    pass

    async def _sweeper_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.expire_timed_out_offers()
                await self.recover_unassigned_ready_orders()

                now = time.monotonic()
                if now - self._last_flush_at >= self.settings.location_flush_interval_seconds:
                    await self.flush_location_history()
                    self._last_flush_at = now
                if now - self._last_prune_at >= self.settings.prune_geo_interval_seconds:
                    await self.prune_offline_riders_from_geo()
                    self._last_prune_at = now
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in dispatch sweeper loop")

            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.sweep_interval_seconds,
                )
            except TimeoutError:
                pass

    async def expire_timed_out_offers(self) -> int:
        """Expire offers past their 30s deadline and immediately re-enqueue the order."""
        expired_order_ids: list[UUID] = []
        async with self.db.pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    UPDATE order_offers
                    SET status = 'EXPIRED', responded_at = NOW()
                    WHERE id IN (
                        SELECT id FROM order_offers
                        WHERE status = 'PENDING' AND expires_at <= NOW()
                        ORDER BY expires_at ASC
                        LIMIT 100
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING order_id
                    """
                )
                for row in rows:
                    oid: UUID = row["order_id"]
                    expired_order_ids.append(oid)
                    await conn.execute(
                        """
                        UPDATE orders
                        SET dispatch_status = 'UNASSIGNED',
                            next_dispatch_at = NOW(),
                            delay_reason = 'OFFER_TIMEOUT_CASCADE',
                            updated_at = NOW()
                        WHERE id = $1 AND status = 'READY' AND rider_id IS NULL
                        """,
                        oid,
                    )
                    await conn.execute(
                        """
                        INSERT INTO outbox_events (event_type, aggregate_id, payload_json)
                        VALUES ('offer.expired', $1, $2::jsonb)
                        """,
                        oid,
                        json.dumps({"order_id": str(oid)}),
                    )
        if expired_order_ids:
            self.outbox_wake_event.set()
            logger.info("Expired %d timed-out offer(s)", len(expired_order_ids))
        return len(expired_order_ids)

    async def recover_unassigned_ready_orders(self) -> int:
        """Safety net: re-enqueue READY orders with no active offer (handles Redis restarts)."""
        count = 0
        async with self.db.pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    SELECT o.id
                    FROM orders o
                    WHERE o.status = 'READY'
                      AND o.rider_id IS NULL
                      AND o.dispatch_status IN ('UNASSIGNED', 'RETRYING')
                      AND (o.next_dispatch_at IS NULL OR o.next_dispatch_at <= NOW())
                      AND NOT EXISTS (
                          SELECT 1 FROM order_offers f
                          WHERE f.order_id = o.id AND f.status IN ('PENDING', 'ACCEPTED')
                      )
                    ORDER BY o.ready_at ASC NULLS LAST
                    LIMIT 50
                    FOR UPDATE OF o SKIP LOCKED
                    """
                )
                for row in rows:
                    oid: UUID = row["id"]
                    # Push next check out briefly so we don't spam duplicates while worker runs.
                    await conn.execute(
                        """
                        UPDATE orders
                        SET next_dispatch_at = NOW() + INTERVAL '5 seconds',
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        oid,
                    )
                    await conn.execute(
                        """
                        INSERT INTO outbox_events (event_type, aggregate_id, payload_json)
                        VALUES ('order.recover', $1, $2::jsonb)
                        """,
                        oid,
                        json.dumps({"order_id": str(oid)}),
                    )
                    count += 1
        if count:
            self.outbox_wake_event.set()
        return count

    async def dispatch_order(self, order_id: UUID) -> dict[str, object] | None:
        """Select nearest eligible alive rider and create a 30s PENDING offer."""
        redis_client = self.redis_mgr.client

        async with self.db.pool.acquire() as conn:
            order_row = await conn.fetchrow(
                """
                SELECT o.id, o.status, o.rider_id, o.dispatch_status, o.dispatch_attempts,
                       o.delivery_lat, o.delivery_lng,
                       r.lat AS rest_lat, r.lng AS rest_lng
                FROM orders o
                JOIN restaurants r ON r.id = o.restaurant_id
                WHERE o.id = $1
                """,
                order_id,
            )
            if order_row is None or str(order_row["status"]) != "READY":
                return None
            if order_row["rider_id"] is not None:
                return None

            existing_active = await conn.fetchval(
                """
                SELECT id FROM order_offers
                WHERE order_id = $1 AND status IN ('PENDING', 'ACCEPTED')
                LIMIT 1
                """,
                order_id,
            )
            if existing_active is not None:
                return None

            previously_offered_rows = await conn.fetch(
                "SELECT rider_id FROM order_offers WHERE order_id = $1",
                order_id,
            )
            excluded_ids = {str(r["rider_id"]) for r in previously_offered_rows}

            rest_lat = float(order_row["rest_lat"])
            rest_lng = float(order_row["rest_lng"])
            delivery_lat = float(order_row["delivery_lat"])
            delivery_lng = float(order_row["delivery_lng"])

            candidate = await self._find_best_rider(
                conn=conn,
                redis_client=redis_client,
                rest_lat=rest_lat,
                rest_lng=rest_lng,
                delivery_lat=delivery_lat,
                delivery_lng=delivery_lng,
                excluded_ids=excluded_ids,
            )

            # Compute surge multiplier for restaurant's coarse grid cell.
            cell = grid_cell_key(rest_lat, rest_lng)
            unassigned_near = await conn.fetchval(
                """
                SELECT COUNT(*) FROM orders o
                JOIN restaurants r ON r.id = o.restaurant_id
                WHERE o.status = 'READY'
                  AND o.rider_id IS NULL
                  AND ABS(r.lat - $1) <= 0.02
                  AND ABS(r.lng - $2) <= 0.02
                """,
                rest_lat,
                rest_lng,
            )
            alive_free_count = candidate["alive_free_count"] if candidate else 0
            surge = compute_surge_multiplier(int(unassigned_near or 0), int(alive_free_count))

            if candidate is None:
                attempts = int(order_row["dispatch_attempts"]) + 1
                # Retry fast initially (1s) so newly-pinged riders get picked up immediately,
                # then back off gently to avoid busy loops.
                backoff_sec = 1 if attempts <= 5 else min(15, 2 ** min(4, attempts - 5))
                await conn.execute(
                    """
                    UPDATE orders
                    SET dispatch_status = 'RETRYING',
                        dispatch_attempts = $2,
                        surge_multiplier = $3,
                        next_dispatch_at = NOW() + make_interval(secs => $4),
                        last_dispatch_error = 'NO_RIDER_AVAILABLE',
                        delay_reason = 'NO_RIDER_AVAILABLE',
                        updated_at = NOW()
                    WHERE id = $1 AND status = 'READY' AND rider_id IS NULL
                    """,
                    order_id,
                    attempts,
                    surge,
                    backoff_sec,
                )
                return None

            chosen_rider_id = UUID(candidate["rider_id"])
            try:
                async with conn.transaction():
                    # Lock order to prevent concurrent offer creation.
                    locked = await conn.fetchrow(
                        "SELECT id, status, rider_id, dispatch_attempts FROM orders WHERE id = $1 FOR UPDATE",
                        order_id,
                    )
                    if locked is None or locked["status"] != "READY" or locked["rider_id"] is not None:
                        return None
                    attempt_no = int(locked["dispatch_attempts"]) + 1
                    offer_row = await conn.fetchrow(
                        """
                        INSERT INTO order_offers (
                            order_id, rider_id, status, attempt_no,
                            distance_km, surge_multiplier, is_batched, expires_at
                        )
                        VALUES (
                            $1, $2, 'PENDING', $3,
                            $4, $5, $6, NOW() + make_interval(secs => $7)
                        )
                        RETURNING id, expires_at
                        """,
                        order_id,
                        chosen_rider_id,
                        attempt_no,
                        candidate["distance_km"],
                        surge,
                        candidate["is_batched"],
                        self.settings.offer_timeout_seconds,
                    )
                    await conn.execute(
                        """
                        UPDATE orders
                        SET dispatch_status = 'OFFERING',
                            dispatch_attempts = $2,
                            surge_multiplier = $3,
                            last_dispatch_error = NULL,
                            updated_at = NOW()
                        WHERE id = $1
                        """,
                        order_id,
                        attempt_no,
                        surge,
                    )
            except asyncpg.UniqueViolationError:
                # Another worker created an active offer first — safe no-op!
                return None

        await publish_tracking_event(
            redis_client,
            str(order_id),
            "dispatch.offered",
            {
                "offer_id": str(offer_row["id"]),
                "distance_km": candidate["distance_km"],
                "attempt_no": attempt_no,
                "surge_multiplier": surge,
                "surge_cell": cell,
                "is_batched": candidate["is_batched"],
                "expires_at": offer_row["expires_at"].isoformat(),
            },
        )
        return {
            "offer_id": str(offer_row["id"]),
            "order_id": str(order_id),
            "rider_id": str(chosen_rider_id),
            "distance_km": candidate["distance_km"],
            "surge_multiplier": surge,
            "is_batched": candidate["is_batched"],
        }

    async def _find_best_rider(
        self,
        *,
        conn: asyncpg.Connection,
        redis_client: aioredis.Redis,
        rest_lat: float,
        rest_lng: float,
        delivery_lat: float,
        delivery_lng: float,
        excluded_ids: set[str],
    ) -> dict[str, object] | None:
        """Search expanding radii in Redis GEO, filter alive riders, score capacity + batching."""
        total_alive_free = 0

        for radius_km in self.settings.dispatch_radii_km:
            raw_results = await redis_client.geosearch(
                RIDERS_GEO_KEY,
                longitude=rest_lng,
                latitude=rest_lat,
                radius=radius_km,
                unit="km",
                sort="ASC",
                withdist=True,
                withcoord=True,
                count=100,
            )
            if not raw_results:
                continue

            # Pipeline alive TTL checks (excludes riders silent for >60s).
            candidate_ids = [item[0] for item in raw_results]
            pipe = redis_client.pipeline(transaction=False)
            for rid in candidate_ids:
                pipe.exists(rider_alive_key(rid))
            alive_flags = await pipe.execute()

            dist_map: dict[str, float] = {}
            coord_map: dict[str, tuple[float, float]] = {}
            alive_uuids: list[UUID] = []

            for item, is_alive in zip(raw_results, alive_flags, strict=False):
                rid_str, dist, coords = item[0], float(item[1]), item[2]
                if not is_alive:
                    continue
                if rid_str in excluded_ids:
                    continue
                try:
                    alive_uuids.append(UUID(rid_str))
                except ValueError:
                    continue
                dist_map[rid_str] = dist
                coord_map[rid_str] = (float(coords[1]), float(coords[0]))  # (lat, lng)

            if not alive_uuids:
                continue

            rider_rows = await conn.fetch(
                """
                SELECT r.id, r.capacity, r.active_orders_count,
                       (
                           SELECT COUNT(*) FROM order_offers f
                           WHERE f.rider_id = r.id
                             AND f.status = 'PENDING'
                             AND f.expires_at > NOW()
                       ) AS pending_offers
                FROM riders r
                WHERE r.id = ANY($1::uuid[])
                  AND r.active_orders_count < r.capacity
                """,
                alive_uuids,
            )
            if not rider_rows:
                continue

            total_alive_free = len(rider_rows)

            # Evaluate candidate score: prefer idle nearest rider; allow 2-order batching if
            # existing-order detour stays within batch_max_detour_km.
            scored: list[tuple[float, dict[str, object]]] = []
            for rrow in rider_rows:
                rid_str = str(rrow["id"])
                pending = int(rrow["pending_offers"] or 0)
                if pending >= self.settings.max_pending_offers_per_rider:
                    continue
                dist_km = dist_map[rid_str]
                active_count = int(rrow["active_orders_count"])
                is_batched = False
                penalty = pending * 0.4  # Light fairness spread across nearby idle riders.

                if active_count > 0:
                    r_lat, r_lng = coord_map[rid_str]
                    existing_order = await conn.fetchrow(
                        """
                        SELECT o.status, o.delivery_lat, o.delivery_lng,
                               rest.lat AS rest_lat, rest.lng AS rest_lng
                        FROM orders o
                        JOIN restaurants rest ON rest.id = o.restaurant_id
                        WHERE o.rider_id = $1 AND o.status IN ('READY', 'PICKED_UP')
                        ORDER BY o.assigned_at ASC
                        LIMIT 1
                        """,
                        rrow["id"],
                    )
                    if existing_order is not None:
                        detour = batch_detour_km(
                            rider_lat=r_lat,
                            rider_lng=r_lng,
                            existing_dropoff_lat=float(existing_order["delivery_lat"]),
                            existing_dropoff_lng=float(existing_order["delivery_lng"]),
                            new_pickup_lat=rest_lat,
                            new_pickup_lng=rest_lng,
                            new_dropoff_lat=delivery_lat,
                            new_dropoff_lng=delivery_lng,
                            existing_picked_up=(str(existing_order["status"]) == "PICKED_UP"),
                            existing_pickup_lat=float(existing_order["rest_lat"]),
                            existing_pickup_lng=float(existing_order["rest_lng"]),
                        )
                        if detour > self.settings.batch_max_detour_km:
                            continue
                        is_batched = True
                        # Slight preference for free riders unless batched rider is substantially closer.
                        penalty += 0.75 + detour * 0.3

                score = dist_km + penalty
                scored.append(
                    (
                        score,
                        {
                            "rider_id": rid_str,
                            "distance_km": round(dist_km, 3),
                            "is_batched": is_batched,
                            "alive_free_count": total_alive_free,
                        },
                    )
                )

            if scored:
                scored.sort(key=lambda pair: pair[0])
                return scored[0][1]

        return None

    async def flush_location_history(self, batch_size: int = 200) -> int:
        """Batch-flush buffered Redis GPS pings to Postgres (never sync per 5s ping)."""
        client = self.redis_mgr.client
        entries = await client.xrange(LOCATION_FLUSH_STREAM, count=batch_size)
        if not entries:
            return 0

        history_rows: list[tuple[UUID, float, float, float | None, datetime]] = []
        latest_per_rider: dict[UUID, tuple[float, float, float | None, datetime]] = {}
        entry_ids: list[str] = []

        for entry_id, data in entries:
            entry_ids.append(entry_id)
            try:
                rid = UUID(data["rider_id"])
                lat = float(data["lat"])
                lng = float(data["lng"])
                speed = float(data["speed_kmh"]) if data.get("speed_kmh") else None
                rec_at = datetime.fromisoformat(data["recorded_at"])
            except Exception:
                continue
            history_rows.append((rid, lat, lng, speed, rec_at))
            latest_per_rider[rid] = (lat, lng, speed, rec_at)

        if history_rows:
            async with self.db.pool.acquire() as conn:
                async with conn.transaction():
                    await conn.executemany(
                        """
                        INSERT INTO rider_location_history (rider_id, lat, lng, speed_kmh, recorded_at)
                        VALUES ($1, $2, $3, $4, $5)
                        """,
                        history_rows,
                    )
                    update_rows = [
                        (rid, lat, lng, speed, rec_at)
                        for rid, (lat, lng, speed, rec_at) in latest_per_rider.items()
                    ]
                    await conn.executemany(
                        """
                        UPDATE riders
                        SET last_lat = $2, last_lng = $3, last_speed_kmh = $4, last_seen_at = $5
                        WHERE id = $1
                        """,
                        update_rows,
                    )

        await client.xdel(LOCATION_FLUSH_STREAM, *entry_ids)
        return len(history_rows)

    async def prune_offline_riders_from_geo(self) -> int:
        """Remove riders from GEO set whose 60s alive TTL key has expired."""
        client = self.redis_mgr.client
        members = await client.zrange(RIDERS_GEO_KEY, 0, -1)
        if not members:
            return 0
        pipe = client.pipeline(transaction=False)
        for rid in members:
            pipe.exists(rider_alive_key(rid))
        alive_flags = await pipe.execute()
        dead = [rid for rid, alive in zip(members, alive_flags, strict=False) if not alive]
        if dead:
            await client.zrem(RIDERS_GEO_KEY, *dead)
        return len(dead)
