"""G2 — Load & concurrency simulator: 100 moving riders + 200 (or 300) orders.

Usage:
    python scripts/simulate.py --base-url http://localhost:8000 --riders 100 --orders 200
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import statistics
import time
import uuid

import httpx


def sign_webhook(secret: str, raw_body: bytes) -> str:
    ts = int(time.time())
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


async def run_simulation(
    base_url: str,
    num_riders: int,
    num_orders: int,
    num_restaurants: int,
    rider_capacity: int,
    webhook_secret: str,
    duration_hint_s: float,
) -> None:
    base_lat, base_lng = 12.9716, 77.5946
    limits = httpx.Limits(max_connections=150, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=30.0, limits=limits) as client:
        print(
            f"Creating actors: riders={num_riders}, restaurants={num_restaurants}, customers={num_orders}..."
        )
        actors_res = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": min(num_orders, 50),
                "near": {"lat": base_lat, "lng": base_lng},
                "rider_capacity": rider_capacity,
            },
        )
        actors_res.raise_for_status()
        actors = actors_res.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        rider_positions = {
            r["id"]: [
                base_lat + random.uniform(-0.025, 0.025),
                base_lng + random.uniform(-0.025, 0.025),
            ]
            for r in riders
        }

        stop_event = asyncio.Event()
        assignments: dict[str, set[str]] = {}  # order_id -> set(rider_id)
        rider_active_count: dict[str, int] = {r["id"]: 0 for r in riders}
        max_seen_load: dict[str, int] = {r["id"]: 0 for r in riders}
        order_ready_at: dict[str, float] = {}
        dispatch_latencies_ms: list[float] = []
        completed_orders = 0
        lock = asyncio.Lock()

        async def rider_loop(rider: dict) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            active_orders: list[tuple[str, float]] = []
            while not stop_event.is_set():
                # Random-walk GPS ping every ~5s
                pos = rider_positions[rid]
                pos[0] += random.uniform(-0.0005, 0.0005)
                pos[1] += random.uniform(-0.0005, 0.0005)
                try:
                    await client.post(
                        f"/api/riders/{rid}/location",
                        json={"lat": pos[0], "lng": pos[1], "speed_kmh": random.uniform(18, 35)},
                        headers=headers,
                    )
                    off_res = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if off_res.status_code == 200:
                        for offer in off_res.json().get("offers", []):
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 200:
                                oid = offer["order_id"]
                                active_orders.append((oid, time.monotonic()))
                                async with lock:
                                    assignments.setdefault(oid, set()).add(rid)
                                    rider_active_count[rid] += 1
                                    max_seen_load[rid] = max(max_seen_load[rid], rider_active_count[rid])
                                    if oid in order_ready_at:
                                        dispatch_latencies_ms.append(
                                            (time.monotonic() - order_ready_at[oid]) * 1000.0
                                        )
                    # Progress accepted orders quickly to simulate turnover.
                    remaining: list[tuple[str, float]] = []
                    for oid, started in active_orders:
                        age = time.monotonic() - started
                        if age > 2.0 and age < 4.0:
                            await client.post(
                                f"/api/orders/{oid}/status",
                                json={"status": "PICKED_UP"},
                                headers=headers,
                            )
                            remaining.append((oid, started))
                        elif age >= 4.0:
                            dres = await client.post(
                                f"/api/orders/{oid}/status",
                                json={"status": "DELIVERED"},
                                headers=headers,
                            )
                            if dres.status_code == 200:
                                nonlocal completed_orders
                                async with lock:
                                    completed_orders += 1
                                    rider_active_count[rid] = max(0, rider_active_count[rid] - 1)
                            else:
                                remaining.append((oid, started))
                        else:
                            remaining.append((oid, started))
                    active_orders = remaining
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(2.5 + random.uniform(0, 1.0))

        # Start all moving riders (first ping registers them online).
        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        await asyncio.sleep(2.0)

        print(f"Submitting {num_orders} orders over ~{duration_hint_s:.0f}s...")
        sem = asyncio.Semaphore(20)
        spacing = max(0.01, duration_hint_s / max(1, num_orders))

        async def create_and_ready_order(idx: int) -> None:
            async with sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                cust_h = {"Authorization": f"Bearer {cust['token']}"}
                rest_h = {"Authorization": f"Bearer {rest['token']}"}
                res = await client.post(
                    "/api/orders",
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": f"Dish {idx}", "quantity": 1, "unit_price": 199.0}],
                        "delivery_location": {
                            "lat": base_lat + random.uniform(-0.02, 0.02),
                            "lng": base_lng + random.uniform(-0.02, 0.02),
                        },
                    },
                    headers={**cust_h, "Idempotency-Key": f"sim-{uuid.uuid4().hex}"},
                )
                res.raise_for_status()
                order = res.json()
                oid = order["id"]
                wh_body = json.dumps(
                    {
                        "id": f"sim_evt_{uuid.uuid4().hex}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": order["total"]},
                    },
                    separators=(",", ":"),
                ).encode()
                await client.post(
                    "/api/payments/webhook",
                    content=wh_body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Signature": sign_webhook(webhook_secret, wh_body),
                    },
                )
                order_ready_at[oid] = time.monotonic()
                await client.post(f"/api/orders/{oid}/status", json={"status": "READY"}, headers=rest_h)

        t_start = time.monotonic()
        order_tasks = []
        for i in range(num_orders):
            order_tasks.append(asyncio.create_task(create_and_ready_order(i)))
            await asyncio.sleep(spacing)
        await asyncio.gather(*order_tasks)

        # Give riders time to finish remaining deliveries.
        deadline = time.monotonic() + 60.0
        while completed_orders < num_orders and time.monotonic() < deadline:
            await asyncio.sleep(1.5)

        stop_event.set()
        for t in rider_tasks:
            t.cancel()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        elapsed = time.monotonic() - t_start
        double_assigned = {oid: rids for oid, rids in assignments.items() if len(rids) > 1}
        over_capacity = {rid: load for rid, load in max_seen_load.items() if load > rider_capacity}

        print("\n=== Tomato Live Simulation Summary ===")
        print(f"Elapsed:            {elapsed:.1f}s")
        print(f"Orders placed:      {num_orders}")
        print(f"Orders assigned:    {len(assignments)}")
        print(f"Orders delivered:   {completed_orders}")
        print(f"Double assignments: {len(double_assigned)}")
        print(f"Over-capacity hits: {len(over_capacity)}")
        if dispatch_latencies_ms:
            sorted_lat = sorted(dispatch_latencies_ms)
            p50 = statistics.median(sorted_lat)
            p95 = sorted_lat[int(len(sorted_lat) * 0.95) - 1]
            print(f"Assign latency p50: {p50:.0f} ms | p95: {p95:.0f} ms")

        if double_assigned or over_capacity:
            raise SystemExit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--duration", type=float, default=30.0)
    args = parser.parse_args()
    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_riders=args.riders,
            num_orders=args.orders,
            num_restaurants=args.restaurants,
            rider_capacity=args.rider_capacity,
            webhook_secret=args.webhook_secret,
            duration_hint_s=args.duration,
        )
    )


if __name__ == "__main__":
    main()
