"""Integration tests (G1): state machine, idempotency, webhooks, dispatch races, SSE, AI support.

Run against live Postgres + Redis (e.g. `docker compose up -d postgres redis`):
    RUN_INTEGRATION_TESTS=1 pytest tests/test_integration.py -v
"""

import asyncio
import json
import os
import time
import uuid

import pytest
from httpx import ASGITransport, AsyncClient

from app.common.security import compute_webhook_signature
from app.config import Settings
from app.main import create_app

RUN_INTEGRATION = os.getenv("RUN_INTEGRATION_TESTS") == "1"
pytestmark = pytest.mark.skipif(
    not RUN_INTEGRATION,
    reason="Set RUN_INTEGRATION_TESTS=1 with running Postgres and Redis to execute integration tests",
)

WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def _signed_webhook(order_id: str, amount: float, event_id: str | None = None, ts: int | None = None):
    eid = event_id or f"evt_{uuid.uuid4().hex}"
    body = json.dumps(
        {
            "id": eid,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": amount},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    t = int(time.time()) if ts is None else ts
    sig = compute_webhook_signature(WEBHOOK_SECRET, t, body)
    return body, {"Content-Type": "application/json", "X-Signature": f"t={t},v1={sig}"}


@pytest.fixture
async def live_app():
    settings = Settings(
        app_env="test",
        enable_eval_hooks=True,
        enable_worker=True,
        payment_webhook_secret=WEBHOOK_SECRET,
        offer_timeout_seconds=3,
        sweep_interval_seconds=0.3,
        outbox_poll_interval_seconds=0.1,
        rate_limit_enabled=False,
        database_url=os.getenv("TEST_DATABASE_URL", "postgresql://tomato:tomato@localhost:5432/tomato_live"),
        redis_url=os.getenv("TEST_REDIS_URL", "redis://localhost:6379/0"),
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
async def client(live_app):
    transport = ASGITransport(app=live_app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


async def test_eval_actors_order_idempotency_and_payment_webhook(client: AsyncClient) -> None:
    res = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert res.status_code == 201
    actors = res.json()
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    cust_headers = {"Authorization": f"Bearer {customer['token']}"}
    rest_headers = {"Authorization": f"Bearer {restaurant['token']}"}

    idem = f"idem-{uuid.uuid4().hex}"
    order_payload = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Masala Dosa", "quantity": 2, "unit_price": 125.0}],
        "delivery_location": {"lat": 12.9816, "lng": 77.6046},
    }

    # Concurrent duplicate creation with same Idempotency-Key must produce exact 1 order.
    responses = await asyncio.gather(
        *[
            client.post(
                "/api/orders",
                json=order_payload,
                headers={**cust_headers, "Idempotency-Key": idem},
            )
            for _ in range(8)
        ]
    )
    assert all(r.status_code in (200, 201) for r in responses)
    order_ids = {r.json()["id"] for r in responses}
    assert len(order_ids) == 1
    order = responses[0].json()
    order_id = order["id"]
    assert order["status"] == "PLACED"
    assert order["total"] == 250.0

    # Same key with different payload -> 409 conflict.
    diff_res = await client.post(
        "/api/orders",
        json={**order_payload, "items": [{"name": "Idli", "quantity": 1, "unit_price": 50.0}]},
        headers={**cust_headers, "Idempotency-Key": idem},
    )
    assert diff_res.status_code == 409

    # Illegal transition before payment (PLACED -> ACCEPTED) must fail.
    pre_pay = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers=rest_headers,
    )
    assert pre_pay.status_code == 409
    assert pre_pay.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Illegal jump (PLACED -> READY) must fail.
    jump_res = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers=rest_headers,
    )
    assert jump_res.status_code == 409

    # Forged webhook must fail.
    raw, _ = _signed_webhook(order_id, 250.0)
    forged = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": f"t={int(time.time())},v1=deadbeef"},
    )
    assert forged.status_code == 401

    # Replayed old webhook timestamp must fail.
    old_raw, old_hdrs = _signed_webhook(order_id, 250.0, ts=int(time.time()) - 600)
    stale = await client.post("/api/payments/webhook", content=old_raw, headers=old_hdrs)
    assert stale.status_code == 401

    # Wrong amount must fail.
    bad_amt_raw, bad_amt_hdrs = _signed_webhook(order_id, 10.0)
    bad_amt = await client.post("/api/payments/webhook", content=bad_amt_raw, headers=bad_amt_hdrs)
    assert bad_amt.status_code == 400

    # Valid webhook succeeds and transitions order to ACCEPTED.
    eid = f"evt_{uuid.uuid4().hex}"
    ok_raw, ok_hdrs = _signed_webhook(order_id, 250.0, event_id=eid)
    ok_res = await client.post("/api/payments/webhook", content=ok_raw, headers=ok_hdrs)
    assert ok_res.status_code == 200
    assert ok_res.json()["order_status"] == "ACCEPTED"

    # Duplicate event ID replay is idempotent (no double effect).
    replay = await client.post("/api/payments/webhook", content=ok_raw, headers=ok_hdrs)
    assert replay.status_code == 200
    assert replay.json()["replayed"] is True

    # Restaurant marks ACCEPTED idempotently still works, then READY.
    check = await client.get(f"/api/orders/{order_id}", headers=cust_headers)
    assert check.json()["status"] == "ACCEPTED"

    # AI support answers grounded from real order data.
    sup = await client.post(
        "/api/support/ask",
        json={"order_id": order_id, "question": "Where is my order?"},
        headers=cust_headers,
    )
    assert sup.status_code == 200
    sup_json = sup.json()
    assert sup_json["grounded"] is True
    assert "ACCEPTED" in sup_json["answer"]
    assert len(sup_json["tool_calls"]) >= 1


async def test_dispatch_race_zero_double_assign_and_timeout_reoffer(client: AsyncClient) -> None:
    res = await client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 1,
        },
    )
    actors = res.json()
    r1, r2 = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    cust_h = {"Authorization": f"Bearer {cust['token']}"}
    rest_h = {"Authorization": f"Bearer {rest['token']}"}
    r1_h = {"Authorization": f"Bearer {r1['token']}"}
    r2_h = {"Authorization": f"Bearer {r2['token']}"}

    # Rider 1 is closer (20m away), Rider 2 is farther (500m away).
    await client.post(
        f"/api/riders/{r1['id']}/location",
        json={"lat": 12.9718, "lng": 77.5946},
        headers=r1_h,
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        json={"lat": 12.9760, "lng": 77.5946},
        headers=r2_h,
    )

    # Create, pay, mark READY.
    create_res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Paneer Roll", "quantity": 1, "unit_price": 180.0}],
            "delivery_location": {"lat": 12.9800, "lng": 77.6000},
        },
        headers={**cust_h, "Idempotency-Key": uuid.uuid4().hex},
    )
    order_id = create_res.json()["id"]
    raw, hdrs = _signed_webhook(order_id, 180.0)
    await client.post("/api/payments/webhook", content=raw, headers=hdrs)
    await client.post(f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=rest_h)

    # Wait briefly for async dispatch worker to offer to nearest rider (r1).
    offer_id = None
    for _ in range(30):
        off_res = await client.get(f"/api/riders/{r1['id']}/offers", headers=r1_h)
        offers = [o for o in off_res.json()["offers"] if o["order_id"] == order_id]
        if offers:
            offer_id = offers[0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert offer_id is not None

    # Let r1's offer expire (offer_timeout_seconds=3 in fixture) -> moves to r2!
    await asyncio.sleep(3.8)
    late_accept = await client.post(f"/api/riders/{r1['id']}/offers/{offer_id}/accept", headers=r1_h)
    assert late_accept.status_code in (409, 410)

    r2_offer_id = None
    for _ in range(30):
        off_res2 = await client.get(f"/api/riders/{r2['id']}/offers", headers=r2_h)
        offers2 = [o for o in off_res2.json()["offers"] if o["order_id"] == order_id]
        if offers2:
            r2_offer_id = offers2[0]["offer_id"]
            break
        await asyncio.sleep(0.1)
    assert r2_offer_id is not None

    # Fire 15 concurrent accepts for r2_offer_id -> exact 1 succeeds.
    burst = await asyncio.gather(
        *[client.post(f"/api/riders/{r2['id']}/offers/{r2_offer_id}/accept", headers=r2_h) for _ in range(15)]
    )
    successes = [r for r in burst if r.status_code == 200]
    assert len(successes) == 1

    # Complete order lifecycle: PICKED_UP -> DELIVERED.
    assert (
        await client.post(f"/api/orders/{order_id}/status", json={"status": "PICKED_UP"}, headers=r2_h)
    ).status_code == 200
    assert (
        await client.post(f"/api/orders/{order_id}/status", json={"status": "DELIVERED"}, headers=r2_h)
    ).status_code == 200
