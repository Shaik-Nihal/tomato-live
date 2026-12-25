"""Unit tests covering security, HMAC verification, geo/ETA/batching/surge, and state rules."""

import time

from app.common.geo import (
    batch_detour_km,
    compute_eta_seconds,
    compute_surge_multiplier,
    grid_cell_key,
    haversine_km,
)
from app.common.security import (
    compute_webhook_signature,
    create_access_token,
    decode_access_token,
    hash_password,
    verify_password,
    verify_webhook_signature,
)
from app.config import Settings
from app.modules.orders.service import ALLOWED_TRANSITIONS, compute_request_hash, compute_total_cents


def test_password_hash_and_verify() -> None:
    pw = "SuperSecret#123"
    hashed = hash_password(pw)
    assert hashed != pw
    assert verify_password(pw, hashed) is True
    assert verify_password("WrongPassword", hashed) is False


def test_jwt_round_trip() -> None:
    settings = Settings(jwt_secret="x" * 40)
    token = create_access_token(
        settings,
        user_id="11111111-1111-1111-1111-111111111111",
        actor_id="22222222-2222-2222-2222-222222222222",
        role="rider",
        email="rider@example.com",
    )
    actor = decode_access_token(settings, token)
    assert actor.user_id == "11111111-1111-1111-1111-111111111111"
    assert actor.actor_id == "22222222-2222-2222-2222-222222222222"
    assert actor.role == "rider"
    assert actor.email == "rider@example.com"


def test_webhook_signature_valid_forged_and_replayed() -> None:
    secret = "whsec_aiopen_r2_test"
    raw = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"abc","amount":250}}'
    now = 1_760_000_000
    sig = compute_webhook_signature(secret, now, raw)
    header = f"t={now},v1={sig}"

    ok, _ = verify_webhook_signature(
        secret=secret, header_value=header, raw_body=raw, tolerance_seconds=300, now_seconds=now + 10
    )
    assert ok is True

    # Modified body bytes (even whitespace) must fail.
    tampered_raw = b'{"id":"evt_1", "type":"payment.succeeded","data":{"order_id":"abc","amount":250}}'
    ok, reason = verify_webhook_signature(
        secret=secret,
        header_value=header,
        raw_body=tampered_raw,
        tolerance_seconds=300,
        now_seconds=now + 10,
    )
    assert ok is False
    assert "verification failed" in reason.lower()

    # Wrong secret must fail.
    bad_sig = compute_webhook_signature("wrong_secret", now, raw)
    ok, _ = verify_webhook_signature(
        secret=secret,
        header_value=f"t={now},v1={bad_sig}",
        raw_body=raw,
        tolerance_seconds=300,
        now_seconds=now,
    )
    assert ok is False

    # Replayed old timestamp must fail.
    ok, reason = verify_webhook_signature(
        secret=secret,
        header_value=header,
        raw_body=raw,
        tolerance_seconds=300,
        now_seconds=now + 301,
    )
    assert ok is False
    assert "tolerance" in reason.lower()

    # Missing/malformed headers must fail.
    assert verify_webhook_signature(secret=secret, header_value=None, raw_body=raw)[0] is False
    assert verify_webhook_signature(secret=secret, header_value="v1=deadbeef", raw_body=raw)[0] is False

    # Current clock test.
    cur = int(time.time())
    cur_header = f"t={cur},v1={compute_webhook_signature(secret, cur, raw)}"
    assert verify_webhook_signature(secret=secret, header_value=cur_header, raw_body=raw)[0] is True


def test_total_cents_decimal_accuracy() -> None:
    # Classic float trap: 0.1 + 0.2 = 0.30000000000000004
    items = [
        {"name": "A", "quantity": 1, "unit_price": 0.1},
        {"name": "B", "quantity": 1, "unit_price": 0.2},
    ]
    assert compute_total_cents(items) == 30

    items2 = [{"name": "Biryani", "quantity": 2, "unit_price": 199.5}]
    assert compute_total_cents(items2) == 39900


def test_request_hash_is_canonical() -> None:
    h1 = compute_request_hash({"a": 1, "b": 2})
    h2 = compute_request_hash({"b": 2, "a": 1})
    h3 = compute_request_hash({"a": 1, "b": 3})
    assert h1 == h2
    assert h1 != h3


def test_state_machine_terminal_and_illegal_transitions() -> None:
    assert ALLOWED_TRANSITIONS["DELIVERED"] == {}
    assert ALLOWED_TRANSITIONS["CANCELLED"] == {}
    assert "READY" not in ALLOWED_TRANSITIONS["PLACED"]
    assert "DELIVERED" not in ALLOWED_TRANSITIONS["PLACED"]
    assert "PICKED_UP" not in ALLOWED_TRANSITIONS["ACCEPTED"]
    assert "ACCEPTED" in ALLOWED_TRANSITIONS["PLACED"]
    assert "READY" in ALLOWED_TRANSITIONS["ACCEPTED"]
    assert "PICKED_UP" in ALLOWED_TRANSITIONS["READY"]
    assert "DELIVERED" in ALLOWED_TRANSITIONS["PICKED_UP"]


def test_geo_eta_and_surge_math() -> None:
    # Indiranagar to MG Road in Bengaluru ~ 4-5 km
    d = haversine_km(12.9784, 77.6408, 12.9756, 77.6066)
    assert 3.0 < d < 5.0

    eta_ready, dist_ready = compute_eta_seconds(
        order_status="READY",
        rider_lat=12.9790,
        rider_lng=77.6420,
        restaurant_lat=12.9784,
        restaurant_lng=77.6408,
        delivery_lat=12.9756,
        delivery_lng=77.6066,
    )
    eta_picked, dist_picked = compute_eta_seconds(
        order_status="PICKED_UP",
        rider_lat=12.9770,
        rider_lng=77.6200,
        restaurant_lat=12.9784,
        restaurant_lng=77.6408,
        delivery_lat=12.9756,
        delivery_lng=77.6066,
    )
    assert eta_ready is not None and eta_picked is not None
    assert dist_ready is not None and dist_picked is not None
    assert eta_picked < eta_ready
    assert dist_picked < dist_ready

    eta_done, dist_done = compute_eta_seconds(
        order_status="DELIVERED",
        rider_lat=12.9756,
        rider_lng=77.6066,
        restaurant_lat=12.9784,
        restaurant_lng=77.6408,
        delivery_lat=12.9756,
        delivery_lng=77.6066,
    )
    assert (eta_done, dist_done) == (0, 0.0)

    assert grid_cell_key(12.9716, 77.5946) == "12.97:77.59"
    assert compute_surge_multiplier(0, 5) == 1.0
    assert compute_surge_multiplier(5, 5) == 1.0
    assert compute_surge_multiplier(10, 5) == 1.5
    assert compute_surge_multiplier(20, 5) == 2.0
    assert compute_surge_multiplier(3, 0) == 2.0


def test_batch_detour_small_on_same_corridor() -> None:
    same_route_detour = batch_detour_km(
        rider_lat=12.9716,
        rider_lng=77.5946,
        existing_dropoff_lat=12.9900,
        existing_dropoff_lng=77.5946,
        new_pickup_lat=12.9720,
        new_pickup_lng=77.5948,
        new_dropoff_lat=12.9850,
        new_dropoff_lng=77.5947,
        existing_picked_up=False,
        existing_pickup_lat=12.9718,
        existing_pickup_lng=77.5946,
    )
    opposite_detour = batch_detour_km(
        rider_lat=12.9716,
        rider_lng=77.5946,
        existing_dropoff_lat=12.9900,
        existing_dropoff_lng=77.5946,
        new_pickup_lat=12.9500,
        new_pickup_lng=77.5946,
        new_dropoff_lat=12.9300,
        new_dropoff_lng=77.5946,
        existing_picked_up=False,
        existing_pickup_lat=12.9718,
        existing_pickup_lng=77.5946,
    )
    assert same_route_detour < 1.0
    assert opposite_detour > 4.0

    # Same restaurant, same corridor -> near-zero detour.
    same_rest_detour = batch_detour_km(
        rider_lat=12.9716,
        rider_lng=77.5946,
        existing_dropoff_lat=12.9900,
        existing_dropoff_lng=77.5946,
        new_pickup_lat=12.9718,
        new_pickup_lng=77.5946,
        new_dropoff_lat=12.9820,
        new_dropoff_lng=77.5946,
        existing_picked_up=False,
        existing_pickup_lat=12.9718,
        existing_pickup_lng=77.5946,
    )
    assert same_rest_detour < 0.05


def test_database_url_normalization_for_render() -> None:
    s = Settings(database_url="postgres://user:pass@host:5432/db")
    assert s.database_url == "postgresql://user:pass@host:5432/db"
