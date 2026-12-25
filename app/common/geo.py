import math

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def grid_cell_key(lat: float, lng: float, precision: int = 2) -> str:
    """Coarse ~1.1 km spatial cell identifier (precision=2) for surge computation."""
    return f"{round(lat, precision):.2f}:{round(lng, precision):.2f}"


def compute_eta_seconds(
    *,
    order_status: str,
    rider_lat: float | None,
    rider_lng: float | None,
    restaurant_lat: float,
    restaurant_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    speed_kmh: float | None = None,
    default_speed_kmh: float = 25.0,
    road_factor: float = 1.3,
    remaining_prep_seconds: int = 0,
) -> tuple[int | None, float | None]:
    """Compute realistic ETA (seconds) and remaining road distance (km)."""
    if order_status in ("DELIVERED", "CANCELLED"):
        return 0, 0.0

    # Clamp noisy GPS speeds to realistic urban delivery range (10-45 km/h).
    effective_speed = default_speed_kmh
    if speed_kmh is not None and speed_kmh >= 3.0:
        effective_speed = max(10.0, min(45.0, speed_kmh))

    last_mile_km = haversine_km(restaurant_lat, restaurant_lng, delivery_lat, delivery_lng)

    if order_status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            direct_km = haversine_km(rider_lat, rider_lng, delivery_lat, delivery_lng)
        else:
            direct_km = last_mile_km
        road_km = direct_km * road_factor
        travel_sec = (road_km / effective_speed) * 3600.0
        return max(30, int(round(travel_sec))), round(road_km, 3)

    if rider_lat is not None and rider_lng is not None:
        pickup_km = haversine_km(rider_lat, rider_lng, restaurant_lat, restaurant_lng)
        total_road_km = (pickup_km + last_mile_km) * road_factor
        travel_sec = (total_road_km / effective_speed) * 3600.0
        prep_sec = max(0, remaining_prep_seconds) if order_status in ("PLACED", "ACCEPTED") else 0
        return max(60, int(round(travel_sec + prep_sec))), round(total_road_km, 3)

    # No rider yet: estimate prep + last-mile delivery.
    road_km = last_mile_km * road_factor
    travel_sec = (road_km / effective_speed) * 3600.0
    prep_sec = max(0, remaining_prep_seconds) if order_status in ("PLACED", "ACCEPTED") else 120
    return max(90, int(round(travel_sec + prep_sec))), round(road_km, 3)


def batch_detour_km(
    *,
    rider_lat: float,
    rider_lng: float,
    existing_dropoff_lat: float,
    existing_dropoff_lng: float,
    new_pickup_lat: float,
    new_pickup_lng: float,
    new_dropoff_lat: float,
    new_dropoff_lng: float,
    existing_picked_up: bool,
    existing_pickup_lat: float | None = None,
    existing_pickup_lng: float | None = None,
) -> float:
    """Estimate extra route distance incurred by batching a second order onto an active rider."""
    # Baseline: rider finishes existing order directly.
    if existing_picked_up or existing_pickup_lat is None or existing_pickup_lng is None:
        baseline = haversine_km(rider_lat, rider_lng, existing_dropoff_lat, existing_dropoff_lng)
        leg_a = (
            haversine_km(rider_lat, rider_lng, new_pickup_lat, new_pickup_lng)
            + haversine_km(new_pickup_lat, new_pickup_lng, new_dropoff_lat, new_dropoff_lng)
            + haversine_km(new_dropoff_lat, new_dropoff_lng, existing_dropoff_lat, existing_dropoff_lng)
        )
        leg_b = haversine_km(rider_lat, rider_lng, new_pickup_lat, new_pickup_lng) + haversine_km(
            new_pickup_lat, new_pickup_lng, existing_dropoff_lat, existing_dropoff_lng
        )
        best_existing_leg = min(leg_a, leg_b)
    else:
        baseline = haversine_km(
            rider_lat, rider_lng, existing_pickup_lat, existing_pickup_lng
        ) + haversine_km(existing_pickup_lat, existing_pickup_lng, existing_dropoff_lat, existing_dropoff_lng)
        r_to_new = haversine_km(rider_lat, rider_lng, new_pickup_lat, new_pickup_lng)
        r_to_old = haversine_km(rider_lat, rider_lng, existing_pickup_lat, existing_pickup_lng)
        between_pickups = haversine_km(
            new_pickup_lat, new_pickup_lng, existing_pickup_lat, existing_pickup_lng
        )
        old_to_old_drop = haversine_km(
            existing_pickup_lat, existing_pickup_lng, existing_dropoff_lat, existing_dropoff_lng
        )
        new_to_new_drop = haversine_km(new_pickup_lat, new_pickup_lng, new_dropoff_lat, new_dropoff_lng)
        old_to_new_drop = haversine_km(
            existing_pickup_lat, existing_pickup_lng, new_dropoff_lat, new_dropoff_lng
        )
        new_to_old_drop = haversine_km(
            new_pickup_lat, new_pickup_lng, existing_dropoff_lat, existing_dropoff_lng
        )
        new_drop_to_old_drop = haversine_km(
            new_dropoff_lat, new_dropoff_lng, existing_dropoff_lat, existing_dropoff_lng
        )
        best_existing_leg = min(
            r_to_new + between_pickups + old_to_new_drop + new_drop_to_old_drop,
            r_to_new + between_pickups + old_to_old_drop,
            r_to_old + between_pickups + new_to_new_drop + new_drop_to_old_drop,
            r_to_old + between_pickups + new_to_old_drop,
        )
    # Extra distance added to the existing order's route (protects first customer's SLA).
    return max(0.0, best_existing_leg - baseline)


def compute_surge_multiplier(unassigned_orders: int, free_online_riders: int) -> float:
    """Simple demand/supply surge multiplier capped between 1.0x and 2.0x."""
    if unassigned_orders <= 0:
        return 1.0
    if free_online_riders <= 0:
        return 2.0
    ratio = unassigned_orders / free_online_riders
    if ratio <= 1.0:
        return 1.0
    # Smooth linear ramp from 1.0x at ratio=1.0 to 2.0x at ratio>=3.0.
    return round(min(2.0, 1.0 + 0.5 * (ratio - 1.0)), 2)
