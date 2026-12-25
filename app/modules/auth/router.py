import uuid
from typing import Literal

import asyncpg
from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, ConfigDict, EmailStr, Field

from app.common.deps import get_current_actor
from app.common.errors import AppError
from app.common.rate_limit import enforce_rate_limit
from app.common.security import AuthActor, create_access_token, hash_password, verify_password

router = APIRouter(tags=["auth"])


class RegisterRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    name: str = Field(min_length=1, max_length=120)
    # Public signup cannot self-assign admin role.
    role: Literal["customer", "restaurant", "rider"] = "customer"
    # Optional fields for restaurant/rider registration
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    restaurant_name: str | None = Field(default=None, min_length=1, max_length=120)
    capacity: int = Field(default=2, ge=1, le=20)


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    email: EmailStr
    password: str = Field(min_length=1, max_length=128)


class AuthResponse(BaseModel):
    id: str
    user_id: str
    email: str
    name: str
    role: str
    token: str


class GeoPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: GeoPoint
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRider(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRider]
    restaurants: list[EvalSimpleActor]
    customers: list[EvalSimpleActor]


@router.post("/api/auth/register", response_model=AuthResponse, status_code=201)
async def register_user(request: Request, body: RegisterRequest) -> AuthResponse:
    await enforce_rate_limit(request, bucket="auth_register", limit=30, window_seconds=60)
    db = request.app.state.db
    settings = request.app.state.settings

    if body.role == "restaurant" and (body.lat is None or body.lng is None):
        raise AppError(
            422,
            "MISSING_RESTAURANT_COORDS",
            "Restaurant registration requires lat and lng coordinates",
        )

    pw_hash = hash_password(body.password)
    try:
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                user_row = await conn.fetchrow(
                    """
                    INSERT INTO users (email, name, password_hash, role)
                    VALUES ($1, $2, $3, $4)
                    RETURNING id, email, name, role
                    """,
                    body.email.lower(),
                    body.name.strip(),
                    pw_hash,
                    body.role,
                )
                user_id = str(user_row["id"])
                actor_id = user_id

                if body.role == "rider":
                    rider_row = await conn.fetchrow(
                        """
                        INSERT INTO riders (user_id, name, capacity)
                        VALUES ($1, $2, $3)
                        RETURNING id
                        """,
                        user_row["id"],
                        body.name.strip(),
                        body.capacity,
                    )
                    actor_id = str(rider_row["id"])
                elif body.role == "restaurant":
                    rest_row = await conn.fetchrow(
                        """
                        INSERT INTO restaurants (owner_user_id, name, lat, lng, avg_prep_seconds)
                        VALUES ($1, $2, $3, $4, $5)
                        RETURNING id
                        """,
                        user_row["id"],
                        (body.restaurant_name or body.name).strip(),
                        body.lat,
                        body.lng,
                        settings.default_restaurant_prep_seconds,
                    )
                    actor_id = str(rest_row["id"])
    except asyncpg.UniqueViolationError as exc:
        raise AppError(409, "EMAIL_EXISTS", "An account with this email already exists") from exc

    token = create_access_token(
        settings,
        user_id=user_id,
        actor_id=actor_id,
        role=body.role,
        email=str(user_row["email"]),
    )
    return AuthResponse(
        id=actor_id,
        user_id=user_id,
        email=str(user_row["email"]),
        name=str(user_row["name"]),
        role=str(user_row["role"]),
        token=token,
    )


@router.post("/api/auth/login", response_model=AuthResponse)
async def login_user(request: Request, body: LoginRequest) -> AuthResponse:
    await enforce_rate_limit(request, bucket="auth_login", limit=30, window_seconds=60)
    db = request.app.state.db
    settings = request.app.state.settings

    async with db.pool.acquire() as conn:
        user_row = await conn.fetchrow(
            "SELECT id, email, name, password_hash, role FROM users WHERE email = $1",
            body.email.lower(),
        )
        if user_row is None or not verify_password(body.password, user_row["password_hash"]):
            raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

        user_id = str(user_row["id"])
        role = str(user_row["role"])
        actor_id = user_id
        if role == "rider":
            rider_id = await conn.fetchval("SELECT id FROM riders WHERE user_id = $1", user_row["id"])
            if rider_id is not None:
                actor_id = str(rider_id)
        elif role == "restaurant":
            rest_id = await conn.fetchval(
                "SELECT id FROM restaurants WHERE owner_user_id = $1 ORDER BY created_at LIMIT 1",
                user_row["id"],
            )
            if rest_id is not None:
                actor_id = str(rest_id)

    token = create_access_token(
        settings,
        user_id=user_id,
        actor_id=actor_id,
        role=role,  # type: ignore[arg-type]
        email=str(user_row["email"]),
    )
    return AuthResponse(
        id=actor_id,
        user_id=user_id,
        email=str(user_row["email"]),
        name=str(user_row["name"]),
        role=role,
        token=token,
    )


@router.get("/api/auth/me")
async def get_me(actor: AuthActor = Depends(get_current_actor)) -> dict[str, str | None]:
    return {
        "id": actor.actor_id,
        "user_id": actor.user_id,
        "role": actor.role,
        "email": actor.email,
    }


@router.post("/api/eval/actors", response_model=EvalActorsResponse, status_code=201)
async def create_eval_actors(request: Request, body: EvalActorsRequest) -> EvalActorsResponse:
    """Test hook enabled via ENABLE_EVAL_HOOKS=true. Exact response contract preserved."""
    settings = request.app.state.settings
    if not settings.enable_eval_hooks:
        raise AppError(404, "NOT_FOUND", "Endpoint is disabled")

    db = request.app.state.db
    batch_tag = uuid.uuid4().hex[:8]
    # Use a single pre-hashed random password for eval actors so seeding 100+ actors is instant.
    placeholder_hash = hash_password(uuid.uuid4().hex)

    riders_out: list[EvalRider] = []
    restaurants_out: list[EvalSimpleActor] = []
    customers_out: list[EvalSimpleActor] = []

    async with db.pool.acquire() as conn:
        async with conn.transaction():
            for i in range(body.riders):
                email = f"eval-rider-{batch_tag}-{i}@tomato.local"
                name = f"Eval Rider {batch_tag}-{i}"
                user_id = await conn.fetchval(
                    """
                    INSERT INTO users (email, name, password_hash, role)
                    VALUES ($1, $2, $3, 'rider')
                    RETURNING id
                    """,
                    email,
                    name,
                    placeholder_hash,
                )
                rider_id = await conn.fetchval(
                    """
                    INSERT INTO riders (user_id, name, capacity)
                    VALUES ($1, $2, $3)
                    RETURNING id
                    """,
                    user_id,
                    name,
                    body.rider_capacity,
                )
                token = create_access_token(
                    settings,
                    user_id=str(user_id),
                    actor_id=str(rider_id),
                    role="rider",
                    email=email,
                )
                riders_out.append(EvalRider(id=str(rider_id), token=token, capacity=body.rider_capacity))

            for i in range(body.restaurants):
                email = f"eval-rest-{batch_tag}-{i}@tomato.local"
                name = f"Eval Restaurant {batch_tag}-{i}"
                # Tiny deterministic offset (~10m apart) around `near`.
                lat = max(-90.0, min(90.0, body.near.lat + (i % 5) * 0.0001))
                lng = max(-180.0, min(180.0, body.near.lng + (i // 5) * 0.0001))
                user_id = await conn.fetchval(
                    """
                    INSERT INTO users (email, name, password_hash, role)
                    VALUES ($1, $2, $3, 'restaurant')
                    RETURNING id
                    """,
                    email,
                    name,
                    placeholder_hash,
                )
                rest_id = await conn.fetchval(
                    """
                    INSERT INTO restaurants (owner_user_id, name, lat, lng, avg_prep_seconds)
                    VALUES ($1, $2, $3, $4, $5)
                    RETURNING id
                    """,
                    user_id,
                    name,
                    lat,
                    lng,
                    settings.default_restaurant_prep_seconds,
                )
                token = create_access_token(
                    settings,
                    user_id=str(user_id),
                    actor_id=str(rest_id),
                    role="restaurant",
                    email=email,
                )
                restaurants_out.append(EvalSimpleActor(id=str(rest_id), token=token))

            for i in range(body.customers):
                email = f"eval-cust-{batch_tag}-{i}@tomato.local"
                name = f"Eval Customer {batch_tag}-{i}"
                user_id = await conn.fetchval(
                    """
                    INSERT INTO users (email, name, password_hash, role)
                    VALUES ($1, $2, $3, 'customer')
                    RETURNING id
                    """,
                    email,
                    name,
                    placeholder_hash,
                )
                token = create_access_token(
                    settings,
                    user_id=str(user_id),
                    actor_id=str(user_id),
                    role="customer",
                    email=email,
                )
                customers_out.append(EvalSimpleActor(id=str(user_id), token=token))

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
