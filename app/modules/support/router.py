"""M7 — Groq-powered AI Support endpoint strictly grounded via tool calls."""

import json
import logging
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from groq import AsyncGroq
from pydantic import BaseModel, ConfigDict, Field

from app.common.deps import require_roles
from app.common.errors import AppError
from app.common.rate_limit import enforce_rate_limit
from app.common.security import AuthActor
from app.db.redis_client import rider_alive_key, rider_meta_key
from app.modules.orders.service import ensure_order_view_permission, serialize_order_row
from app.modules.support.classifier import classify_order_delay

logger = logging.getLogger("tomato.support")

router = APIRouter(prefix="/api/support", tags=["support"])

_SYSTEM_PROMPT = """You are Tomato Live's order support assistant.
STRICT GROUNDING RULES:
1. ALWAYS call the provided read-only tools before answering any question about an order's status, ETA, rider, or delay reason.
2. NEVER invent, guess, or extrapolate an order status, ETA, rider location, or delay cause that was not explicitly returned by a tool call.
3. Answer concisely and clearly using exact facts from tool results (exact status string, payment status, ETA in minutes/seconds if present, and classified delay reason).
4. If a tool returns an error or missing data (e.g., no rider assigned yet or rider offline), state that plainly without fabricating details."""

_TOOLS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "get_order_status",
            "description": "Fetch the authoritative current order status, payment status, dispatch status, total, ETA, and distance from PostgreSQL.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order to inspect"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_timeline",
            "description": "Fetch chronological status transitions and timestamps for an order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_dispatch_details",
            "description": "Fetch dispatch offer attempts, timeouts, rejections, surge multiplier, and batching info for an order.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_rider_tracking",
            "description": "Fetch the assigned rider's live online status, latest coordinates, last ping time, and current ETA.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "classify_delay_reason",
            "description": "Run the ops delay classifier on real order, offer, and rider telemetry to identify why an order is late or on time.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string", "description": "UUID of the order"}},
                "required": ["order_id"],
            },
        },
    },
]


class SupportAskRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: UUID | None = None
    question: str = Field(min_length=1, max_length=1000)


class ToolCallTrace(BaseModel):
    tool: str
    arguments: dict[str, Any]
    result: dict[str, Any]


class SupportAskResponse(BaseModel):
    order_id: str | None
    answer: str
    delay_classification: dict[str, Any] | None
    grounded: bool = True
    mode: str
    model: str | None
    tool_calls: list[ToolCallTrace]


async def _execute_tool(
    tool_name: str,
    arguments: dict[str, Any],
    *,
    conn: Any,
    redis_client: Any,
    actor: AuthActor,
    default_order_id: UUID | None,
) -> dict[str, Any]:
    raw_oid = arguments.get("order_id") or (str(default_order_id) if default_order_id else None)
    if not raw_oid:
        return {"error": "No order_id provided"}
    try:
        oid = UUID(str(raw_oid))
    except ValueError:
        return {"error": "Invalid order_id UUID"}

    order_row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", oid)
    if order_row is None:
        return {"error": "Order not found"}
    try:
        ensure_order_view_permission(order_row, actor)
    except AppError:
        return {"error": "Access denied for this order"}

    if tool_name == "get_order_status":
        data = serialize_order_row(order_row)
        return {
            "id": data["id"],
            "status": data["status"],
            "payment_status": data["payment_status"],
            "dispatch_status": data["dispatch_status"],
            "total": data["total"],
            "currency": data["currency"],
            "rider_id": data["rider_id"],
            "eta_seconds": data["eta_seconds"],
            "distance_km": data["distance_km"],
            "surge_multiplier": data["surge_multiplier"],
            "batch_id": data["batch_id"],
            "placed_at": data["placed_at"],
            "accepted_at": data["accepted_at"],
            "ready_at": data["ready_at"],
            "assigned_at": data["assigned_at"],
            "picked_up_at": data["picked_up_at"],
            "delivered_at": data["delivered_at"],
        }

    if tool_name == "get_order_timeline":
        rows = await conn.fetch(
            """
            SELECT from_status, to_status, actor_role, reason, created_at
            FROM order_status_history
            WHERE order_id = $1
            ORDER BY created_at ASC, id ASC
            """,
            oid,
        )
        return {
            "order_id": str(oid),
            "events": [
                {
                    "from": r["from_status"],
                    "to": r["to_status"],
                    "actor_role": r["actor_role"],
                    "reason": r["reason"],
                    "at": r["created_at"].isoformat(),
                }
                for r in rows
            ],
        }

    if tool_name == "get_dispatch_details":
        rows = await conn.fetch(
            """
            SELECT id, status, attempt_no, distance_km, surge_multiplier, is_batched,
                   expires_at, created_at, responded_at
            FROM order_offers
            WHERE order_id = $1
            ORDER BY created_at ASC
            """,
            oid,
        )
        return {
            "order_id": str(oid),
            "dispatch_status": str(order_row["dispatch_status"]),
            "dispatch_attempts": int(order_row["dispatch_attempts"]),
            "last_dispatch_error": order_row["last_dispatch_error"],
            "offers": [
                {
                    "offer_id": str(r["id"]),
                    "status": r["status"],
                    "attempt_no": r["attempt_no"],
                    "distance_km": float(r["distance_km"]) if r["distance_km"] is not None else None,
                    "is_batched": bool(r["is_batched"]),
                    "created_at": r["created_at"].isoformat(),
                    "expires_at": r["expires_at"].isoformat(),
                    "responded_at": r["responded_at"].isoformat() if r["responded_at"] else None,
                }
                for r in rows
            ],
        }

    if tool_name == "get_rider_tracking":
        if order_row["rider_id"] is None:
            return {"order_id": str(oid), "rider_assigned": False, "message": "No rider assigned yet"}
        rid_str = str(order_row["rider_id"])
        alive = bool(await redis_client.exists(rider_alive_key(rid_str)))
        meta = await redis_client.hgetall(rider_meta_key(rid_str))
        return {
            "order_id": str(oid),
            "rider_assigned": True,
            "rider_id": rid_str,
            "rider_online": alive,
            "lat": float(meta["lat"]) if meta.get("lat") else None,
            "lng": float(meta["lng"]) if meta.get("lng") else None,
            "last_ping_at": meta.get("updated_at"),
            "eta_seconds": int(order_row["eta_seconds"]) if order_row["eta_seconds"] is not None else None,
            "distance_km": float(order_row["distance_km"]) if order_row["distance_km"] is not None else None,
        }

    if tool_name == "classify_delay_reason":
        return await classify_order_delay(conn, redis_client, order_row)

    return {"error": f"Unknown tool: {tool_name}"}


def _build_grounded_fallback_answer(order_data: dict[str, Any], delay_info: dict[str, Any]) -> str:
    parts = [
        f"Your order ({order_data['id']}) is currently {order_data['status']} "
        f"(payment: {order_data['payment_status']}, dispatch: {order_data['dispatch_status']})."
    ]
    if order_data.get("eta_seconds") is not None and order_data["status"] not in (
        "DELIVERED",
        "CANCELLED",
    ):
        mins = max(1, round(int(order_data["eta_seconds"]) / 60))
        parts.append(f"Current ETA is approximately {mins} minute(s) ({order_data['eta_seconds']}s).")
    if order_data.get("rider_id"):
        parts.append(f"Assigned rider: {order_data['rider_id']}.")
    parts.append(f"Delay check: {delay_info['reason']} — {delay_info['summary']}")
    return " ".join(parts)


@router.post("/ask", response_model=SupportAskResponse)
async def ask_support(
    request: Request,
    body: SupportAskRequest,
    actor: AuthActor = Depends(require_roles("customer", "admin")),
) -> SupportAskResponse:
    await enforce_rate_limit(
        request, bucket="support_ask", limit=20, window_seconds=60, identifier=actor.actor_id
    )
    settings = request.app.state.settings
    db = request.app.state.db
    redis_client = request.app.state.redis.client

    async with db.pool.acquire() as conn:
        order_row = None
        resolved_order_id = body.order_id

        if resolved_order_id is not None:
            order_row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", resolved_order_id)
            if order_row is None:
                raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
            ensure_order_view_permission(order_row, actor)
        elif actor.role == "customer":
            # Convenience: default to the customer's most recent order if order_id was omitted.
            order_row = await conn.fetchrow(
                """
                SELECT * FROM orders
                WHERE customer_id = $1
                ORDER BY placed_at DESC
                LIMIT 1
                """,
                UUID(actor.user_id),
            )
            if order_row is not None:
                resolved_order_id = order_row["id"]

        if order_row is None:
            raise AppError(
                404,
                "ORDER_NOT_FOUND",
                "No order found for this account; please supply order_id",
            )

        delay_info = await classify_order_delay(conn, redis_client, order_row)
        # Persist the latest classified delay reason onto the order for ops visibility.
        await conn.execute(
            "UPDATE orders SET delay_reason = $2 WHERE id = $1",
            order_row["id"],
            delay_info["reason"],
        )

        traces: list[ToolCallTrace] = []

        if not settings.groq_api_key or settings.groq_api_key.startswith("your_"):
            status_res = await _execute_tool(
                "get_order_status",
                {"order_id": str(order_row["id"])},
                conn=conn,
                redis_client=redis_client,
                actor=actor,
                default_order_id=resolved_order_id,
            )
            traces.append(
                ToolCallTrace(
                    tool="get_order_status",
                    arguments={"order_id": str(order_row["id"])},
                    result=status_res,
                )
            )
            traces.append(
                ToolCallTrace(
                    tool="classify_delay_reason",
                    arguments={"order_id": str(order_row["id"])},
                    result=delay_info,
                )
            )
            return SupportAskResponse(
                order_id=str(order_row["id"]),
                answer=_build_grounded_fallback_answer(status_res, delay_info),
                delay_classification=delay_info,
                grounded=True,
                mode="tool_fallback_no_groq_key",
                model=None,
                tool_calls=traces,
            )

        client = AsyncGroq(
            api_key=settings.groq_api_key,
            timeout=settings.groq_timeout_seconds,
        )
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": _SYSTEM_PROMPT},
            {
                "role": "user",
                "content": f"Order ID: {order_row['id']}\nQuestion: {body.question}",
            },
        ]

        try:
            final_answer: str | None = None
            for _step in range(4):
                completion = await client.chat.completions.create(
                    model=settings.groq_model,
                    messages=messages,
                    tools=_TOOLS,
                    tool_choice="auto",
                    temperature=0.0,
                    max_tokens=1024,
                )
                msg = completion.choices[0].message
                if msg.tool_calls:
                    messages.append(
                        {
                            "role": "assistant",
                            "content": msg.content or "",
                            "tool_calls": [
                                {
                                    "id": tc.id,
                                    "type": "function",
                                    "function": {
                                        "name": tc.function.name,
                                        "arguments": tc.function.arguments,
                                    },
                                }
                                for tc in msg.tool_calls
                            ],
                        }
                    )
                    for tc in msg.tool_calls:
                        try:
                            args = json.loads(tc.function.arguments or "{}")
                        except json.JSONDecodeError:
                            args = {}
                        result = await _execute_tool(
                            tc.function.name,
                            args,
                            conn=conn,
                            redis_client=redis_client,
                            actor=actor,
                            default_order_id=resolved_order_id,
                        )
                        traces.append(
                            ToolCallTrace(
                                tool=tc.function.name,
                                arguments=args,
                                result=result,
                            )
                        )
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": tc.id,
                                "name": tc.function.name,
                                "content": json.dumps(result),
                            }
                        )
                else:
                    # Guarantee grounding: if the model skipped calling tools, ground via tools
                    # before answering rather than trusting unverified generation.
                    if not traces:
                        status_res = await _execute_tool(
                            "get_order_status",
                            {"order_id": str(order_row["id"])},
                            conn=conn,
                            redis_client=redis_client,
                            actor=actor,
                            default_order_id=resolved_order_id,
                        )
                        traces.append(
                            ToolCallTrace(
                                tool="get_order_status",
                                arguments={"order_id": str(order_row["id"])},
                                result=status_res,
                            )
                        )
                        traces.append(
                            ToolCallTrace(
                                tool="classify_delay_reason",
                                arguments={"order_id": str(order_row["id"])},
                                result=delay_info,
                            )
                        )
                        messages.append(
                            {
                                "role": "system",
                                "content": (
                                    "Tool data fetched for grounding. Answer strictly from this JSON:\n"
                                    + json.dumps({"order": status_res, "delay": delay_info})
                                ),
                            }
                        )
                        continue
                    final_answer = (msg.content or "").strip()
                    break

            if not final_answer:
                status_res = await _execute_tool(
                    "get_order_status",
                    {"order_id": str(order_row["id"])},
                    conn=conn,
                    redis_client=redis_client,
                    actor=actor,
                    default_order_id=resolved_order_id,
                )
                final_answer = _build_grounded_fallback_answer(status_res, delay_info)

            return SupportAskResponse(
                order_id=str(order_row["id"]),
                answer=final_answer,
                delay_classification=delay_info,
                grounded=True,
                mode="groq_tool_calling",
                model=settings.groq_model,
                tool_calls=traces,
            )
        except Exception as exc:
            logger.warning("Groq call failed (%s); returning deterministic grounded fallback", exc)
            status_res = await _execute_tool(
                "get_order_status",
                {"order_id": str(order_row["id"])},
                conn=conn,
                redis_client=redis_client,
                actor=actor,
                default_order_id=resolved_order_id,
            )
            traces.append(
                ToolCallTrace(
                    tool="get_order_status",
                    arguments={"order_id": str(order_row["id"])},
                    result=status_res,
                )
            )
            traces.append(
                ToolCallTrace(
                    tool="classify_delay_reason",
                    arguments={"order_id": str(order_row["id"])},
                    result=delay_info,
                )
            )
            return SupportAskResponse(
                order_id=str(order_row["id"]),
                answer=_build_grounded_fallback_answer(status_res, delay_info),
                delay_classification=delay_info,
                grounded=True,
                mode="tool_fallback_groq_error",
                model=settings.groq_model,
                tool_calls=traces,
            )
