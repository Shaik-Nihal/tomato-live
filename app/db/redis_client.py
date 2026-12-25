import redis.asyncio as aioredis

from app.config import Settings

RIDERS_GEO_KEY = "riders:geo"
RIDER_ALIVE_PREFIX = "rider:alive:"
RIDER_META_PREFIX = "rider:meta:"
RIDER_ACTIVE_ORDERS_PREFIX = "rider:active_orders:"
ORDER_TRACK_CHANNEL_PREFIX = "order:track:"
SURGE_CELL_ORDERS_PREFIX = "surge:cell:orders:"
DISPATCH_STREAM_KEY = "dispatch:stream"
DISPATCH_GROUP_NAME = "dispatch-workers"
LOCATION_FLUSH_STREAM = "rider:loc:flush"


def rider_alive_key(rider_id: str) -> str:
    return f"{RIDER_ALIVE_PREFIX}{rider_id}"


def rider_meta_key(rider_id: str) -> str:
    return f"{RIDER_META_PREFIX}{rider_id}"


def rider_active_orders_key(rider_id: str) -> str:
    return f"{RIDER_ACTIVE_ORDERS_PREFIX}{rider_id}"


def order_track_channel(order_id: str) -> str:
    return f"{ORDER_TRACK_CHANNEL_PREFIX}{order_id}"


class RedisManager:
    def __init__(self, url: str) -> None:
        self._url = url
        self._client: aioredis.Redis | None = None

    async def connect(self) -> None:
        # Keep max_connections modest so Render Free Key Value (50 conn cap) is never exhausted.
        self._client = aioredis.from_url(
            self._url,
            encoding="utf-8",
            decode_responses=True,
            max_connections=20,
            health_check_interval=30,
        )
        await self._client.ping()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            raise RuntimeError("Redis client is not initialized")
        return self._client

    async def ping(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:
            return False


def create_redis_manager(settings: Settings) -> RedisManager:
    return RedisManager(settings.redis_url)
