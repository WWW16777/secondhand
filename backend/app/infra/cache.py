"""缓存抽象层。

上层 Service 只依赖 ``CacheBackend`` 这个接口，当前唯一实现是 Redis。
之所以还留着抽象基类，是为了让缓存实现可替换（比如后续换成 KeyDB、或加一层
本地二级缓存）时，业务代码一行都不用动。
"""
from __future__ import annotations

import abc
import asyncio
import random

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)


def jitter_ttl(base: int, jitter: int | None = None) -> int:    
    """在基础 TTL 上叠加随机抖动，用于缓存雪崩防护。"""
    span = settings.CACHE_TTL_JITTER_SECONDS if jitter is None else jitter
    return base + random.randint(0, max(0, span))


class CacheBackend(abc.ABC):
    """缓存后端接口。"""

    name: str = "cache"

    @abc.abstractmethod
    async def get(self, key: str) -> str | None: ...

    @abc.abstractmethod
    async def set(
        self, key: str, value: str, *, ex: int | None = None, nx: bool = False
    ) -> bool:
        """写入；``nx=True`` 时仅当 key 不存在才写入（用于实现分布式锁）。"""

    @abc.abstractmethod
    async def delete(self, *keys: str) -> int: ...

    @abc.abstractmethod
    async def incr(self, key: str, amount: int = 1) -> int: ...

    @abc.abstractmethod
    async def incr_with_ttl(self, key: str, ttl_seconds: int) -> int:
        """自增并在**首次创建时**设置 TTL，必须原子完成。

        ``INCR`` + ``EXPIRE`` 分两次往返，中间进程被杀 / 连接断开，key 就永久没有 TTL：
        计数器永远不归零，等于把一个用户或一个邮箱永久封死。Lua 里两步不可分割。
        """

    @abc.abstractmethod
    async def expire(self, key: str, seconds: int) -> bool: ...

    @abc.abstractmethod
    async def ttl(self, key: str) -> int: ...

    @abc.abstractmethod
    async def delete_prefix(self, prefix: str) -> int:
        """按前缀批量删除（用于缓存失效）。"""

    @abc.abstractmethod
    async def delete_if_match(self, key: str, expected: str) -> bool:
        """值匹配才删除，用于安全释放锁。"""

    @abc.abstractmethod
    async def window_hit(
        self, key: str, limit: int, window_seconds: int
    ) -> tuple[bool, int, int]:
        """滑动窗口计数：返回 ``(是否放行, 当前窗口内计数, 建议重试秒数)``。

        为什么不用 ``INCR`` + ``EXPIRE``：
        1. 两次往返之间进程崩掉，key 就没有 TTL 了；
        2. 固定窗口在边界处能打出双倍流量（59.9s 和 60.1s 各打满一次）。

        实现必须在缓存侧原子完成（Redis 用 Lua），应用层"先读再写"一样有竞态。
        """

    @abc.abstractmethod
    async def ping(self) -> bool:
        """探活。"""

    async def close(self) -> None:  # pragma: no cover
        return None


class RedisCache(CacheBackend):
    """基于 Redis 的缓存实现。"""

    name = "redis"

    # 滑动窗口：ZSET 存每次请求的时间戳，先按窗口左边界清掉过期成员，再判断数量。
    # 返回 {是否放行, 当前计数, 重试秒数}。
    #   用 PEXPIRE + 毫秒时间戳，避免秒级精度下"同一秒内的请求算不清顺序"。
    _window_script = """
    local key = KEYS[1]
    local now = tonumber(ARGV[1])
    local window_ms = tonumber(ARGV[2])
    local limit = tonumber(ARGV[3])
    local member = ARGV[4]

    redis.call('ZREMRANGEBYSCORE', key, 0, now - window_ms)
    local count = redis.call('ZCARD', key)
    if count >= limit then
        local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
        local retry = math.ceil(window_ms / 1000)
        if oldest[2] then
            retry = math.ceil((tonumber(oldest[2]) + window_ms - now) / 1000)
            if retry < 1 then retry = 1 end
        end
        return {0, count, retry}
    end
    redis.call('ZADD', key, now, member)
    redis.call('PEXPIRE', key, window_ms)
    return {1, count + 1, 0}
    """

    def __init__(self, url: str) -> None:
        from redis.asyncio import from_url

        self._redis = from_url(url, encoding="utf-8", decode_responses=True)
        # 释放锁的原子操作：值相等才删除（比对 + 删除必须在一次调用里完成，
        # 否则"比对通过但删除前锁已过期、被别人拿到"会误删他人的锁）
        self._release_script = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """

    async def get(self, key: str) -> str | None:
        return await self._redis.get(key)

    async def set(
        self, key: str, value: str, *, ex: int | None = None, nx: bool = False
    ) -> bool:
        result = await self._redis.set(key, value, ex=ex, nx=nx)
        return bool(result)

    async def delete(self, *keys: str) -> int:
        if not keys:
            return 0
        return int(await self._redis.delete(*keys))

    async def incr(self, key: str, amount: int = 1) -> int:
        return int(await self._redis.incrby(key, amount))

    # INCR 只在返回 1（刚创建）时设 TTL，两步放进 Lua 保证原子
    _incr_ttl_script = """
    local count = redis.call('incr', KEYS[1])
    if count == 1 then
        redis.call('expire', KEYS[1], tonumber(ARGV[1]))
    end
    return count
    """

    async def incr_with_ttl(self, key: str, ttl_seconds: int) -> int:
        return int(
            await self._redis.eval(self._incr_ttl_script, 1, key, max(int(ttl_seconds), 1))
        )

    async def expire(self, key: str, seconds: int) -> bool:
        return bool(await self._redis.expire(key, seconds))

    async def ttl(self, key: str) -> int:
        return int(await self._redis.ttl(key))

    async def delete_prefix(self, prefix: str) -> int:
        # 用 SCAN 而不是 KEYS：KEYS 会阻塞整个 Redis 实例
        deleted = 0
        batch: list[str] = []
        async for key in self._redis.scan_iter(match=f"{prefix}*", count=200):
            batch.append(key)
            if len(batch) >= 200:
                deleted += int(await self._redis.delete(*batch))
                batch.clear()
        if batch:
            deleted += int(await self._redis.delete(*batch))
        return deleted

    async def delete_if_match(self, key: str, expected: str) -> bool:
        result = await self._redis.eval(self._release_script, 1, key, expected)
        return bool(result)

    async def window_hit(
        self, key: str, limit: int, window_seconds: int
    ) -> tuple[bool, int, int]:
        import time
        import uuid

        now_ms = int(time.time() * 1000)
        window_ms = max(window_seconds, 1) * 1000
        # 成员必须唯一：同一毫秒内的多个请求用相同 member 会被 ZADD 覆盖，计数就少了
        member = f"{now_ms}-{uuid.uuid4().hex[:8]}"
        allowed, count, retry = await self._redis.eval(
            self._window_script, 1, key, now_ms, window_ms, limit, member
        )
        return bool(int(allowed)), int(count), int(retry)

    async def ping(self) -> bool:
        return bool(await self._redis.ping())

    async def close(self) -> None:
        await self._redis.aclose()


# ----------------------------- 单例工厂 -----------------------------
_cache: CacheBackend | None = None

# Redis 容器刚起来时可能还没 accept 连接，退避重试几次；仍不通就抛异常终止启动。
CACHE_PING_ATTEMPTS = 3
CACHE_PING_INTERVAL = 1.0


def get_cache() -> CacheBackend:
    global _cache
    if _cache is None:
        if not settings.REDIS_URL.strip():
            raise RuntimeError("未配置 REDIS_URL，无法建立缓存连接")
        _cache = RedisCache(settings.REDIS_URL)
    return _cache


async def wait_cache_ready() -> None:
    """确认 Redis 真的可用。不通就抛出去，让启动失败——不做静默降级。"""
    cache = get_cache()
    last_exc: Exception | None = None
    for attempt in range(1, CACHE_PING_ATTEMPTS + 1):
        try:
            await cache.ping()
            logger.info("缓存后端：Redis（%s）", settings.REDIS_URL)
            return
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            logger.warning("Redis 探活失败（第 %d/%d 次）：%s", attempt, CACHE_PING_ATTEMPTS, exc)
            if attempt < CACHE_PING_ATTEMPTS:
                await asyncio.sleep(CACHE_PING_INTERVAL)
    raise RuntimeError(f"Redis 不可用（{settings.REDIS_URL}）：{last_exc}")


async def close_cache() -> None:
    global _cache
    if _cache is not None:
        await _cache.close()
        _cache = None
