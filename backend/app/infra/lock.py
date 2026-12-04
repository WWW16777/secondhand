"""基于缓存实现的分布式锁。
"""
import asyncio
import uuid

from app.core.exceptions import ConflictError
from app.core.logging import get_logger
from app.infra.cache import CacheBackend, get_cache

logger = get_logger(__name__)


class DistributedLock:
    def __init__(self,key: str,*,
        ttl: int = 10,
        wait: float = 5.0,
        retry_interval: float = 0.05,
        cache: CacheBackend | None = None,
    ) -> None:
        self.key = f"lock:{key}"
        self.ttl = ttl
        self.wait = wait
        self.retry_interval = retry_interval
        self._cache = cache or get_cache()
        self._token = uuid.uuid4().hex
        self._acquired = False

    async def acquire(self) -> bool:
        deadline = asyncio.get_running_loop().time() + self.wait
        while True:
            ok = await self._cache.set(self.key, self._token, ex=self.ttl, nx=True)
            if ok:
                self._acquired = True
                return True
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(self.retry_interval)

    async def release(self) -> None:
        if not self._acquired:
            return
        await self._cache.delete_if_match(self.key, self._token)
        self._acquired = False

    async def __aenter__(self) -> "DistributedLock":
        if not await self.acquire():
            raise ConflictError("资源正在被处理，请稍后重试")
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.release()
