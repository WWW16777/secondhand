"""基础设施适配层（缓存 / 分布式锁 / 消息队列）。"""
from app.infra.broker import KafkaBroker, MessageBroker, get_broker
from app.infra.cache import CacheBackend, RedisCache, get_cache
from app.infra.lock import DistributedLock

__all__ = [
    "CacheBackend",
    "RedisCache",
    "get_cache",
    "MessageBroker",
    "KafkaBroker",
    "get_broker",
    "DistributedLock",
]
