"""基础设施连通性验证：直接调用项目自己的 infra 适配层。

pytest 跑的是完整业务流程（也是真实中间件），本脚本则把基础设施单独拎出来逐个
操作一遍 —— 缓存的 TTL / NX / 原子自增 / Lua 比对删除、Kafka 的生产-消费闭环。
出问题时能一眼看出是业务逻辑还是中间件的问题。

用法（必须先起好中间件，且 CWD 在 backend/）：:

    cd backend
    python scripts/verify_infra.py
"""
from __future__ import annotations

import asyncio
import sys
import uuid
from pathlib import Path

# 让脚本在 backend/ 下直接运行也能 import 到 app 包（与 create_db.py 同样的处理）
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import settings  # noqa: E402

print("=" * 62)
print("配置解析（来自 backend/.env + 环境变量）")
print("  infra_summary :", settings.infra_summary)
print("  database_url  :", settings.resolved_database_url)
print("  redis_url     :", settings.REDIS_URL)
print("  kafka         :", settings.KAFKA_BOOTSTRAP_SERVERS)
print("=" * 62)

from app.infra.broker import KafkaBroker, get_broker  # noqa: E402
from app.infra.cache import get_cache  # noqa: E402
from app.schemas.events import TOPIC_ORDER, DomainEvent, EventType, topic_name  # noqa: E402

_ok = 0
_fail = 0


def check(label: str, cond: bool, extra: str = "") -> None:
    global _ok, _fail
    if cond:
        _ok += 1
        print(f"  [OK]   {label} {extra}")
    else:
        _fail += 1
        print(f"  [FAIL] {label} {extra}")


async def main() -> int:
    cache = get_cache()
    print("\n--- 1) 缓存后端 ---")
    print("  impl =", type(cache).__name__, "| name =", cache.name)
    check("缓存实现是 RedisCache", type(cache).__name__ == "RedisCache")

    k = "probe:cache"
    await cache.delete(k)
    check("set", await cache.set(k, "v1") is True)
    check("get 回读", await cache.get(k) == "v1")
    check("SET NX 已存在时返回 False", await cache.set(k, "v2", nx=True) is False)
    check("SET NX 新 key 返回 True", await cache.set(k + ":new", "x", ex=60, nx=True) is True)
    ttl = await cache.ttl(k + ":new")
    check("TTL 生效", 0 < ttl <= 60, f"(ttl={ttl})")
    check("incr 首次 = 1", await cache.incr("probe:cnt") == 1)
    check("incr 累加 = 2", await cache.incr("probe:cnt") == 2)

    lock = "probe:lock"
    await cache.set(lock, "token-A", ex=30, nx=True)
    check("Lua 释放锁：token 不匹配 → 拒绝删除",
          await cache.delete_if_match(lock, "token-B") is False)
    check("Lua 释放锁：token 匹配 → 删除成功",
          await cache.delete_if_match(lock, "token-A") is True)
    check("锁已被释放", await cache.get(lock) is None)

    await cache.set("probe:p:1", "a")
    await cache.set("probe:p:2", "b")
    deleted = await cache.delete_prefix("probe:p:")
    check("delete_prefix 批量失效缓存", deleted == 2, f"(deleted={deleted})")

    await cache.delete(k, k + ":new", "probe:cnt")

    print("\n--- 2) Kafka ---")
    received: list[DomainEvent] = []

    async def handler(event: DomainEvent) -> None:
        received.append(event)

    broker = get_broker()
    print("  默认 impl =", type(broker).__name__)
    check("默认工厂给出的是 KafkaBroker", type(broker).__name__ == "KafkaBroker")

    # 关键：探针不能复用默认 broker（它绑定 backend/.env 里的 group id）。
    # 如果后端服务正在运行，两者同属一个消费组，同一个 topic 的分区会被瓜分，
    # 探针自己的消息可能被后端服务消费掉，导致「收不到」的假故障。
    # 所以探针用独立的一次性消费组，保证能完整读到自己的消息。
    probe_group = f"infra-probe-{uuid.uuid4().hex[:8]}"
    probe = KafkaBroker(settings.KAFKA_BOOTSTRAP_SERVERS, probe_group)
    probe.subscribe(topic_name(TOPIC_ORDER), handler)
    await probe.start()
    print(f"  probe started, bootstrap = {settings.KAFKA_BOOTSTRAP_SERVERS}, "
          f"group = {probe_group}")

    event = DomainEvent(
        event_type=EventType.ORDER_CREATED,
        payload={"order_id": 999001, "seller_id": 1, "product_title": "连通性探针"},
    )
    await probe.publish(topic_name(TOPIC_ORDER), event)
    print("  已 publish，等待消费者回读...")

    for _ in range(60):
        if any(e.event_id == event.event_id for e in received):
            break
        await asyncio.sleep(0.5)

    mine = [e for e in received if e.event_id == event.event_id]
    check("Kafka 消息经生产者 → broker → 消费者 闭环", len(mine) == 1,
          f"(回读 {len(received)} 条，命中自己的 {len(mine)} 条)")
    if mine:
        check("payload 原样送达", mine[0].payload == event.payload)

    await probe.stop()
    await cache.close()

    print("\n" + "=" * 62)
    print(f"结果：{_ok} 通过 / {_fail} 失败")
    print("=" * 62)
    return _fail


sys.exit(asyncio.run(main()))
