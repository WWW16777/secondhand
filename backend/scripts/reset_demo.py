"""把本地环境恢复到「刚部署完」的干净演示状态。

面试演示前经常需要重来一遍：验收脚本会往库里灌几十件商品和订单，
上一轮的 Kafka 事件、Redis 缓存/限流键也都还在。这个脚本一次性清干净：

1. PostgreSQL：DROP + CREATE 业务库（表结构与种子数据由服务下次启动时重建）
2. Redis：按项目自己的键前缀定点清理（不用 flushdb，避免误伤同实例上的其它项目）
3. Kafka：删除业务 topic 与消费组，让消息与 offset 全部归零

执行完需要**重启后端**，启动时 ``init_db()`` 建表、``seed_data()`` 灌演示数据。

用法（连接信息从 ``backend/.env`` 的 DATABASE_URL / REDIS_URL / KAFKA_BOOTSTRAP_SERVERS 解析）：
    python scripts/reset_demo.py
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import asyncpg  # noqa: E402

from app.core.config import settings  # noqa: E402
from app.schemas.events import all_topic_names  # noqa: E402

# 与 tests/conftest.py 保持同一份前缀清单
CACHE_PREFIXES = (
    "rl:",
    "product:",
    "lock:",
    "event:handled:",
    "jwt:blacklist:",
    "login:fail:",
    "auth:code:",
)

# 防手滑：这个脚本会 DROP 数据库。只允许重置项目自己的库名。
ALLOWED_DB_PREFIX = "secondhand"


def _guard_target(target: str) -> None:
    """确认要删的是项目自己的库，不是别人的。

    ``DATABASE_URL`` 是可以随手改的——有人在 .env 里指向了本机另一个项目、
    或者连到了共享环境，跑一下这个脚本就是一次不可恢复的误删。
    """
    if not target.startswith(ALLOWED_DB_PREFIX):
        raise SystemExit(
            f"[abort] 拒绝重置数据库 {target!r}：库名必须以 {ALLOWED_DB_PREFIX!r} 开头。\n"
            "         这个脚本会 DROP DATABASE，只用于本地演示环境。"
        )


def _parse(url: str) -> dict:
    """把 SQLAlchemy 风格的 URL 拆成 asyncpg 需要的参数。"""
    normalized = url.replace("postgresql+asyncpg://", "postgresql://")
    parts = urlsplit(normalized)
    return {
        "host": parts.hostname or "127.0.0.1",
        "port": parts.port or 5432,
        "user": unquote(parts.username or "postgres"),
        "password": unquote(parts.password or ""),
        "database": unquote((parts.path or "/postgres").lstrip("/")) or "postgres",
    }


async def _reset_postgres() -> str:
    cfg = _parse(settings.resolved_database_url)
    target = cfg["database"]
    _guard_target(target)  # 先确认库名，再连接（连都不连，免得手滑）
    conn = await asyncpg.connect(
        host=cfg["host"], port=cfg["port"], user=cfg["user"],
        password=cfg["password"], database="postgres", timeout=10,
    )
    try:
        # WITH (FORCE) 会踢掉残留连接，省得手动去关后台进程
        quoted = '"' + target.replace('"', '""') + '"'
        await conn.execute(f"DROP DATABASE IF EXISTS {quoted} WITH (FORCE)")
        await conn.execute(f"CREATE DATABASE {quoted}")
    finally:
        await conn.close()
    return target


async def _reset_redis() -> int:
    from redis.asyncio import from_url

    client = from_url(settings.REDIS_URL, decode_responses=True)
    deleted = 0
    try:
        for prefix in CACHE_PREFIXES:
            keys = [k async for k in client.scan_iter(match=f"{prefix}*", count=200)]
            if keys:
                deleted += await client.delete(*keys)
    finally:
        await client.aclose()
    return deleted


async def _reset_kafka() -> None:
    from aiokafka.admin import AIOKafkaAdminClient
    from aiokafka.protocol.admin import DeleteGroupsRequest

    admin = AIOKafkaAdminClient(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)
    await admin.start()
    try:
        try:
            await admin.delete_topics(all_topic_names())
        except Exception:  # noqa: BLE001 topic 本来就不存在
            pass
        # topic 删除在 broker 侧是异步的：固定 sleep 要么等太久、要么不够，
        # 不够时紧接着重建会撞上"删除中"状态。轮询到它真的从元数据里消失为止。
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 20
        while loop.time() < deadline:
            try:
                if not (set(all_topic_names()) & set(await admin.list_topics())):
                    break
            except Exception:  # noqa: BLE001 查询失败当作还没删干净，继续等
                pass
            await asyncio.sleep(0.5)
        # aiokafka 0.14 未暴露 delete_consumer_groups，直接用底层 DeleteGroups 协议
        try:
            coordinator_id = await admin.find_coordinator(settings.KAFKA_GROUP_ID)
            await admin._send_request(
                DeleteGroupsRequest([settings.KAFKA_GROUP_ID]), node_id=coordinator_id
            )
        except Exception:  # noqa: BLE001 消费组本来就不存在
            pass
    finally:
        await admin.close()


async def main() -> int:
    try:
        db = await _reset_postgres()
    except Exception as exc:  # noqa: BLE001
        print(f"[error] 重建 PostgreSQL 失败：{exc}")
        return 1
    print(f"[ok] 已重建数据库 {db}（表结构与演示数据在服务下次启动时自动生成）")

    try:
        n = await _reset_redis()
        print(f"[ok] 已清理 Redis 键 {n} 个（前缀：{', '.join(CACHE_PREFIXES)}）")
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] 清理 Redis 失败（不影响继续）：{exc}")

    try:
        await _reset_kafka()
        print("[ok] 已删除 Kafka topic 与消费组")
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] 重置 Kafka 失败（不影响继续）：{exc}")

    print("\n完成。请重启后端服务，启动时会自动建表并写入演示数据：")
    print("  admin / admin123    alice / 123456    bob / 123456")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
