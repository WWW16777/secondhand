"""pytest 公共配置。

测试直接跑在**真实中间件**上（PostgreSQL + Redis + Kafka），不用任何替身实现，
所以跑过的用例等价于一轮集成测试——不会出现"测试全绿、线上却连不上中间件"。

三层隔离，确保不会污染开发环境：

| 资源 | 开发环境 | 测试环境 |
|---|---|---|
| PostgreSQL | 库 ``secondhand`` | 库 ``secondhand_test``（会话开始重建） |
| Redis | db 0 | db 1 |
| Kafka | 消费组 ``secondhand-platform`` | 消费组 ``secondhand-test``（会话开始删除并清空 topic） |

测试用的库名 / Redis 库号 / 消费组都是在本文件里从 ``settings`` 派生并覆盖的，
所以 ``backend/.env`` 里只要配好开发环境的那一套就行。
"""
from __future__ import annotations

import asyncio
from urllib.parse import unquote, urlsplit, urlunsplit

# ---------------------------------------------------------------------------
# 1) 先把配置改造成「测试专用」——必须在导入 app.db.session 之前完成，
#    因为 session.py 会在模块导入时读取 DATABASE_URL 创建引擎。
# ---------------------------------------------------------------------------
from app.core.config import settings  # noqa: E402

TEST_DB_NAME = "secondhand_test"
TEST_KAFKA_GROUP = "secondhand-test"

_pg = urlsplit(settings.DATABASE_URL or "postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/secondhand")
settings.DATABASE_URL = urlunsplit(_pg._replace(path=f"/{TEST_DB_NAME}"))

_rd = urlsplit(settings.REDIS_URL or "redis://127.0.0.1:6379/0")
settings.REDIS_URL = urlunsplit(_rd._replace(path="/1"))

settings.KAFKA_GROUP_ID = TEST_KAFKA_GROUP
# topic 也要加前缀：测试发的事件如果进了开发用 topic，正在跑的开发服务会去消费，
# 而那些事件里的 user_id 在开发库里不存在，写站内信时外键失败 ——
# 一条处理不了的消息会把分区彻底堵死（消费端只会 seek 回去重试）。
settings.KAFKA_TOPIC_PREFIX = "test-"
settings.DEBUG = False
settings.SCHEDULER_INTERVAL_SECONDS = 1   # 预约发布用例要等调度器到点
settings.RATE_LIMIT_MAX_REQUESTS = 5000   # 全局限流放宽，让用例聚焦业务逻辑
settings.LOGIN_RATE_LIMIT_MAX = 8         # 登录限流收紧，便于验证
settings.CACHE_TTL_SECONDS = 60
settings.CACHE_RECONCILE_INTERVAL_SECONDS = 3600  # 对账用例手动触发，避免后台任务插进来

# 测试用 SMTP：在进程内起一个**真的 SMTP 服务**（aiosmtpd），收下的信放进 MAIL_SINK。
# 为什么不用 MailHog：它要多拉一个容器；而且"测试能不能跑"不该取决于 Docker Hub 通不通。
# aiosmtpd 是真 SMTP 协议实现，所以测的仍然是"应用能不能把信交给 SMTP 服务器"。
TEST_SMTP_PORT = 1026
MAIL_SINK: list[str] = []

settings.SMTP_HOST = "127.0.0.1"
settings.SMTP_PORT = TEST_SMTP_PORT
settings.AUTH_CODE_RESEND_SECONDS = 1  # 用例之间可能要连续发码

import pytest_asyncio  # noqa: E402
from httpx import ASGITransport, AsyncClient  # noqa: E402

from app.main import app  # noqa: E402
from app.schemas.events import all_topic_names  # noqa: E402

# 端点级限流放宽：一个测试会话要注册几十个用户、下几十单，真实的
# 5 次/小时 会把用例自己挡住。limit 在 enforce_by 调用时才查表，
# 所以在这里改是有效的；by 维度在依赖工厂创建时就定了，不受影响。
from app.infra import ratelimit as _ratelimit  # noqa: E402

for _name, _policy in list(_ratelimit.POLICIES.items()):
    if _name != "login":
        _ratelimit.POLICIES[_name] = _ratelimit.Policy(
            _policy.name,
            10_000,
            _policy.window,
            _policy.by,
            _policy.fail_closed,
            _policy.description,
        )

API = "/api/v1"
CACHE_PREFIXES = (
    "rl:",
    "product:",
    "lock:",
    "event:handled:",
    "jwt:blacklist:",
    "login:fail:",
    "auth:code:",
)


# ---------------------------------------------------------------------------
# 2) 会话级环境准备（用同步钩子 + asyncio.run，避免 async fixture 的 loop 作用域问题）
# ---------------------------------------------------------------------------
async def _recreate_test_database() -> None:
    """重建测试库，保证每次跑测试都是干净的初始状态。"""
    import asyncpg

    conn = await asyncpg.connect(
        host=_pg.hostname or "127.0.0.1",
        port=_pg.port or 5432,
        user=unquote(_pg.username or "postgres"),
        password=unquote(_pg.password or ""),
        database="postgres",  # 建库/删库必须连到别的库上操作
        timeout=10,
    )
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{TEST_DB_NAME}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{TEST_DB_NAME}"')
    finally:
        await conn.close()


async def _wait_topics_gone(admin, topics, timeout: float = 20.0) -> None:
    """轮询等待 topic 真正从集群元数据里消失。

    topic 删除在 broker 侧是异步的，固定 sleep 要么等太久、要么不够导致紧接着的
    建 topic 撞上"删除中"状态，所以这里改成轮询。
    """
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while True:
        try:
            existing = set(await admin.list_topics())
        except Exception:  # noqa: BLE001 查询失败就当作还没删干净，继续等
            existing = set(topics)
        if not (set(topics) & existing):
            return
        if loop.time() >= deadline:
            print(f"[测试环境] 警告：等待 topic 删除超时，仍存在 {sorted(set(topics) & existing)}")
            return
        await asyncio.sleep(0.5)


async def _delete_consumer_group(admin, group_id: str) -> None:
    """删除消费组，清掉它记录的 committed offset。

    aiokafka 0.14 的 AdminClient 没有暴露 delete_consumer_groups，这里直接用 Kafka
    原生 DeleteGroups 协议（API key 42）实现。删不掉也不影响正确性——topic 已经一并
    删除，旧消息不复存在，新的消费组会从空 topic 重新开始，不会重复消费上一轮的消息。
    """
    from aiokafka.protocol.admin import DeleteGroupsRequest

    try:
        coordinator_id = await admin.find_coordinator(group_id)
        await admin._send_request(  # noqa: SLF001 底层协议，aiokafka 未提供公开方法
            DeleteGroupsRequest([group_id]), node_id=coordinator_id
        )
    except Exception:  # noqa: BLE001 消费组本来就不存在
        pass


async def _reset_kafka() -> None:
    """清掉业务 topic 与测试消费组，避免上一轮的消息被重新消费一遍。"""
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)
    await admin.start()
    topics = all_topic_names()   # 带 test- 前缀，不会动开发/生产的 topic
    try:
        try:
            await admin.delete_topics(topics)
        except Exception:  # noqa: BLE001 topic 本来就不存在
            pass
        await _wait_topics_gone(admin, topics)
        await _delete_consumer_group(admin, TEST_KAFKA_GROUP)
    finally:
        await admin.close()


async def _reset_redis() -> None:
    """按项目自己的键前缀定点清理，不用 flushdb（避免误伤同实例上的其它库/项目）。"""
    from redis.asyncio import from_url

    client = from_url(settings.REDIS_URL, decode_responses=True)
    try:
        for prefix in CACHE_PREFIXES:
            keys = [k async for k in client.scan_iter(match=f"{prefix}*", count=200)]
            if keys:
                await client.delete(*keys)
    finally:
        await client.aclose()


async def _prepare_environment() -> None:
    await _recreate_test_database()
    await _reset_kafka()
    await _reset_redis()


class _CapturingSmtpHandler:
    """收下邮件、解码正文存进 MAIL_SINK。"""

    async def handle_DATA(self, server, session, envelope):  # noqa: N802 SMTP 协议方法名
        import email as email_lib

        message = email_lib.message_from_bytes(envelope.content)
        chunks: list[str] = []
        if message.is_multipart():
            for part in message.walk():
                if part.get_content_type() == "text/plain":
                    payload = part.get_payload(decode=True) or b""
                    chunks.append(payload.decode("utf-8", "replace"))
        else:
            payload = message.get_payload(decode=True)
            chunks.append(
                payload.decode("utf-8", "replace")
                if payload is not None
                else str(message.get_payload())
            )
        MAIL_SINK.append(
            "To: " + ", ".join(envelope.rcpt_tos) + "\n" + "\n".join(chunks)
        )
        return "250 Message accepted for delivery"


_smtp_controller = None


def pytest_sessionstart(session) -> None:  # noqa: ARG001
    global _smtp_controller
    print("\n[测试环境] 重建测试库 / 清空 Kafka topic / 清理测试 Redis 键 ……")
    asyncio.run(_prepare_environment())

    from aiosmtpd.controller import Controller

    _smtp_controller = Controller(
        _CapturingSmtpHandler(), hostname="127.0.0.1", port=TEST_SMTP_PORT
    )
    _smtp_controller.start()

    print(
        f"[测试环境] PostgreSQL={TEST_DB_NAME}  Redis={settings.REDIS_URL}  "
        f"Kafka={settings.KAFKA_BOOTSTRAP_SERVERS}  SMTP=127.0.0.1:{TEST_SMTP_PORT}"
    )


def pytest_sessionfinish(session, exitstatus) -> None:  # noqa: ARG001
    if _smtp_controller is not None:
        _smtp_controller.stop()


# ---------------------------------------------------------------------------
# 3) 用例夹具
# ---------------------------------------------------------------------------
@pytest_asyncio.fixture
async def client():
    """启动完整应用生命周期（建表、种子数据、Redis、Kafka、调度器）后返回测试客户端。"""
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


# --------------------------- 测试工具函数 ---------------------------
def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def register(client: AsyncClient, username: str, password: str = "123456"):
    return await client.post(
        f"{API}/auth/register",
        json={"username": username, "email": f"{username}@test.com", "password": password},
    )


async def login(client: AsyncClient, username: str, password: str = "123456") -> str:
    resp = await client.post(
        f"{API}/auth/login", json={"username": username, "password": password}
    )
    assert resp.status_code == 200, resp.text
    return resp.json()["data"]["access_token"]


async def new_user(client: AsyncClient, password: str = "123456") -> tuple[str, str]:
    """注册并登录一个随机新用户，返回 (用户名, token)。"""
    import uuid as _uuid

    username = f"u{_uuid.uuid4().hex[:10]}"
    await register(client, username, password)
    token = await login(client, username, password)
    return username, token


async def wait_for_message(
    client: AsyncClient,
    token: str,
    keyword: str,
    *,
    timeout: float = 25.0,
) -> list[str]:
    """轮询等待异步消费者把站内信写库，返回该用户的站内信标题列表。

    真实 Kafka 的投递 + 消费组 rebalance 有秒级延迟，所以这里不能写死 sleep。
    """
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    titles: list[str] = []
    while True:
        resp = await client.get(
            f"{API}/messages", headers=auth(token), params={"page_size": 50}
        )
        titles = [m["title"] for m in resp.json()["data"]["items"]]
        if any(keyword in t for t in titles) or loop.time() >= deadline:
            return titles
        await asyncio.sleep(0.5)
