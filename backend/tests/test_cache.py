"""缓存一致性：精确失效 + 对账补偿。

两层手段各有分工，这里逐条验证：

| 手段 | 触发 | 关键断言 |
|---|---|---|
| 精确失效 | 每次写操作 | 只删被改商品的详情键，别的商品详情不被牵连 |
| 对账补偿 | 定时 / 手动 | 漏删的详情键能被找回清除；一致时零副作用 |
"""
from __future__ import annotations

from datetime import timedelta

import pytest_asyncio
from redis.asyncio import from_url
from sqlalchemy import update

from app.core.config import settings
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.models.product import Product
from app.services.product import ProductService, detail_key
from tests.conftest import API, auth, login


@pytest_asyncio.fixture
async def rds():
    """直接用测试库的 Redis 连接做键级断言（settings.REDIS_URL 已在 conftest 指向 db 1）。"""
    client = from_url(settings.REDIS_URL, decode_responses=True)
    try:
        yield client
    finally:
        await client.aclose()


async def _scan(rds, prefix: str) -> set[str]:
    return {k async for k in rds.scan_iter(match=f"{prefix}*", count=200)}


async def _create_product(client, token: str, title: str) -> int:
    resp = await client.post(
        f"{API}/products",
        headers=auth(token),
        json={"title": title, "price": 10.0, "stock": 5, "category": "其他"},
    )
    assert resp.json()["code"] == 0, resp.text
    return resp.json()["data"]["id"]


# ======================= 第一层：精确失效 =======================
async def test_precise_invalidation_only_removes_affected_keys(client, rds):
    """写操作只该删掉被改商品的详情键 + 全部列表键，其它详情键原样保留。"""
    alice = await login(client, "alice", "123456")
    untouched = await _create_product(client, alice, "缓存测试-不受影响")
    mutated = await _create_product(client, alice, "缓存测试-将被修改")

    # 把两个商品的详情都读进缓存，同时造出列表缓存
    await client.get(f"{API}/products/{untouched}")
    await client.get(f"{API}/products/{mutated}")
    await client.get(f"{API}/products", params={"page_size": 3})

    cached = await _scan(rds, "product:detail:")
    assert detail_key(untouched) in cached
    assert detail_key(mutated) in cached
    assert await _scan(rds, "product:list:"), "列表缓存应已建立"

    resp = await client.patch(
        f"{API}/products/{mutated}", headers=auth(alice), json={"price": 66.0}
    )
    assert resp.json()["code"] == 0

    remaining = await _scan(rds, "product:detail:")
    assert detail_key(mutated) not in remaining, "被修改商品的详情缓存必须失效"
    assert detail_key(untouched) in remaining, (
        "未受影响商品的详情缓存不该被删 —— 这正是精确失效相对全量删除的核心收益"
    )
    assert not await _scan(rds, "product:list:"), (
        "列表键由查询条件 MD5 生成、无法反推，只能整体失效"
    )


# ======================= 第二层：对账补偿 =======================
async def test_reconcile_is_noop_when_cache_consistent(client, rds):
    """精确失效正常工作时，对账是一条无副作用的心跳：扫得到变更，但删不到东西。"""
    alice = await login(client, "alice", "123456")
    pid = await _create_product(client, alice, "缓存测试-对账零副作用")
    await client.get(f"{API}/products/{pid}")

    # 前置：清空商品缓存，排除前面用例留下的详情键对 fixed 的干扰
    async for key in rds.scan_iter(match="product:*", count=200):
        await rds.delete(key)

    since = utcnow() - timedelta(seconds=1)
    resp = await client.patch(
        f"{API}/products/{pid}", headers=auth(alice), json={"price": 21.0}
    )
    assert resp.json()["code"] == 0

    async with SessionLocal() as session:
        _, changed, fixed = await ProductService(session).reconcile_once(since)

    assert changed >= 1, "应该扫到刚才这次修改"
    assert fixed == 0, "缓存已被精确失效清掉，对账不该再删到任何键"
    assert detail_key(pid) not in await _scan(rds, "product:detail:")


async def test_reconcile_fixes_detail_key_left_behind(client, rds):
    """模拟"某次写操作漏调了缓存失效"，对账应该把漏网的详情键找出来清掉。"""
    alice = await login(client, "alice", "123456")
    pid = await _create_product(client, alice, "缓存测试-对账纠偏")
    await client.get(f"{API}/products/{pid}")
    assert detail_key(pid) in await _scan(rds, "product:detail:")

    since = utcnow() - timedelta(seconds=1)

    # 绕过 Service 直接改库：version 变了、updated_at 被刷新，但缓存没人清 —— 脏数据成立
    async with SessionLocal() as session:
        await session.execute(
            update(Product)
            .where(Product.id == pid)
            .values(price=999.0, version=Product.version + 1)
        )
        await session.commit()

    assert detail_key(pid) in await _scan(rds, "product:detail:"), (
        "前置条件：脏缓存确实还活着"
    )

    async with SessionLocal() as session:
        _, changed, fixed = await ProductService(session).reconcile_once(since)

    assert changed >= 1, "对账应该发现这个商品发生过变更"
    assert fixed >= 1, "对账应该删掉这个漏网的详情键"
    assert detail_key(pid) not in await _scan(rds, "product:detail:"), (
        "对账之后脏缓存不该再存在"
    )


# ======================= 时间戳语义 =======================
async def test_view_count_does_not_touch_updated_at(client):
    """浏览量自增不该刷新 updated_at —— 否则对账会把每次浏览都当成数据变更。"""
    alice = await login(client, "alice", "123456")
    pid = await _create_product(client, alice, "缓存测试-浏览量语义")

    async with SessionLocal() as session:
        before = await session.get(Product, pid)
        stamp_before = before.updated_at

    # 窥探两次（走读路径，会 increment_view）
    await client.get(f"{API}/products/{pid}")
    await client.get(f"{API}/products/{pid}")

    async with SessionLocal() as session:
        after = await session.get(Product, pid)
        assert after.view_count > before.view_count, "浏览量应该涨了"
        assert after.updated_at == stamp_before, (
            "浏览量属于统计字段，不该影响 updated_at"
        )
