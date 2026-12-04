"""并发防超卖测试：库存为 1 的商品被 10 个买家同时下单，只有 1 单成功。

验证两层保障：
1. Redis 分布式锁 —— 串行化同一商品的并发下单
2. 数据库乐观锁 UPDATE ... WHERE version = ? AND stock >= 1 —— 兜底防止库存被超扣
"""
from __future__ import annotations

import asyncio
import uuid

from sqlalchemy import select

from app.core.security import hash_password
from app.db.session import SessionLocal
from app.models.order import Order
from app.models.product import Product, ProductStatus
from app.models.user import User
from app.schemas.order import OrderCreate
from app.services.order import OrderService

BUYER_COUNT = 10


async def _create_seller_and_product() -> tuple[int, int]:
    async with SessionLocal() as session:
        seller = User(
            username=f"s{uuid.uuid4().hex[:10]}",
            email=f"{uuid.uuid4().hex[:10]}@test.com",
            nickname="秒杀卖家",
            hashed_password=hash_password("123456"),
        )
        session.add(seller)
        await session.flush()

        product = Product(
            seller_id=seller.id,
            title="秒杀商品（库存 1）",
            price=9.9,
            category="其他",
            tags=[],
            stock=1,
            status=ProductStatus.ON_SALE,
        )
        product.seller = seller
        session.add(product)
        await session.commit()
        return seller.id, product.id


async def _create_buyers(count: int) -> list[int]:
    async with SessionLocal() as session:
        users = [
            User(
                username=f"b{uuid.uuid4().hex[:10]}",
                email=f"{uuid.uuid4().hex[:10]}@test.com",
                nickname="买家",
                hashed_password=hash_password("123456"),
            )
            for _ in range(count)
        ]
        session.add_all(users)
        await session.commit()
        return [u.id for u in users]


async def _place_order(buyer_id: int, product_id: int) -> bool:
    async with SessionLocal() as session:
        buyer = await session.get(User, buyer_id)
        assert buyer is not None
        try:
            await OrderService(session).create(
                buyer, OrderCreate(product_id=product_id)
            )
            return True
        except Exception:  # noqa: BLE001 并发下失败是预期结果
            return False


async def test_anti_oversell_under_concurrency(client):  # noqa: ARG001 依赖 client 完成建表
    _, product_id = await _create_seller_and_product()
    buyer_ids = await _create_buyers(BUYER_COUNT)

    results = await asyncio.gather(
        *(_place_order(bid, product_id) for bid in buyer_ids)
    )

    assert sum(results) == 1, f"预期只有 1 单成功，实际 {sum(results)} 单"

    async with SessionLocal() as session:
        product = await session.get(Product, product_id)
        assert product is not None
        assert product.stock == 0, "库存不应被超扣为负数"

        orders = (
            await session.execute(
                select(Order).where(Order.product_id == product_id)
            )
        ).scalars().all()
        assert len(orders) == 1
