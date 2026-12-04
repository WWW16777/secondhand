"""初始化种子数据：管理员、演示用户与示例商品。

仅在用户表为空时执行，方便本地/容器首次启动即可演示。
"""
from __future__ import annotations

from app.core.logging import get_logger
from app.core.security import hash_password
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.models.product import Product, ProductStatus
from app.models.user import User
from app.repositories.user import UserRepository

logger = get_logger(__name__)

DEMO_PASSWORD = "123456"

DEMO_PRODUCTS = [
    ("iPhone 13 128G 午夜色", "国行自用，电池健康 92%，无维修。", 2899.00, "数码",
     ["苹果", "二手手机", "九成新"]),
    ("罗技 MX Master 3S 鼠标", "618 买多了，全新未拆封。", 549.00, "数码",
     ["罗技", "全新", "办公"]),
    ("宜家 MARKUS 人体工学椅", "自提，成色良好，无破损。", 380.00, "家居",
     ["宜家", "人体工学", "同城自提"]),
    ("考研数学复习全书（2026版）", "只做了前两章，其余全新。", 45.00, "图书",
     ["考研", "数学", "九成新"]),
    ("捷安特 ATX 660 山地车", "骑行约 200 公里，链条刚保养。", 1150.00, "运动",
     ["自行车", "捷安特", "同城自提"]),
    ("小米空气净化器 4 Pro", "换新了，成色好，滤芯还剩 60%。", 620.00, "家居",
     ["小米", "净化器"]),
]


async def seed_data() -> None:
    async with SessionLocal() as session:
        users = UserRepository(session)
        if await users.count() > 0:
            return

        # 演示账号的邮箱直接标记为已验证：否则"找回密码"在演示环境里走不通
        # （验证码只发给已验证邮箱，这是防止用别人邮箱注册后重置他人密码的关键）
        verified_at = utcnow()
        admin = User(
            username="admin",
            email="admin@example.com",
            nickname="平台管理员",
            hashed_password=hash_password("admin123"),
            is_admin=True,
            email_verified_at=verified_at,
        )
        alice = User(
            username="alice",
            email="alice@example.com",
            nickname="爱丽丝",
            hashed_password=hash_password(DEMO_PASSWORD),
            email_verified_at=verified_at,
        )
        bob = User(
            username="bob",
            email="bob@example.com",
            nickname="鲍勃",
            hashed_password=hash_password(DEMO_PASSWORD),
            email_verified_at=verified_at,
        )
        session.add_all([admin, alice, bob])
        await session.flush()

        for title, desc, price, category, tags in DEMO_PRODUCTS:
            session.add(
                Product(
                    seller_id=alice.id,
                    title=title,
                    description=desc,
                    price=price,
                    category=category,
                    tags=tags,
                    stock=1,
                    status=ProductStatus.ON_SALE,
                )
            )
        await session.commit()

    logger.info("=" * 68)
    logger.info("已初始化演示数据：")
    logger.info("  管理员  admin / admin123")
    logger.info("  用户    alice / %s  、  bob / %s", DEMO_PASSWORD, DEMO_PASSWORD)
    logger.info("  示例商品 %d 件（均为 alice 发布）", len(DEMO_PRODUCTS))
    logger.info("=" * 68)
