"""管理端服务：平台统计、用户管理、违规商品下架。"""
from __future__ import annotations

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import BusinessError, NotFoundError
from app.models.order import OrderStatus
from app.models.product import PRODUCT_STATUS_TEXT, Product, ProductStatus
from app.models.user import User
from app.repositories.order import OrderRepository
from app.repositories.product import ProductRepository
from app.repositories.user import UserRepository
from app.schemas.user import UserOut


class AdminService:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.users = UserRepository(session)
        self.products = ProductRepository(session)
        self.orders = OrderRepository(session)

    async def stats(self) -> dict:
        product_stats = {}
        for status in ProductStatus:
            product_stats[status.value] = await self.products.count(
                Product.status == status
            )
        return {
            "users": await self.users.count(),
            "products": product_stats,
            "orders": await self.orders.count_by_status(),
            "order_total": await self.orders.count(),
        }

    async def list_users(
        self, *, keyword: str | None = None, page: int = 1, page_size: int = 20
    ) -> tuple[list[UserOut], int]:
        criteria = []
        if keyword:
            like = f"%{keyword}%"
            criteria.append(or_(User.username.ilike(like), User.email.ilike(like)))

        total = await self.users.count(*criteria)
        stmt = (
            select(User)
            .where(*criteria)
            .order_by(User.id.desc())
            .limit(page_size)
            .offset((page - 1) * page_size)
        )
        users = list((await self.session.execute(stmt)).scalars().all())
        return [UserOut.model_validate(u) for u in users], total

    async def list_all_products(
        self,
        *,
        status: ProductStatus | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> tuple[list[Product], int]:
        criteria = []
        if status is not None:
            criteria.append(Product.status == status)
        total = await self.products.count(*criteria)
        stmt = (
            select(Product)
            .where(*criteria)
            .order_by(Product.id.desc())
            .limit(page_size)
            .offset((page - 1) * page_size)
        )
        return list((await self.session.execute(stmt)).scalars().all()), total

    async def set_user_active(self, user_id: int, active: bool) -> UserOut:
        user = await self.users.get(user_id)
        if user is None:
            raise NotFoundError("用户不存在")
        if user.is_admin:
            raise BusinessError("不能禁用管理员账号")
        user.is_active = active
        await self.session.commit()
        return UserOut.model_validate(user)

    async def status_text_of(self, status: ProductStatus) -> str:
        return PRODUCT_STATUS_TEXT[status]

    @staticmethod
    def order_status_options() -> list[dict]:
        return [{"value": s.value, "label": s.value} for s in OrderStatus]
