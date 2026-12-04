"""订单数据访问。"""
from __future__ import annotations

from sqlalchemy import func, select, update
from sqlalchemy.orm import selectinload

from app.models.order import Order, OrderStatus, OrderStatusLog
from app.repositories.base import BaseRepository


class OrderRepository(BaseRepository[Order]):
    model = Order

    async def get_detail(self, order_id: int) -> Order | None:
        stmt = (
            select(Order)
            .where(Order.id == order_id)
            .options(selectinload(Order.logs))
            .execution_options(populate_existing=True)
        )
        return (await self.session.execute(stmt)).scalars().first()

    async def get_by_no(self, order_no: str) -> Order | None:
        return await self.find_one(Order.order_no == order_no)

    async def list_by_user(
        self,
        user_id: int,
        *,
        role: str = "buyer",
        status: OrderStatus | None = None,
        page: int = 1,
        page_size: int = 10,
    ) -> tuple[list[Order], int]:
        column = Order.buyer_id if role == "buyer" else Order.seller_id
        criteria = [column == user_id]
        if status is not None:
            criteria.append(Order.status == status)

        total = await self.count(*criteria)
        stmt = (
            select(Order)
            .where(*criteria)
            .order_by(Order.id.desc())
            .limit(page_size)
            .offset((page - 1) * page_size)
        )
        items = list((await self.session.execute(stmt)).scalars().all())
        return items, total

    async def transition_status(
        self, order_id: int, from_status: OrderStatus, to_status: OrderStatus
    ) -> bool:
        """条件更新订单状态：只有库里当前仍是 ``from_status`` 才算流转成功。

        状态机在内存里校验过，但两个并发请求可能同时读到同一个旧状态
        （用户双击"支付"、前端重试）。把"比对 + 写入"合成一条 UPDATE，
        第二个请求的 rowcount 就是 0，由 service 转成 409，
        而不是两边都成功、写两条一样的流转日志、发两次事件。
        """
        stmt = (
            update(Order)
            .where(Order.id == order_id, Order.status == from_status)
            .values(status=to_status)
        )
        return (await self.session.execute(stmt)).rowcount == 1

    async def add_log(
        self,
        order_id: int,
        from_status: str,
        to_status: str,
        operator_id: int | None,
        remark: str = "",
    ) -> None:
        self.session.add(
            OrderStatusLog(
                order_id=order_id,
                from_status=from_status,
                to_status=to_status,
                operator_id=operator_id,
                remark=remark,
            )
        )
        await self.session.flush()

    async def count_by_status(self) -> dict[str, int]:
        stmt = select(Order.status, func.count(Order.id)).group_by(Order.status)
        return {
            (row[0].value if hasattr(row[0], "value") else str(row[0])): int(row[1])
            for row in (await self.session.execute(stmt)).all()
        }
