"""订单服务：下单（分布式锁 + 乐观锁防超卖）、订单状态机、模拟支付。"""
from __future__ import annotations

import uuid

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm.attributes import set_committed_value

from app.core.exceptions import (
    BusinessError,
    ConflictError,
    ForbiddenError,
    NotFoundError,
)
from app.core.logging import get_logger
from app.db.base import utcnow
from app.infra.broker import publish_best_effort
from app.infra.cache import CacheBackend, get_cache
from app.infra.lock import DistributedLock
from app.models.order import (
    ORDER_STATE_MACHINE,
    ORDER_STATUS_TEXT,
    Order,
    OrderStatus,
)
from app.models.product import PRODUCT_STATUS_TEXT, ProductStatus
from app.models.user import User
from app.repositories.order import OrderRepository
from app.repositories.product import ProductRepository
from app.schemas.events import DomainEvent, EventType
from app.schemas.order import OrderCreate, OrderOut
from app.services.converters import order_to_detail, order_to_out
from app.services.product import ProductService

logger = get_logger(__name__)


class OrderService:
    def __init__(self, session: AsyncSession, cache: CacheBackend | None = None) -> None:
        self.session = session
        self.orders = OrderRepository(session)
        self.products = ProductRepository(session)
        self.cache = cache or get_cache()

    async def _invalidate_product_cache(self, product_id: int) -> None:
        """订单流转改动/归还了商品库存或状态后，失效对应商品的缓存。

        复用 ``ProductService.invalidate``：全项目只有一处缓存失效实现，
        订单模块也走同一个入口，避免两边规则走歪。
        """
        await ProductService(self.session, cache=self.cache).invalidate(product_id)

    # -------------------------- 下单（防超卖） --------------------------
    async def create(self, buyer: User, data: OrderCreate) -> OrderOut:
        product = await self.products.get(data.product_id)
        if product is None:
            raise NotFoundError("商品不存在")
        if product.seller_id == buyer.id:
            raise BusinessError("不能购买自己发布的商品")

        # 第一道防线：分布式锁，避免同一商品被并发下单
        async with DistributedLock(
            f"product:{product.id}", ttl=10, wait=5, cache=self.cache
        ):
            await self.session.refresh(product)  # 拿到锁后重新读，拿到最新库存
            if product.status != ProductStatus.ON_SALE:
                raise ConflictError(
                    f"商品当前状态为[{PRODUCT_STATUS_TEXT[product.status]}]，无法下单"
                )
            if product.stock < 1:
                raise ConflictError("商品已售罄")

            # 第二道防线：乐观锁扣减库存（UPDATE ... WHERE version = ?）
            ok = await self.products.decrement_stock(product.id, product.version)
            if not ok:
                raise ConflictError("下单失败，库存已发生变化，请重试")

            await self.session.refresh(product)
            if product.stock <= 0:
                await self.products.update_status_if(
                    product.id, ProductStatus.ON_SALE, ProductStatus.RESERVED
                )
                await self.session.refresh(product)

            order = Order(
                order_no=self._gen_order_no(),
                product_id=product.id,
                buyer_id=buyer.id,
                seller_id=product.seller_id,
                amount=product.price,
                status=OrderStatus.PENDING_PAYMENT,
                remark=data.remark,
            )
            try:
                self.session.add(order)
                await self.session.flush()
            except IntegrityError as exc:
                # 兜住 ``uq_order_buyer_product_active``：同一买家对同一商品
                # 只允许一条进行中订单。并发的重复点击会在这一层被数据库拦下，
                # 两个请求都过得了上面的状态检查（商品还在售、库存也够）。
                await self.session.rollback()
                raise ConflictError("您已有该商品的进行中订单，请勿重复下单") from exc
            await self.orders.add_log(
                order.id, "", OrderStatus.PENDING_PAYMENT.value, buyer.id, "创建订单"
            )
            await self.session.commit()

        await self._invalidate_product_cache(order.product_id)
        await self._emit(
            EventType.ORDER_CREATED,
            {
                "order_id": order.id,
                "order_no": order.order_no,
                "buyer_id": buyer.id,
                "buyer_name": buyer.nickname or buyer.username,
                "seller_id": product.seller_id,
                "product_id": product.id,
                "product_title": product.title,
                "amount": float(order.amount),
            },
        )
        logger.info("下单成功 order_no=%s product=%s buyer=%s", order.order_no, product.id, buyer.id)
        return order_to_out(await self._reload(order.id))

    # ---------------------------- 模拟支付 ----------------------------
    async def pay(self, order_id: int, user: User, remark: str = "") -> OrderOut:
        order = await self._get_order(order_id)
        if order.buyer_id != user.id:
            raise ForbiddenError("只有买家可以付款")

        await self._transition(order, OrderStatus.PAID, user, remark or "模拟支付成功")
        order.paid_at = utcnow()
        await self.session.commit()
        await self._emit(
            EventType.ORDER_PAID,
            {
                "order_id": order.id,
                "order_no": order.order_no,
                "buyer_id": order.buyer_id,
                "seller_id": order.seller_id,
                "product_title": order.product.title if order.product else "",
                "amount": float(order.amount),
            },
        )
        logger.info("订单支付成功 order_no=%s", order.order_no)
        return order_to_out(await self._reload(order.id))

    # ------------------------------ 发货 ------------------------------
    async def ship(self, order_id: int, user: User, remark: str = "") -> OrderOut:
        order = await self._get_order(order_id)
        if order.seller_id != user.id and not user.is_admin:
            raise ForbiddenError("只有卖家可以发货")

        await self._transition(order, OrderStatus.SHIPPED, user, remark or "卖家已发货")
        await self.session.commit()
        await self._emit(
            EventType.ORDER_SHIPPED,
            {
                "order_id": order.id,
                "order_no": order.order_no,
                "buyer_id": order.buyer_id,
                "seller_id": order.seller_id,
                "product_title": order.product.title if order.product else "",
            },
        )
        return order_to_out(await self._reload(order.id))

    # ------------------------------ 完成 ------------------------------
    async def complete(self, order_id: int, user: User, remark: str = "") -> OrderOut:
        order = await self._get_order(order_id)
        if order.buyer_id != user.id:
            raise ForbiddenError("只有买家可以确认收货")

        await self._transition(order, OrderStatus.COMPLETED, user, remark or "买家确认收货")
        product = await self.products.get(order.product_id)
        if product is not None and product.stock <= 0:
            await self.products.update_status_if(
                product.id, product.status, ProductStatus.SOLD
            )
        await self.session.commit()
        await self._invalidate_product_cache(order.product_id)
        await self._emit(
            EventType.ORDER_COMPLETED,
            {
                "order_id": order.id,
                "order_no": order.order_no,
                "buyer_id": order.buyer_id,
                "seller_id": order.seller_id,
                "product_id": order.product_id,
                "product_title": order.product.title if order.product else "",
                "amount": float(order.amount),
            },
        )
        return order_to_out(await self._reload(order.id))

    # ------------------------------ 取消 ------------------------------
    async def cancel(self, order_id: int, user: User, remark: str = "") -> OrderOut:
        order = await self._get_order(order_id)
        if user.id not in (order.buyer_id, order.seller_id) and not user.is_admin:
            raise ForbiddenError("无权取消该订单")

        await self._transition(order, OrderStatus.CANCELLED, user, remark or "订单已取消")
        # 归还库存必须和"下单"用**同一把商品锁**。
        # 不加锁的后果：库存 1 的商品，A 刚下单（扣到 0、状态 RESERVED），
        # 与此同时 B 取消自己的旧订单把库存 +1 并 RESERVED→ON_SALE ——
        # A 的订单还在，商品却重新变成可买，第三个人再下单就是超卖。
        async with DistributedLock(
            f"product:{order.product_id}", ttl=10, wait=5, cache=self.cache
        ):
            product = await self.products.get(order.product_id)
            if product is not None:
                await self.products.restore_stock(product.id, 1)
                await self.session.refresh(product)
                if product.status in (ProductStatus.RESERVED, ProductStatus.SOLD):
                    await self.products.update_status_if(
                        product.id, product.status, ProductStatus.ON_SALE
                    )
            await self.session.commit()
        await self._invalidate_product_cache(order.product_id)
        await self._emit(
            EventType.ORDER_CANCELLED,
            {
                "order_id": order.id,
                "order_no": order.order_no,
                "buyer_id": order.buyer_id,
                "seller_id": order.seller_id,
                "product_title": order.product.title if order.product else "",
                "operator": user.nickname or user.username,
            },
        )
        return order_to_out(await self._reload(order.id))

    # ------------------------------ 查询 ------------------------------
    async def list_orders(
        self,
        user: User,
        *,
        role: str = "buyer",
        status: OrderStatus | None = None,
        page: int = 1,
        page_size: int = 10,
    ) -> tuple[list[OrderOut], int]:
        items, total = await self.orders.list_by_user(
            user.id, role=role, status=status, page=page, page_size=page_size
        )
        return [order_to_out(o) for o in items], total

    async def get_detail(self, order_id: int, user: User):
        order = await self._get_order(order_id)
        if (
            user.id not in (order.buyer_id, order.seller_id)
            and not user.is_admin
        ):
            raise ForbiddenError("无权查看该订单")
        return order_to_detail(order)

    # ------------------------------ 内部 ------------------------------
    async def _get_order(self, order_id: int) -> Order:
        order = await self.orders.get_detail(order_id)
        if order is None:
            raise NotFoundError("订单不存在")
        return order

    async def _reload(self, order_id: int) -> Order:
        order = await self.orders.get_detail(order_id)
        assert order is not None
        return order

    async def _transition(
        self,
        order: Order,
        to_status: OrderStatus,
        operator: User,
        remark: str = "",
    ) -> None:
        """订单状态机校验 + 落库流转日志。

        校验和写入必须是一个原子动作：用户双击"支付"时，两个请求都能读到
        ``pending_payment``，只看内存里的 ``order.status`` 会双双通过 ——
        结果两条 PAID 日志、两次 ORDER_PAID 事件（卖家收到两条"买家已付款"）。
        所以内存里先挡明显非法的流转（给准确报错），再用
        ``UPDATE ... WHERE status = ?`` 抢一次，抢输的一方拿 409。
        """
        current = order.status
        if to_status not in ORDER_STATE_MACHINE[current]:
            raise ConflictError(
                f"订单当前状态为[{ORDER_STATUS_TEXT[current]}]，"
                f"不允许变更为[{ORDER_STATUS_TEXT[to_status]}]"
            )
        if not await self.orders.transition_status(order.id, current, to_status):
            raise ConflictError("订单状态已发生变化，请刷新后重试")
        # Core 的 UPDATE 已经把库改好了，但 ORM 实体里仍是旧值。
        # 用 set_committed_value 同步而不是直接赋值：后者会把实体标脏，
        # 请求结束时兜底 commit 会再发一条一模一样的 UPDATE（连带刷新 updated_at）。
        set_committed_value(order, "status", to_status)
        await self.orders.add_log(
            order.id, current.value, to_status.value, operator.id, remark
        )

    @staticmethod
    def _gen_order_no() -> str:
        return f"SO{utcnow().strftime('%Y%m%d%H%M%S')}{uuid.uuid4().hex[:6].upper()}"

    @staticmethod
    async def _emit(event_type: EventType, payload: dict) -> None:
        # 事务已提交，事件只能"尽力而为"：发布失败不能把成功的下单/支付变成 500
        await publish_best_effort(DomainEvent(event_type=event_type, payload=payload))
