"""订单模型与订单状态机枚举。"""
from __future__ import annotations

import enum
from datetime import datetime
from decimal import Decimal

from sqlalchemy import Enum as SAEnum
from sqlalchemy import DateTime, ForeignKey, Index, Integer, Numeric, String, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin, utcnow


class OrderStatus(str, enum.Enum):
    PENDING_PAYMENT = "pending_payment"  # 待付款
    PAID = "paid"                        # 已付款
    SHIPPED = "shipped"                  # 已发货
    COMPLETED = "completed"              # 已完成
    CANCELLED = "cancelled"              # 已取消


# 订单状态机：key 为当前状态，value 为允许流转到的状态集合
ORDER_STATE_MACHINE: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PENDING_PAYMENT: {OrderStatus.PAID, OrderStatus.CANCELLED},
    OrderStatus.PAID: {OrderStatus.SHIPPED, OrderStatus.CANCELLED},
    OrderStatus.SHIPPED: {OrderStatus.COMPLETED},
    OrderStatus.COMPLETED: set(),
    OrderStatus.CANCELLED: set(),
}

# 状态中文名，便于前端与站内信展示
ORDER_STATUS_TEXT: dict[OrderStatus, str] = {
    OrderStatus.PENDING_PAYMENT: "待付款",
    OrderStatus.PAID: "已付款",
    OrderStatus.SHIPPED: "已发货",
    OrderStatus.COMPLETED: "已完成",
    OrderStatus.CANCELLED: "已取消",
}


class Order(Base, TimestampMixin):
    __tablename__ = "orders"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    order_no: Mapped[str] = mapped_column(String(40), unique=True, index=True)

    # buyer_id / seller_id 不单独建索引：两个联合索引的最左前缀已覆盖
    # status 单列也不建：唯一的按状态查询是 count_by_status 的全表聚合，走索引反而更慢
    product_id: Mapped[int] = mapped_column(
        ForeignKey("products.id", ondelete="CASCADE"), index=True
    )
    buyer_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))
    seller_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))

    amount: Mapped[Decimal] = mapped_column(Numeric(10, 2))
    status: Mapped[OrderStatus] = mapped_column(
        SAEnum(
            OrderStatus,
            name="order_status",
            native_enum=False,
            create_constraint=True,
            values_callable=lambda e: [m.value for m in e],
            length=20,
            validate_strings=True,
        ),
        default=OrderStatus.PENDING_PAYMENT,
    )
    paid_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    remark: Mapped[str] = mapped_column(String(200), default="")

    product = relationship("Product", lazy="joined")
    buyer = relationship("User", foreign_keys=[buyer_id], lazy="joined")
    seller = relationship("User", foreign_keys=[seller_id], lazy="joined")
    logs = relationship(
        "OrderStatusLog",
        back_populates="order",
        lazy="raise",
        cascade="all, delete-orphan",
        order_by="OrderStatusLog.id",
    )

    __table_args__ = (
        Index("ix_order_buyer_status", "buyer_id", "status"),
        Index("ix_order_seller_status", "seller_id", "status"),
        # 同一买家对同一商品只允许一个"进行中"订单。
        # 必须是**部分**唯一索引：把已取消的也算进去的话，用户取消一次就再也买不了。
        # 这是"重复下单"的最后一道防线 —— 应用层的状态检查挡不住并发 + 重试。
        Index(
            "uq_order_buyer_product_active",
            "buyer_id",
            "product_id",
            unique=True,
            postgresql_where=text("status <> 'cancelled'"),
        ),
    )

    @property
    def status_text(self) -> str:
        return ORDER_STATUS_TEXT[self.status]

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Order id={self.id} no={self.order_no} status={self.status}>"


class OrderStatusLog(Base):
    """订单状态流转日志，记录每一次状态机迁移。"""

    __tablename__ = "order_status_logs"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    order_id: Mapped[int] = mapped_column(
        ForeignKey("orders.id", ondelete="CASCADE"), index=True
    )
    from_status: Mapped[str] = mapped_column(String(20), default="")
    to_status: Mapped[str] = mapped_column(String(20))
    operator_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    remark: Mapped[str] = mapped_column(String(200), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)

    order = relationship("Order", back_populates="logs", lazy="raise")

    def __repr__(self) -> str:  # pragma: no cover
        return f"<OrderStatusLog {self.from_status}->{self.to_status}>"
