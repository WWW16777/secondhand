"""ORM 对象 -> Pydantic 响应对象的转换。

集中处理派生字段（卖家昵称、状态中文名等），避免散落在各处。
"""
from __future__ import annotations

from app.models.message import Message
from app.models.order import Order, OrderStatusLog
from app.models.product import PRODUCT_STATUS_TEXT, Product
from app.models.user import User
from app.schemas.message import MessageOut
from app.schemas.order import OrderDetailOut, OrderOut, OrderStatusLogOut
from app.schemas.product import ProductOut
from app.schemas.user import UserOut


def display_name(user: User | None) -> str:
    if user is None:
        return "未知用户"
    return user.nickname or user.username


def user_to_out(user: User) -> UserOut:
    return UserOut.model_validate(user)


def product_to_out(product: Product) -> ProductOut:
    return ProductOut(
        id=product.id,
        seller_id=product.seller_id,
        seller_name=display_name(product.seller),
        title=product.title,
        description=product.description,
        price=float(product.price),
        category=product.category,
        tags=list(product.tags or []),
        images=list(product.images or []),
        stock=product.stock,
        status=product.status,
        status_text=PRODUCT_STATUS_TEXT[product.status],
        publish_at=product.publish_at,
        view_count=product.view_count,
        created_at=product.created_at,
    )


def order_to_out(order: Order) -> OrderOut:
    return OrderOut(
        id=order.id,
        order_no=order.order_no,
        product_id=order.product_id,
        product_title=order.product.title if order.product else "",
        product_price=float(order.product.price) if order.product else 0.0,
        buyer_id=order.buyer_id,
        buyer_name=display_name(order.buyer),
        seller_id=order.seller_id,
        seller_name=display_name(order.seller),
        amount=float(order.amount),
        status=order.status,
        status_text=order.status_text,
        paid_at=order.paid_at,
        remark=order.remark,
        created_at=order.created_at,
    )


def order_log_to_out(log: OrderStatusLog) -> OrderStatusLogOut:
    return OrderStatusLogOut.model_validate(log)


def order_to_detail(order: Order) -> OrderDetailOut:
    base = order_to_out(order)
    return OrderDetailOut(
        **base.model_dump(),
        logs=[order_log_to_out(log) for log in (order.logs or [])],
    )


def message_to_out(message: Message) -> MessageOut:
    return MessageOut.model_validate(message)
