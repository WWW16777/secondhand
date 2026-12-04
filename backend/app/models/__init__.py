"""ORM 模型统一导出，保证 Base.metadata 能收集到全部表。"""
from app.models.message import Message, MessageCategory
from app.models.order import Order, OrderStatus, OrderStatusLog
from app.models.product import Product, ProductStatus
from app.models.user import User

__all__ = [
    "User",
    "Product",
    "ProductStatus",
    "Order",
    "OrderStatus",
    "OrderStatusLog",
    "Message",
    "MessageCategory",
]
