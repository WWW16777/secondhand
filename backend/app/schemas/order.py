"""订单相关的请求 / 响应模型。"""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.models.order import OrderStatus


class OrderCreate(BaseModel):
    product_id: int = Field(gt=0)
    remark: str = Field(default="", max_length=200)


class OrderAction(BaseModel):
    """订单流转（付款 / 发货 / 完成 / 取消）请求体。"""

    remark: str = Field(default="", max_length=200)


class OrderStatusLogOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    from_status: str
    to_status: str
    operator_id: int | None = None
    remark: str = ""
    created_at: datetime


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    order_no: str
    product_id: int
    product_title: str = ""
    product_price: float = 0.0
    buyer_id: int
    buyer_name: str = ""
    seller_id: int
    seller_name: str = ""
    amount: float
    status: OrderStatus
    status_text: str = ""
    paid_at: datetime | None = None
    remark: str = ""
    created_at: datetime


class OrderDetailOut(OrderOut):
    logs: list[OrderStatusLogOut] = Field(default_factory=list)
