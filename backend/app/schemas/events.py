"""领域事件定义。

业务代码只负责 ``broker.publish(event)``，由消费者（Kafka 或进程内队列）
订阅后异步写站内信，实现业务解耦与削峰。
"""
from __future__ import annotations

import enum
import uuid
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

from app.core.config import settings


class EventType(str, enum.Enum):
    # 订单
    ORDER_CREATED = "order.created"
    ORDER_PAID = "order.paid"
    ORDER_SHIPPED = "order.shipped"
    ORDER_COMPLETED = "order.completed"
    ORDER_CANCELLED = "order.cancelled"
    # 商品
    PRODUCT_PUBLISHED = "product.published"
    PRODUCT_SOLD_OUT = "product.sold_out"
    PRODUCT_OFF_SHELF = "product.off_shelf"
    PRODUCT_REMOVED = "product.removed"


# 事件 -> Kafka topic 映射
TOPIC_ORDER = "secondhand.order.events"
TOPIC_PRODUCT = "secondhand.product.events"

EVENT_TOPIC: dict[EventType, str] = {
    EventType.ORDER_CREATED: TOPIC_ORDER,
    EventType.ORDER_PAID: TOPIC_ORDER,
    EventType.ORDER_SHIPPED: TOPIC_ORDER,
    EventType.ORDER_COMPLETED: TOPIC_ORDER,
    EventType.ORDER_CANCELLED: TOPIC_ORDER,
    EventType.PRODUCT_PUBLISHED: TOPIC_PRODUCT,
    EventType.PRODUCT_SOLD_OUT: TOPIC_PRODUCT,
    EventType.PRODUCT_OFF_SHELF: TOPIC_PRODUCT,
    EventType.PRODUCT_REMOVED: TOPIC_PRODUCT,
}

ALL_TOPICS = [TOPIC_ORDER, TOPIC_PRODUCT]


def topic_name(base: str) -> str:
    """给 topic 加上环境前缀。

    所有"订阅 / 发布 / 建 topic"的地方都必须走这个函数，不能直接用常量：
    否则测试环境下建的是 `test-*`，订阅的却是原名，消息永远收不到。
    """
    return f"{settings.KAFKA_TOPIC_PREFIX}{base}"


def all_topic_names() -> list[str]:
    return [topic_name(t) for t in ALL_TOPICS]


class DomainEvent(BaseModel):
    """领域事件信封。"""

    event_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    event_type: EventType
    occurred_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    payload: dict[str, Any] = Field(default_factory=dict)

    def topic(self) -> str:
        return topic_name(EVENT_TOPIC[self.event_type])
