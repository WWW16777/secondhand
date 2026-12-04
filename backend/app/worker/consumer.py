"""事件消费者：订阅业务事件并异步写站内信。

生产者（下单 / 支付 / 发货等接口）只负责 publish，不阻塞请求；
消费者在后台把事件落成站内信，实现业务解耦与削峰填谷。

幂等保护：以 event_id 做去重，避免 Kafka 重投递导致重复通知。
"""
from __future__ import annotations

from app.core.logging import get_logger
from app.db.session import SessionLocal
from app.infra.broker import MessageBroker
from app.infra.cache import get_cache
from app.models.message import MessageCategory
from app.repositories.message import MessageRepository
from app.schemas.events import (
    TOPIC_ORDER,
    TOPIC_PRODUCT,
    DomainEvent,
    EventType,
    topic_name,
)

logger = get_logger(__name__)

IDEMPOTENT_PREFIX = "event:handled:"
IDEMPOTENT_TTL = 3600


async def _already_handled(event_id: str) -> bool:
    """是否**已经成功处理过**这个事件。

    注意语义：这里的键只在 ``session.commit()`` **之后**才写入（见 ``_mark_handled``）。
    最早一版是"进函数就先 ``set nx`` 抢占"，那样处理失败（数据库抖动、字段缺失
    KeyError）时键已经写进去了，Kafka 重投递会被直接 return —— 事件永久丢失。
    改完之后是 at-least-once：宁可重复处理一次，也不能静默吞掉。
    """
    cache = get_cache()
    return await cache.get(f"{IDEMPOTENT_PREFIX}{event_id}") is not None


async def _mark_handled(event_id: str) -> None:
    """处理成功后打幂等标记。标记失败只记日志：重复通知的代价远小于丢通知。"""
    try:
        await get_cache().set(f"{IDEMPOTENT_PREFIX}{event_id}", "1", ex=IDEMPOTENT_TTL)
    except Exception:  # noqa: BLE001 幂等标记写失败不该影响已经落库的站内信
        logger.warning("幂等标记写入失败：event_id=%s", event_id, exc_info=True)


def register_consumers(broker: MessageBroker) -> None:
    """把消费者挂载到 broker 上（必须在 broker.start() 之前调用）。"""
    order_topic = topic_name(TOPIC_ORDER)
    product_topic = topic_name(TOPIC_PRODUCT)
    broker.subscribe(order_topic, handle_order_event)
    broker.subscribe(product_topic, handle_product_event)
    logger.info("已注册事件消费者：%s, %s", order_topic, product_topic)


async def handle_order_event(event: DomainEvent) -> None:
    if await _already_handled(event.event_id):
        return

    # 复制一份并补齐关键键：生产端事件结构变化 / 旧消息重放时，下面直接下标取值
    # 会 KeyError。而消费者现在"处理失败就不提交位点"，一条毒消息会把整个分区卡死，
    # 所以缺关键字段的事件直接标记跳过。
    p = dict(event.payload)
    p.setdefault("seller_id", None)
    p.setdefault("buyer_id", None)
    if p["seller_id"] is None or p["buyer_id"] is None:
        logger.error("订单事件缺少 buyer_id/seller_id，已跳过：%s", event.event_id)
        await _mark_handled(event.event_id)
        return

    order_id = p.get("order_id")
    title = p.get("product_title", "商品")
    order_no = p.get("order_no", "")

    async with SessionLocal() as session:
        repo = MessageRepository(session)

        if event.event_type == EventType.ORDER_CREATED:
            await repo.add(
                p["seller_id"],
                f"您的商品「{title}」有新订单",
                f"买家 {p.get('buyer_name', '')} 已下单（订单号 {order_no}，"
                f"金额 ¥{p.get('amount', 0)}），请留意买家付款。",
                category=MessageCategory.ORDER,
                ref_id=order_id,
            )

        elif event.event_type == EventType.ORDER_PAID:
            await repo.add(
                p["seller_id"],
                f"订单 {order_no} 买家已付款",
                f"商品「{title}」已收到货款 ¥{p.get('amount', 0)}，请尽快发货。",
                category=MessageCategory.ORDER,
                ref_id=order_id,
            )
            await repo.add(
                p["buyer_id"],
                f"订单 {order_no} 付款成功",
                f"您已成功支付 ¥{p.get('amount', 0)}，等待卖家发货。",
                category=MessageCategory.ORDER,
                ref_id=order_id,
            )

        elif event.event_type == EventType.ORDER_SHIPPED:
            await repo.add(
                p["buyer_id"],
                f"订单 {order_no} 卖家已发货",
                f"商品「{title}」已发货，收到货后请及时确认收货。",
                category=MessageCategory.ORDER,
                ref_id=order_id,
            )

        elif event.event_type == EventType.ORDER_COMPLETED:
            await repo.add(
                p["seller_id"],
                f"订单 {order_no} 已完成",
                f"交易完成，¥{p.get('amount', 0)} 已结算（模拟）。感谢您的使用！",
                category=MessageCategory.ORDER,
                ref_id=order_id,
            )
            await repo.add(
                p["buyer_id"],
                f"订单 {order_no} 交易完成",
                f"商品「{title}」交易已完成，感谢您的购买！",
                category=MessageCategory.ORDER,
                ref_id=order_id,
            )

        elif event.event_type == EventType.ORDER_CANCELLED:
            for uid in {p.get("buyer_id"), p.get("seller_id")}:
                if uid:
                    await repo.add(
                        uid,
                        f"订单 {order_no} 已取消",
                        f"商品「{title}」的订单已被 {p.get('operator', '对方')} 取消，"
                        f"库存已释放。",
                        category=MessageCategory.ORDER,
                        ref_id=order_id,
                    )

        await session.commit()
    # 落库成功之后才打幂等标记（顺序反了会丢消息，见 _already_handled 的注释）
    await _mark_handled(event.event_id)


async def handle_product_event(event: DomainEvent) -> None:
    if await _already_handled(event.event_id):
        return

    p = dict(event.payload)
    p.setdefault("seller_id", None)
    if p["seller_id"] is None:
        logger.error("商品事件缺少 seller_id，已跳过：%s", event.event_id)
        await _mark_handled(event.event_id)
        return

    product_id = p.get("product_id")
    title = p.get("title", "商品")

    async with SessionLocal() as session:
        repo = MessageRepository(session)

        if event.event_type == EventType.PRODUCT_PUBLISHED:
            tip = "已按预约时间自动上架" if p.get("scheduled") else "发布成功"
            await repo.add(
                p["seller_id"],
                f"商品「{title}」{tip}",
                f"当前售价 ¥{p.get('price', 0)}，祝您早日售出！",
                category=MessageCategory.PRODUCT,
                ref_id=product_id,
            )

        elif event.event_type == EventType.PRODUCT_SOLD_OUT:
            await repo.add(
                p["seller_id"],
                f"商品「{title}」已售罄",
                "该商品库存已为 0，已自动停止出售。",
                category=MessageCategory.PRODUCT,
                ref_id=product_id,
            )

        elif event.event_type == EventType.PRODUCT_OFF_SHELF:
            await repo.add(
                p["seller_id"],
                f"商品「{title}」已下架",
                "您已将该商品下架，可在「我的商品」中重新上架。",
                category=MessageCategory.PRODUCT,
                ref_id=product_id,
            )

        elif event.event_type == EventType.PRODUCT_REMOVED:
            await repo.add(
                p["seller_id"],
                f"商品「{title}」因违规被下架",
                f"下架原因：{p.get('reason', '违反平台规则')}。如有疑问请联系平台客服。",
                category=MessageCategory.PRODUCT,
                ref_id=product_id,
            )

        await session.commit()
    await _mark_handled(event.event_id)
