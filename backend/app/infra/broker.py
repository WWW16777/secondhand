"""消息队列抽象层。

生产者只负责 ``publish``，消费者异步处理，两者通过 Kafka topic 解耦——
这是"提升响应速度与容错能力"的关键：下单接口不用等站内信写完才返回。

上层只依赖 ``MessageBroker`` 接口，当前唯一实现是 KafkaBroker。
"""
from __future__ import annotations

import abc
import asyncio
import json
from collections.abc import Awaitable, Callable

from app.core.config import settings
from app.core.logging import get_logger
from app.schemas.events import DomainEvent, all_topic_names

logger = get_logger(__name__)

Handler = Callable[[DomainEvent], Awaitable[None]]


class MessageBroker(abc.ABC):
    name: str = "broker"

    def __init__(self) -> None:
        self._handlers: dict[str, list[Handler]] = {}

    def subscribe(self, topic: str, handler: Handler) -> None:
        self._handlers.setdefault(topic, []).append(handler)

    async def _dispatch(self, topic: str, event: DomainEvent) -> bool:
        """分发给该 topic 的所有订阅者，返回**是否全部成功**。

        返回 bool 是为了让 ``_consume`` 决定提交不提交位点：处理失败的位点一旦
        提交，这条消息就永久丢了（连重投递的机会都没有）。
        """
        ok = True
        for handler in self._handlers.get(topic, []):
            try:
                await handler(event)
            except Exception:  # noqa: BLE001 单个消费者失败不影响其它消费者
                ok = False
                logger.exception("事件处理失败 topic=%s event=%s", topic, event.event_type)
        return ok

    @abc.abstractmethod
    async def start(self) -> None: ...

    @abc.abstractmethod
    async def stop(self) -> None: ...

    @abc.abstractmethod
    async def publish(self, topic: str, event: DomainEvent) -> None: ...

    async def healthcheck(self) -> bool:
        """依赖探活，供 ``/health`` 使用。基类默认认为可用。"""
        return True


class KafkaBroker(MessageBroker):
    """基于 Kafka 的消息队列实现。"""

    name = "kafka"

    def __init__(self, bootstrap_servers: str, group_id: str) -> None:
        super().__init__()
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self._producer = None
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        await self._ensure_topics()

        from aiokafka import AIOKafkaProducer

        producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",      # 等所有 ISR 落盘，避免 broker 抖动丢事件
            linger_ms=5,     # 5ms 内的小批量合并，提高吞吐
        )
        await producer.start()
        self._producer = producer

        for topic in self._handlers:
            self._tasks.append(asyncio.create_task(self._consume(topic), name=f"kafka-{topic}"))
        logger.info(
            "消息队列后端：Kafka(%s)，消费组=%s，topics=%s",
            self.bootstrap_servers,
            self.group_id,
            list(self._handlers),
        )

    async def _ensure_topics(self) -> None:
        """幂等创建业务 topic（已存在就忽略）。"""
        from aiokafka.admin import AIOKafkaAdminClient, NewTopic
        from aiokafka.errors import TopicAlreadyExistsError

        admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap_servers)
        await admin.start()
        try:
            await admin.create_topics(
                [NewTopic(name=t, num_partitions=3, replication_factor=1) for t in all_topic_names()],
                validate_only=False,
            )
        except TopicAlreadyExistsError:
            pass
        except Exception as exc:  # noqa: BLE001 依赖 broker 自动建 topic 时忽略
            logger.warning("创建 topic 失败（可能已开启自动创建）：%s", exc)
        finally:
            await admin.close()

    async def _consume(self, topic: str) -> None:
        from aiokafka import AIOKafkaConsumer

        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="earliest",
            # 关掉自动提交：位点必须在"事件真的处理完（站内信已落库）"之后才提交。
            # 自动提交是定时批量提交的，处理器还没跑完也可能被提交 ——
            # 进程此刻崩掉，这条消息就再也不会被投递了。
            enable_auto_commit=False,
        )
        await consumer.start()
        # 单条消息的失败次数。看起来"处理失败就 seek 回去重试"很安全，
        # 但遇到**永远处理不了**的消息（外键指向不存在的用户、字段缺失、
        # 逻辑 bug）就会无限重试，整个分区从此不再前进 —— 后面所有正常消息都被堵死。
        # 所以重试要有上限，超了就记 ERROR 跳过（等价于最小的死信处理）。
        attempts: dict[tuple[int, int], int] = {}
        try:
            async for msg in consumer:
                try:
                    event = DomainEvent.model_validate(msg.value)
                except Exception:  # noqa: BLE001
                    logger.exception("非法事件消息，已跳过：%s", msg.value)
                    # 毒消息：跳过并提交，否则它会永远卡在分区头部无限重投
                    await consumer.commit()
                    continue

                offset_key = (msg.partition, msg.offset)
                if await self._dispatch(topic, event):
                    attempts.pop(offset_key, None)
                    try:
                        await consumer.commit()
                    except Exception:  # noqa: BLE001
                        # 提交失败不能让消费任务整个死掉：位点没提交，下一轮会
                        # 重新投递这条消息，处理器有幂等键，重复一次没有副作用。
                        logger.warning(
                            "提交消费位点失败，消息会被重复投递（处理器幂等）：topic=%s",
                            topic,
                            exc_info=True,
                        )
                else:
                    attempts[offset_key] = attempts.get(offset_key, 0) + 1
                    if attempts[offset_key] >= settings.KAFKA_MAX_HANDLE_ATTEMPTS:
                        attempts.pop(offset_key, None)
                        logger.error(
                            "消息连续处理失败 %d 次，跳过以免阻塞分区：topic=%s "
                            "partition=%s offset=%s event=%s id=%s",
                            settings.KAFKA_MAX_HANDLE_ATTEMPTS,
                            topic,
                            msg.partition,
                            msg.offset,
                            event.event_type,
                            event.event_id,
                        )
                        # commit 会把位点推到这条消息之后，分区才能继续前进
                        await consumer.commit()
                        continue

                    # 处理失败：必须把**内存里的消费位点**拨回这条消息。
                    # 只"不提交"是不够的 —— position 已经前进，后面某次成功的
                    # commit 会把这一条一起提交掉，等于还是丢了。
                    from aiokafka import TopicPartition

                    try:
                        await consumer.seek(
                            TopicPartition(msg.topic, msg.partition), msg.offset
                        )
                    except Exception:  # noqa: BLE001 再均衡期间可能 seek 失败
                        logger.warning("回退消费位点失败：topic=%s", topic, exc_info=True)
                    # 停 1s 是防止"依赖持续不可用"时空转刷日志
                    await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            pass
        finally:
            await consumer.stop()

    async def publish(self, topic: str, event: DomainEvent) -> None:
        if self._producer is None:
            raise RuntimeError("Kafka 生产者未启动，无法发布事件")
        await self._producer.send_and_wait(
            topic,
            event.model_dump(mode="json"),
            # 按聚合根分区：同一订单/同一商品的事件落到同一分区，分区内严格有序。
            # 不传 key 时 aiokafka 按轮询分发，同一订单的 created/paid/shipped
            # 可能进不同分区并行消费，消费者看到的顺序就乱了。
            key=self._partition_key(event),
        )

    @staticmethod
    def _partition_key(event: DomainEvent) -> bytes | None:
        payload = event.payload
        for field in ("order_id", "product_id", "user_id"):
            value = payload.get(field)
            if value not in (None, ""):
                return str(value).encode()
        return None

    async def healthcheck(self) -> bool:
        """Kafka 探活：生产者在、消费协程没死、元数据拉得回来。

        只判断 ``_producer is not None`` 是不够的 —— 进程活着但 TCP 已断的情况
        下生产者对象还在，元数据请求会失败。所以真正打一次 broker。
        """
        producer = self._producer
        if producer is None or any(t.done() for t in self._tasks):
            return False
        try:
            await asyncio.wait_for(producer.client.fetch_all_metadata(), timeout=1.0)
            return True
        except Exception:  # noqa: BLE001 探活失败只返回 False，不抛
            return False

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        self._tasks.clear()

        producer, self._producer = self._producer, None
        if producer is not None:
            try:
                await producer.stop()
            except Exception:  # noqa: BLE001 半初始化状态下 stop 可能抛错，忽略即可
                logger.debug("Kafka producer 关闭异常（可忽略）", exc_info=True)


# ----------------------------- 单例工厂 -----------------------------
_broker: MessageBroker | None = None

# Kafka 容器 healthcheck 通过 ≠ 客户端立刻可用：topic leader 与 group coordinator
# 的元数据还在传播，此时 start() 会抛 NotLeaderForPartition /
# GroupCoordinatorNotAvailable。所以带上指数退避重试。
KAFKA_START_ATTEMPTS = 5
KAFKA_START_BACKOFF_CAP = 8.0


def get_broker() -> MessageBroker:
    global _broker
    if _broker is None:
        if not settings.KAFKA_BOOTSTRAP_SERVERS.strip():
            raise RuntimeError("未配置 KAFKA_BOOTSTRAP_SERVERS，无法建立消息队列连接")
        _broker = KafkaBroker(settings.KAFKA_BOOTSTRAP_SERVERS, settings.KAFKA_GROUP_ID)
    return _broker


async def start_broker_with_retry() -> MessageBroker:
    """启动 broker，带退避重试；重试仍失败就把异常抛出去。

    这里刻意不做降级：宁可启动失败，也不要"服务在跑、事件却永远发不出去"——
    后者要等到用户发现收不到站内信才暴露。
    """
    broker = get_broker()
    for attempt in range(1, KAFKA_START_ATTEMPTS + 1):
        try:
            await broker.start()
            if attempt > 1:
                logger.info("Kafka 在第 %d 次尝试后就绪", attempt)
            return broker
        except Exception as exc:  # noqa: BLE001
            logger.warning("Kafka 启动失败（第 %d/%d 次）：%s", attempt, KAFKA_START_ATTEMPTS, exc)
            await broker.stop()  # 清掉半初始化状态，避免重试时状态叠加
            if attempt == KAFKA_START_ATTEMPTS:
                raise RuntimeError(
                    f"Kafka 连续 {KAFKA_START_ATTEMPTS} 次启动失败"
                    f"（{settings.KAFKA_BOOTSTRAP_SERVERS}）：{exc}"
                ) from exc
            await asyncio.sleep(min(2 ** (attempt - 1), KAFKA_START_BACKOFF_CAP))
    raise AssertionError("unreachable")  # pragma: no cover


async def close_broker() -> None:
    global _broker
    if _broker is not None:
        await _broker.stop()
        _broker = None


PUBLISH_ATTEMPTS = 3


async def publish_event(event: DomainEvent) -> None:
    """按事件类型自动路由到对应 topic，带少量重试；**最终失败会抛异常**。

    注意：事件是在业务事务 **提交之后** 才发布的，所以这里重试仍失败会抛异常、
    但已提交的数据不会回滚。真正严谨的做法是本地消息表（事务性发件箱）——
    事件与业务数据同事务落库，再由后台任务投递，见 README 的取舍说明。

    业务写路径**不要直接调用这个函数**，用 ``publish_best_effort``：
    把「写成功」变成 500 会让用户重复提交，代价比丢一条通知大得多。
    """
    broker = get_broker()
    for attempt in range(1, PUBLISH_ATTEMPTS + 1):
        try:
            await broker.publish(event.topic(), event)
            return
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "事件发布失败（第 %d/%d 次）type=%s：%s",
                attempt,
                PUBLISH_ATTEMPTS,
                event.event_type,
                exc,
            )
            if attempt == PUBLISH_ATTEMPTS:
                raise
            await asyncio.sleep(0.2 * attempt)


async def publish_best_effort(event: DomainEvent) -> bool:
    """业务写操作提交后使用：发布失败只记 ERROR，**绝不向调用方抛异常**。

    为什么不能抛：``OrderService.create`` 先 commit、再发事件。如果这里把异常放上去，
    用户看到 500 会以为下单失败并重试 —— 订单其实已经落库，结果是同一买家下两单、
    库存多扣。丢一条站内信是可观测、可补偿的问题；骗用户重复提交是会造脏数据的问题。

    返回是否成功，方便调用方打点或写补偿记录。
    """
    try:
        await publish_event(event)
        return True
    except Exception:  # noqa: BLE001
        logger.error(
            "事件发布最终失败，业务数据已提交，仅丢通知：type=%s id=%s",
            event.event_type,
            event.event_id,
            exc_info=True,
        )
        return False
