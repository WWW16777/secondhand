"""后台调度器：定期把到点的"预约发布"商品自动上架。"""
from __future__ import annotations

import asyncio

from app.core.config import settings
from app.core.logging import get_logger
from app.db.session import SessionLocal
from app.infra.lock import DistributedLock
from app.services.product import ProductService

logger = get_logger(__name__)


async def _publish_loop(stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            async with SessionLocal() as session:
                # 多副本部署时只有一个实例能做这件事。
                # 不加锁的后果不是"重复上架"（状态已经被改成 on_sale），
                # 而是**重复发事件**：两个进程都读到同一批 scheduled 商品，
                # 都 emit PRODUCT_PUBLISHED，卖家会收到两条"已上架"通知。
                lock = DistributedLock(
                    "scheduler:publish",
                    ttl=max(settings.SCHEDULER_INTERVAL_SECONDS * 2, 10),
                    wait=0,  # 抢不到就跳过这一轮，不排队
                )
                if await lock.acquire():
                    try:
                        service = ProductService(session)
                        await service.publish_scheduled()
                    finally:
                        await lock.release()
                else:
                    logger.debug("预约发布任务由其它实例持有，本轮跳过")
        except Exception:  # noqa: BLE001 调度器必须长期存活，异常只记录不退出
            logger.exception("预约发布调度异常")

        try:
            await asyncio.wait_for(
                stop_event.wait(), timeout=settings.SCHEDULER_INTERVAL_SECONDS
            )
        except asyncio.TimeoutError:
            continue


def start_scheduler() -> tuple[asyncio.Task, asyncio.Event]:
    stop_event = asyncio.Event()
    task = asyncio.create_task(_publish_loop(stop_event), name="scheduled-publisher")
    logger.info("预约发布调度器已启动，间隔 %ss", settings.SCHEDULER_INTERVAL_SECONDS)
    return task, stop_event


async def stop_scheduler(task: asyncio.Task, stop_event: asyncio.Event) -> None:
    stop_event.set()
    task.cancel()
    try:
        await task
    except (asyncio.CancelledError, Exception):  # noqa: BLE001
        pass
