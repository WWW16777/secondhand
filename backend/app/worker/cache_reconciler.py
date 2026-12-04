"""缓存对账：定期扫描数据库，纠正"精确失效漏删"造成的缓存陈旧。
"""
from __future__ import annotations

import asyncio
from datetime import datetime

from app.core.config import settings
from app.core.logging import get_logger
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.services.product import ProductService

logger = get_logger(__name__)


async def _sleep_or_stop(stop_event: asyncio.Event, seconds: float) -> bool:
    """等待若干秒；期间收到停止信号则立即返回 True。"""
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)
        return True
    except asyncio.TimeoutError:
        return False


async def _reconcile_loop(stop_event: asyncio.Event) -> None:
    # 首轮只记录水位、不处理：没有上一轮水位，就无法界定"这段时间内改了什么"
    watermark: datetime = utcnow()

    while not stop_event.is_set():
        if await _sleep_or_stop(stop_event, settings.CACHE_RECONCILE_INTERVAL_SECONDS):
            return
        try:
            async with SessionLocal() as session:
                service = ProductService(session)
                new_watermark, changed, fixed = await service.reconcile_once(watermark)
                watermark = new_watermark
                if fixed:
                    logger.warning(
                        "缓存对账发现漏网：区间内 %d 个商品有过变更，纠正了 %d 个缓存键",
                        changed,
                        fixed,
                    )
                elif changed:
                    logger.debug(
                        "缓存对账：区间内 %d 个商品有变更，缓存均已失效（正常）", changed
                    )
        except Exception:  # noqa: BLE001 对账任务必须长期存活，异常只记录不退出
            logger.exception("缓存对账异常，水位不推进，下一轮重扫")


def start_cache_reconciler() -> tuple[asyncio.Task | None, asyncio.Event | None]:
    if not settings.CACHE_RECONCILE_ENABLED:
        logger.info("缓存对账任务已按配置关闭（CACHE_RECONCILE_ENABLED=false）")
        return None, None

    stop_event = asyncio.Event()
    task = asyncio.create_task(_reconcile_loop(stop_event), name="cache-reconciler")
    logger.info("缓存对账任务已启动，间隔 %ss", settings.CACHE_RECONCILE_INTERVAL_SECONDS)
    return task, stop_event


async def stop_cache_reconciler(
    task: asyncio.Task | None, stop_event: asyncio.Event | None
) -> None:
    if task is None:
        return
    if stop_event is not None:
        stop_event.set()
    task.cancel()
    try:
        await task
    except (asyncio.CancelledError, Exception):  # noqa: BLE001
        pass
