"""商品服务：发布、预约发布、编辑、下架、违规下架、缓存。"""
from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import ConflictError, ForbiddenError, NotFoundError
from app.core.logging import get_logger
from app.db.base import utcnow
from app.infra.broker import publish_best_effort
from app.infra.cache import CacheBackend, get_cache, jitter_ttl
from app.infra.lock import DistributedLock
from app.models.product import PRODUCT_STATUS_TEXT, Product, ProductStatus
from app.models.user import User
from app.repositories.product import CHANGED_SCAN_LIMIT, ProductRepository
from app.schemas.events import DomainEvent, EventType
from app.schemas.product import ProductCreate, ProductOut, ProductQuery, ProductUpdate
from app.services.converters import product_to_out

logger = get_logger(__name__)

CACHE_PREFIX = "product:"
LIST_PREFIX = "product:list:"
DETAIL_TTL = settings.CACHE_TTL_SECONDS
LIST_TTL = 15

# 空值哨兵（缓存穿透防护）。
# 为什么不能直接缓存 JSON 的 "null"：``json.loads("null")`` 也返回 None，
# 和"缓存未命中"的返回值长得一模一样，等于没缓存，请求照样每次都打到数据库。
# 用一个真实数据绝不会出现的字符串当哨兵，读取时先比对它即可。
NULL_SENTINEL = "__NULL__"

# 非公开状态：还在预约中（没到发布点）、卖家自己下架、管理员违规下架。
# 这三个状态的商品不该出现在陌生人的视野里，只有卖家本人和管理员能看。
_PRIVATE_STATUSES: frozenset[ProductStatus] = frozenset(
    {ProductStatus.SCHEDULED, ProductStatus.OFF_SHELF, ProductStatus.REMOVED}
)


def can_view(status: ProductStatus, seller_id: int, viewer: User | None) -> bool:
    """``viewer`` 能否看到这件商品。纯函数，不碰库、不碰缓存，方便单测。

    - 公开状态（on_sale / reserved / sold）：谁都能看
    - 非公开状态：游客不能看；登录用户只能看**自己发布的**；管理员全可见
    """
    if status not in _PRIVATE_STATUSES:
        return True
    if viewer is None:
        return False
    return viewer.is_admin or viewer.id == seller_id


def detail_key(product_id: int) -> str:
    """商品详情缓存键。

    抽成函数是为了让"读路径写缓存"与"写路径删缓存"永远指向同一个 key，
    避免两边字面量写歪导致缓存永远删不掉。
    """
    return f"{CACHE_PREFIX}detail:{product_id}"


class ProductService:
    def __init__(self, session: AsyncSession, cache: CacheBackend | None = None) -> None:
        self.session = session
        self.repo = ProductRepository(session)
        self.cache = cache or get_cache()

    # --------------------------- 缓存失效 ---------------------------
    async def invalidate(self, *product_ids: int) -> int:
        """商品发生写操作后失效缓存，返回被删掉的键数量。

        **两层策略**（刻意只留两层，讲得清才站得住）：

        1. **精确失效**（本方法，写路径同步执行）——删被改商品的详情键
           ``product:detail:{id}``，再把列表缓存整体删掉。
        2. **定时对账**（``worker/cache_reconciler.py``，后台异步）——按
           ``updated_at`` 水位线增量扫描数据库，删掉漏网的详情键。它是第一层
           失败或遗漏时的兜底。

        为什么列表只能"整体删"、不能精确删：列表 key 是**查询条件的 MD5**
        （``product:list:{hash}``），改动一件商品会影响哪些列表是**算不出来**的
        ——任意关键词、分类、价格区间的组合都可能命中它，没有反查路径。所以真正
        能精确失效的只有详情键。

        缓存清理失败**故意不抛**：写操作此时已经提交，让缓存异常把一次成功的
        业务操作变成 500 只会制造更大的不一致。这里只记 WARNING 放行，残留的
        脏键由对账任务在下一轮扫出来清掉 —— 这个闭环就是第二层存在的理由。
        """
        removed = 0
        try:
            if product_ids:
                removed += await self.cache.delete(*(detail_key(i) for i in product_ids))
            removed += await self.cache.delete_prefix(LIST_PREFIX)
        except Exception:  # noqa: BLE001 缓存清理失败不该拖垮已经提交的写操作
            logger.warning("商品缓存失效失败，残留脏键交由对账任务兜底", exc_info=True)
        return removed

    @staticmethod
    def _list_cache_key(query: ProductQuery) -> str:
        raw = query.model_dump_json()
        digest = hashlib.md5(raw.encode("utf-8")).hexdigest()[:16]
        return f"{CACHE_PREFIX}list:{digest}"

    # --------------------------- 缓存对账 ---------------------------
    async def reconcile_once(self, since: datetime) -> tuple[datetime, int, int]:
        """跑一轮缓存对账：纠正 ``since`` 之后变更过、但缓存里可能还留着的脏数据。

        返回 ``(新水位, 变更商品数, 被纠正的键数)``。

        水位取的是**本轮扫描开始的时刻**，而不是扫描结束时刻：扫描期间新产生的
        变更会自然落到下一轮的 ``(since, until]`` 区间里，不会被"推进水位"吃掉。

        例外：本轮扫描被 ``CHANGED_SCAN_LIMIT`` 截断了（积压了很多变更），
        此时**不能**把水位推到 ``until`` —— 被截掉的那部分会永远落在区间之外。
        这种情况只把水位推进到最后一条变更的时间，下一轮接着扫。
        """
        until = utcnow()
        rows = await self.repo.list_changed_between(since, until)
        if not rows:
            return until, 0, 0
        fixed = await self._reconcile_caches([pid for pid, _ in rows])
        watermark = until if len(rows) < CHANGED_SCAN_LIMIT else rows[-1][1]
        return watermark, len(rows), fixed

    async def _reconcile_caches(self, product_ids: list[int]) -> int:
        """删掉这些商品的详情缓存，返回实际删除的键数。

        正常情况下这是一条**无副作用的心跳**：精确失效若已生效，这些键早就不存在，
        delete 只会返回 0。一旦删到了非 0，说明确有写操作漏调了失效——此时连带清空
        列表缓存（列表里的旧快照同样不可信），并打 WARNING 留痕。这个计数就是缓存
        健康度的可观测指标。
        """
        removed = await self.cache.delete(*(detail_key(i) for i in product_ids))
        if removed:
            removed += await self.cache.delete_prefix(LIST_PREFIX)
            logger.warning(
                "缓存对账纠正了 %d 个本应失效的键（本区间内共有 %d 个商品发生变更）",
                removed,
                len(product_ids),
            )
        return removed

    # ----------------------------- 发布 -----------------------------
    async def create(self, seller: User, data: ProductCreate) -> ProductOut:
        now = utcnow()
        publish_at = data.publish_at
        if publish_at is not None and publish_at.tzinfo is None:
            publish_at = publish_at.replace(tzinfo=timezone.utc)

        scheduled = publish_at is not None and publish_at > now
        product = Product(
            seller_id=seller.id,
            title=data.title,
            description=data.description,
            price=data.price,
            category=data.category,
            tags=data.tags,
            images=data.images,
            stock=data.stock,
            status=ProductStatus.SCHEDULED if scheduled else ProductStatus.ON_SALE,
            publish_at=publish_at if scheduled else None,
        )
        product.seller = seller  # 直接关联，避免异步下触发懒加载
        await self.repo.add(product)
        await self.session.commit()

        if scheduled:
            logger.info("商品 #%s 已预约于 %s 发布", product.id, publish_at)
        else:
            await self._emit(
                EventType.PRODUCT_PUBLISHED,
                {
                    "product_id": product.id,
                    "seller_id": seller.id,
                    "title": product.title,
                    "price": float(product.price),
                },
            )
        await self.invalidate(product.id)
        return product_to_out(product)

    # ----------------------------- 编辑 -----------------------------
    async def update(
        self, product_id: int, user: User, data: ProductUpdate
    ) -> ProductOut:
        product = await self._get_owned(product_id, user)
        if product.status == ProductStatus.REMOVED:
            raise ConflictError("违规下架的商品不可编辑")

        for field, value in data.model_dump(exclude_unset=True).items():
            if value is not None:
                setattr(product, field, value)
        product.version += 1
        await self.session.commit()
        await self.invalidate(product_id)
        return product_to_out(product)

    # ----------------------------- 查询 -----------------------------
    async def list_products(
        self, query: ProductQuery, viewer: User | None = None
    ) -> tuple[list[ProductOut], int]:
        # 查询条件本身就是一个越权入口：``?status=removed`` 能把全站违规下架的商品
        # 翻出来，``?status=scheduled`` 能提前看到别人还没发布的商品。
        # 挡在查库之前 —— 被拒的请求既不打数据库，也不会污染列表缓存。
        if query.status is not None and query.status in _PRIVATE_STATUSES:
            if viewer is None or not (viewer.is_admin or query.seller_id == viewer.id):
                raise ForbiddenError("该状态的商品仅卖家本人或管理员可见")

        key = self._list_cache_key(query)
        cached = await self.cache.get(key)
        if cached:
            payload = json.loads(cached)
            return (
                [ProductOut.model_validate(i) for i in payload["items"]],
                payload["total"],
            )

        items, total = await self.repo.paginate(query)
        outs = [product_to_out(p) for p in items]
        await self.cache.set(
            key,
            json.dumps(
                {"items": [o.model_dump(mode="json") for o in outs], "total": total},
                ensure_ascii=False,
            ),
            # 列表键是被 delete_prefix 整批删掉后一波回填的，TTL 必须抖动，
            # 否则这一整批会在同一秒集体过期
            ex=jitter_ttl(LIST_TTL),
        )
        return outs, total

    async def get_detail(self, product_id: int, viewer: User | None = None) -> ProductOut:
        """商品详情对外入口：取到数据后统一判可见性。

        校验放在最外层、而不是只放在查库路径上 —— 缓存命中的请求根本不经过
        查库那段代码，只在 ``_load_and_fill`` 里判断等于给缓存留了个后门。
        """
        out = await self._get_detail_cached(product_id, viewer)
        if not can_view(out.status, out.seller_id, viewer):
            # 故意用 404 而不是 403：403 等于确认"这个 id 存在，只是你看不到"，
            # 违规下架的商品连"存在"这件事都不该被陌生人确认。
            raise NotFoundError("商品不存在")
        return out

    async def _get_detail_cached(
        self, product_id: int, viewer: User | None = None
    ) -> ProductOut:
        """商品详情：缓存 → 分布式锁 → 双检 → 查库 → 回填。

        三层保护叠在一起的**顺序不能换**：

        1. **先查缓存**。命中空值哨兵直接 404，连数据库都不碰 —— 缓存穿透防护
           生效的地方。
        2. **未命中就拿锁**，只放一个请求去查库，其余请求的 DB 查询被省掉 ——
           缓存击穿防护。
        3. **拿到锁必须先双检缓存**。等锁期间前一个持锁者很可能已经回填了；
           不双检就变成"N 个请求排队、逐个查库"，只是把并发改成了串行，
           数据库压力一点没少。
        4. **空值只在锁内写**。若先写空值再拿锁，锁内的双检会读到空值直接 404，
           把恰好刚被创建的数据判死。
        """
        key = detail_key(product_id)

        cached = await self.cache.get(key)
        if cached is not None:
            return self._decode_detail(cached)

        # 读路径**不能**用 ``async with``：它的 __aenter__ 抢不到锁会抛 ConflictError，
        # 那是给写操作设计的语义。读请求抢不到锁应该降级直查，而不是给用户 409。
        lock = DistributedLock(
            f"product:detail:{product_id}",
            ttl=settings.CACHE_LOCK_TTL_SECONDS,
            wait=settings.CACHE_LOCK_WAIT_SECONDS,
            cache=self.cache,
        )
        if await lock.acquire():
            try:
                cached = await self.cache.get(key)  # 双检
                if cached is not None:
                    return self._decode_detail(cached)
                return await self._load_and_fill(product_id, key, viewer)
            finally:
                # 回填完成后才释放，否则释放瞬间进来的请求会看到空缓存、再去查一次库
                try:
                    await lock.release()
                except Exception:  # noqa: BLE001
                    # 释放失败不能覆盖掉真正的业务异常；锁有 TTL，最坏情况 5s 后自愈
                    logger.warning("释放缓存锁失败：product_id=%s", product_id, exc_info=True)

        # 没抢到锁：持锁者通常几毫秒内就回填完了，短暂自旋比直接查库便宜。
        # 等不到就降级直查 —— 锁是优化手段、不是正确性保证，宁可多一次 DB 查询，
        # 也不能让一次正常读请求失败。
        for _ in range(3):
            await asyncio.sleep(0.05)
            cached = await self.cache.get(key)
            if cached is not None:
                return self._decode_detail(cached)
        logger.warning("抢锁失败且缓存未回填，降级直查数据库：product_id=%s", product_id)
        return await self._load_and_fill(product_id, key, viewer)

    async def _load_and_fill(
        self, product_id: int, key: str, viewer: User | None = None
    ) -> ProductOut:
        """查库并回填缓存；库里也没有就回填空值哨兵 —— 穿透防护的写入口。"""
        product = await self.repo.get(product_id)
        if product is None:
            await self._set_cache(key, NULL_SENTINEL, settings.CACHE_NULL_TTL_SECONDS)
            raise NotFoundError("商品不存在")

        # 在自增浏览量之前挡掉：否则陌生人猜 id 就能给一件已被违规下架的商品刷浏览量。
        # 这里**不写空值哨兵** —— 卖家本人还要看它，哨兵会把他一起判成 404。
        if not can_view(product.status, product.seller_id, viewer):
            raise NotFoundError("商品不存在")

        await self.repo.increment_view(product_id)
        await self.session.commit()

        # 注意：**不要**把这次自增写在 ORM 实体上（``product.view_count += 1``）。
        # 那会让实体变脏，请求结束时 ``get_session`` 的兜底 commit 会把它 flush
        # 出去，触发 ``updated_at`` 的 onupdate —— 缓存对账就会把每一次浏览都
        # 误判成业务变更。DB 里的自增已由上面那条原子 UPDATE 完成，这里只把
        # 返回值同步给调用方即可。
        out = product_to_out(product)
        out.view_count += 1
        await self._set_cache(
            key, json.dumps(out.model_dump(mode="json"), ensure_ascii=False), DETAIL_TTL
        )
        return out

    @staticmethod
    def _decode_detail(cached: str) -> ProductOut:
        """还原缓存内容；哨兵值直接转成 404。"""
        if cached == NULL_SENTINEL:
            raise NotFoundError("商品不存在")
        return ProductOut.model_validate(json.loads(cached))

    async def _set_cache(self, key: str, value: str, ttl: int) -> None:
        """写缓存（带 TTL 抖动）；失败只记日志、不抛。

        缓存是加速层不是数据源：写缓存失败不该让一个本来能正常查到的商品变成 500。
        """
        try:
            await self.cache.set(key, value, ex=jitter_ttl(ttl))
        except Exception:  # noqa: BLE001
            logger.warning("写缓存失败：key=%s", key, exc_info=True)

    async def get_model(self, product_id: int) -> Product:
        product = await self.repo.get(product_id)
        if product is None:
            raise NotFoundError("商品不存在")
        return product

    # ----------------------------- 下架 -----------------------------
    async def off_shelf(self, product_id: int, user: User) -> ProductOut:
        product = await self._get_owned(product_id, user)
        if product.status not in (ProductStatus.ON_SALE, ProductStatus.SCHEDULED):
            raise ConflictError(
                f"商品当前状态为[{PRODUCT_STATUS_TEXT[product.status]}]，无法下架"
            )
        product.status = ProductStatus.OFF_SHELF
        product.version += 1
        await self.session.commit()
        await self.invalidate(product_id)
        await self._emit(
            EventType.PRODUCT_OFF_SHELF,
            {"product_id": product.id, "seller_id": product.seller_id, "title": product.title},
        )
        return product_to_out(product)

    async def relist(self, product_id: int, user: User) -> ProductOut:
        product = await self._get_owned(product_id, user)
        if product.status != ProductStatus.OFF_SHELF:
            raise ConflictError("只有已下架的商品才能重新上架")
        if product.stock < 1:
            raise ConflictError("库存为 0，无法上架")
        product.status = ProductStatus.ON_SALE
        product.version += 1
        await self.session.commit()
        await self.invalidate(product_id)
        return product_to_out(product)

    async def remove_by_admin(self, product_id: int, admin: User, reason: str) -> ProductOut:
        """管理员违规下架商品（认证授权模块的权限控制点）。"""
        product = await self.repo.get(product_id)
        if product is None:
            raise NotFoundError("商品不存在")
        if product.status == ProductStatus.REMOVED:
            raise ConflictError("该商品已被下架")

        product.status = ProductStatus.REMOVED
        product.version += 1
        await self.session.commit()
        await self.invalidate(product_id)
        await self._emit(
            EventType.PRODUCT_REMOVED,
            {
                "product_id": product.id,
                "seller_id": product.seller_id,
                "title": product.title,
                "reason": reason,
                "operator": admin.username,
            },
        )
        logger.warning("管理员 %s 违规下架商品 #%s：%s", admin.username, product.id, reason)
        return product_to_out(product)

    # --------------------------- 预约发布 ---------------------------
    async def publish_scheduled(self) -> int:
        """把到点的预约商品自动上架，返回处理数量（由后台调度器调用）。"""
        products = await self.repo.list_due_scheduled(utcnow())
        for product in products:
            product.status = ProductStatus.ON_SALE
            product.version += 1
        if not products:
            return 0

        await self.session.commit()
        await self.invalidate(*(p.id for p in products))
        for product in products:
            await self._emit(
                EventType.PRODUCT_PUBLISHED,
                {
                    "product_id": product.id,
                    "seller_id": product.seller_id,
                    "title": product.title,
                    "price": float(product.price),
                    "scheduled": True,
                },
            )
        logger.info("预约发布：%d 个商品已自动上架", len(products))
        return len(products)

    # ----------------------------- 统计 -----------------------------
    async def categories(self) -> list[dict]:
        stats = await self.repo.category_stats()
        return [{"category": c, "count": n} for c, n in stats]

    # ----------------------------- 内部 -----------------------------
    async def _get_owned(self, product_id: int, user: User) -> Product:
        product = await self.repo.get(product_id)
        if product is None:
            raise NotFoundError("商品不存在")
        if product.seller_id != user.id and not user.is_admin:
            raise ForbiddenError("只能操作自己发布的商品")
        return product

    @staticmethod
    async def _emit(event_type: EventType, payload: dict) -> None:
        # 事务已提交，事件只能"尽力而为"：发布失败不能把成功的写操作变成 500
        await publish_best_effort(DomainEvent(event_type=event_type, payload=payload))
