"""商品数据访问：复杂筛选、联合索引、JSONB 标签查询、乐观锁扣减库存。"""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import ColumnElement, and_, func, or_, select, text, update

from app.models.product import Product, ProductStatus
from app.schemas.product import ProductQuery
from app.repositories.base import BaseRepository

# 允许排序的字段白名单，避免 SQL 注入
SORTABLE: dict[str, ColumnElement] = {
    "created_at": Product.created_at,
    "price": Product.price,
    "view_count": Product.view_count,
    "id": Product.id,
}

# 对账单轮最多扫多少个变更商品。超过这个数说明积压了很多变更（长时间宕机 /
# 批量导入），此时水位线**不能**推到区间末尾，否则被截断的那部分永远扫不到。
CHANGED_SCAN_LIMIT = 1000


class ProductRepository(BaseRepository[Product]):
    model = Product

    # ------------------------------------------------------------------
    def _build_criteria(self, query: ProductQuery) -> list[ColumnElement]:
        criteria: list[ColumnElement] = []
        if query.keyword:
            like = f"%{query.keyword}%"
            criteria.append(
                or_(Product.title.ilike(like), Product.description.ilike(like))
            )
        if query.category:
            criteria.append(Product.category == query.category)
        if query.status is not None:
            criteria.append(Product.status == query.status)
        if query.seller_id is not None:
            criteria.append(Product.seller_id == query.seller_id)
        if query.min_price is not None:
            criteria.append(Product.price >= query.min_price)
        if query.max_price is not None:
            criteria.append(Product.price <= query.max_price)

        if query.tag:
            # PostgreSQL JSONB 的 ? 存在操作符：判断数组里是否有该标签，
            # 配合 GIN 索引可避免全表扫描（等价于 tags @> '["标签"]'）
            criteria.append(Product.tags.op("?")(query.tag))
        return criteria

    @staticmethod
    def _order_clause(sort: str) -> ColumnElement:
        desc = sort.startswith("-")
        field = sort.lstrip("-")
        column = SORTABLE.get(field)
        if column is None:
            # 非法字段（拼错、注入串、空串）整条退回默认排序。
            # 不能写成 ``SORTABLE.get(field, Product.created_at)`` 再套方向：
            # ``?sort=;drop`` 不以 - 开头，那样会得到 created_at **ASC**，
            # 和默认的 -created_at 方向相反——排序静默翻转，比报错更难发现。
            return Product.created_at.desc()
        return column.desc() if desc else column.asc()

    # ------------------------------------------------------------------
    async def paginate(self, query: ProductQuery) -> tuple[list[Product], int]:
        criteria = self._build_criteria(query)
        total = await self.count(*criteria)

        stmt = (
            select(Product)
            .where(*criteria)
            .order_by(self._order_clause(query.sort), Product.id.desc())
            .limit(query.page_size)
            .offset((query.page - 1) * query.page_size)
        )
        items = list((await self.session.execute(stmt)).scalars().all())
        return items, total

    async def list_due_scheduled(self, now: datetime) -> list[Product]:
        """找出到点需要自动上架的预约商品。"""
        stmt = select(Product).where(
            and_(
                Product.status == ProductStatus.SCHEDULED,
                Product.publish_at.is_not(None),
                Product.publish_at <= now,
            )
        )
        return list((await self.session.execute(stmt)).scalars().all())

    async def increment_view(self, product_id: int) -> None:
        """浏览量 +1（**不刷新** ``updated_at``）。

        ``updated_at`` 的语义是"商品数据最后一次被**业务**修改"，而浏览量只是
        统计字段、走的是读路径。如果这条 UPDATE 顺带把 ``updated_at`` 刷新了，
        缓存对账任务就会把每一次浏览都误判成数据变更 —— 热门商品的详情缓存会被
        反复清掉，缓存等于白做。

        所以这里必须**绕过 ORM 的 ``onupdate``**，直接走原生 SQL。注意一个实测
        结论：用 Core 的 ``update().values(updated_at=Product.updated_at)``
        **不管用** —— SQLAlchemy 在编译 SET 子句时仍会把这个列注册的 ``onupdate``
        覆盖上去，时间戳照样被刷新。只有绕过 ORM 的语句编译才拦得住。
        """
        await self.session.execute(
            text(
                f"UPDATE {Product.__tablename__} "
                "SET view_count = view_count + 1 WHERE id = :pid"
            ),
            {"pid": product_id},
        )

    async def list_changed_between(
        self, since: datetime, until: datetime, *, limit: int = CHANGED_SCAN_LIMIT
    ) -> list[tuple[int, datetime]]:
        """取 ``(since, until]`` 区间内被改动过的商品 ``(id, updated_at)``，供缓存对账用。

        只 select 主键和变更时间，不把整行拉回内存——对账只关心"哪些商品动过"，
        不关心改成什么样。**必须带回 updated_at**：扫描被 limit 截断时，
        调用方要靠最后一条的时间来推进水位线，而不是直接跳到 ``until``。
        """
        stmt = (
            select(Product.id, Product.updated_at)
            .where(Product.updated_at > since, Product.updated_at <= until)
            .order_by(Product.updated_at)
            .limit(limit)
        )
        rows = (await self.session.execute(stmt)).all()
        return [(int(row[0]), row[1]) for row in rows]

    async def decrement_stock(
        self, product_id: int, expected_version: int, *, amount: int = 1
    ) -> bool:
        """乐观锁扣减库存。

        ``UPDATE ... SET stock = stock - 1, version = version + 1
        WHERE id = ? AND version = ? AND stock >= 1``

        只有版本号匹配且库存充足才会成功（rowcount == 1），
        这是"防超卖"的最后一道数据库层保障。
        """
        stmt = (
            update(Product)
            .where(
                Product.id == product_id,
                Product.version == expected_version,
                Product.stock >= amount,
            )
            .values(stock=Product.stock - amount, version=Product.version + 1)
        )
        result = await self.session.execute(stmt)
        return result.rowcount == 1

    async def restore_stock(self, product_id: int, amount: int = 1) -> None:
        await self.session.execute(
            update(Product)
            .where(Product.id == product_id)
            .values(stock=Product.stock + amount, version=Product.version + 1)
        )

    async def update_status_if(
        self, product_id: int, from_status: ProductStatus, to_status: ProductStatus
    ) -> bool:
        stmt = (
            update(Product)
            .where(Product.id == product_id, Product.status == from_status)
            .values(status=to_status, version=Product.version + 1)
        )
        return (await self.session.execute(stmt)).rowcount == 1

    async def refresh(self, product: Product) -> Product:
        await self.session.refresh(product)
        return product

    async def category_stats(self) -> list[tuple[str, int]]:
        stmt = (
            select(Product.category, func.count(Product.id))
            .where(Product.status == ProductStatus.ON_SALE)
            .group_by(Product.category)
            .order_by(func.count(Product.id).desc())
        )
        return [(row[0], int(row[1])) for row in (await self.session.execute(stmt)).all()]
