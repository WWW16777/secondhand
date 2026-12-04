"""商品模型。"""
from __future__ import annotations

import enum
from datetime import datetime
from decimal import Decimal

from sqlalchemy import Enum as SAEnum
from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class ProductStatus(str, enum.Enum):
    SCHEDULED = "scheduled"      # 预约发布，等待到点自动上架
    ON_SALE = "on_sale"          # 在售
    RESERVED = "reserved"        # 已被拍下，等待付款
    SOLD = "sold"                # 已售出
    OFF_SHELF = "off_shelf"      # 卖家主动下架
    REMOVED = "removed"          # 违规被管理员强制下架


# 状态中文名，便于前端与站内信展示
PRODUCT_STATUS_TEXT: dict[ProductStatus, str] = {
    ProductStatus.SCHEDULED: "预约中",
    ProductStatus.ON_SALE: "在售",
    ProductStatus.RESERVED: "已锁定",
    ProductStatus.SOLD: "已售出",
    ProductStatus.OFF_SHELF: "已下架",
    ProductStatus.REMOVED: "违禁下架",
}


class Product(Base, TimestampMixin):
    __tablename__ = "products"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    # seller_id 不单独建索引：ix_product_seller_status(seller_id, status) 的最左前缀已覆盖
    seller_id: Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"))

    # title 不加索引：列表查询是 ILIKE '%kw%'，前置通配符让 B-tree 完全失效
    title: Mapped[str] = mapped_column(String(120))
    description: Mapped[str] = mapped_column(Text, default="")
    price: Mapped[Decimal] = mapped_column(Numeric(10, 2))
    category: Mapped[str] = mapped_column(String(50), default="其他", index=True)

    # JSONB 标签：例如 ["数码", "九成新", "可小刀"]。
    # 直接用 PG 的 JSONB，不做"跨库降级"抽象——本项目只跑 PostgreSQL。
    tags: Mapped[list] = mapped_column(JSONB, default=list)

    # 商品图片（URL 列表）。二手交易里图片是转化的第一要素，
    # 但图片本身不放数据库：只存 URL，文件走 uploads 目录（生产换对象存储）。
    images: Mapped[list] = mapped_column(
        JSONB,
        default=list,
        # 和迁移保持一致：NOT NULL + '[]' 默认值。
        # 不这样写，给已有数据的表加这一列会因 NULL 违约失败。
        server_default=text("'[]'::jsonb"),
        nullable=False,
        comment="商品图片 URL 列表，最多 5 张",
    )

    # 库存，用于演示"分布式锁防超卖"
    stock: Mapped[int] = mapped_column(Integer, default=1)
    # 乐观锁版本号，配合 UPDATE ... WHERE version = ? 保证并发安全
    version: Mapped[int] = mapped_column(Integer, default=0)

    # 三个参数必须一起配：
    #   native_enum=False      → 落成 VARCHAR(20)，不建 PG 原生 TYPE（ALTER TYPE 太受限）
    #   create_constraint=True → 默认是 False，不显式打开就只是个裸 VARCHAR，写啥都能进
    #   values_callable=...    → 默认按枚举 name 存（ON_SALE），改成按 value 存（on_sale），
    #                            与 order_status_logs 里记录的流转字符串保持一致
    # 不单独建索引：ix_product_status_category(status, category) 的最左前缀已覆盖
    status: Mapped[ProductStatus] = mapped_column(
        SAEnum(
            ProductStatus,
            name="product_status",
            native_enum=False,
            create_constraint=True,
            values_callable=lambda e: [m.value for m in e],
            length=20,
            validate_strings=True,
        ),
        default=ProductStatus.ON_SALE,
    )
    # 预约发布时间（为空表示立即上架）
    publish_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    view_count: Mapped[int] = mapped_column(Integer, default=0)

    seller = relationship("User", back_populates="products", lazy="joined")

    # 联合索引：覆盖"按状态+分类筛选"与"按卖家+状态查我的商品"两个高频查询
    __table_args__ = (
        Index("ix_product_status_category", "status", "category"),
        Index("ix_product_seller_status", "seller_id", "status"),
        Index("ix_product_status_created", "status", "created_at"),
        # 缓存对账按 updated_at 水位线增量扫描，没有索引每次都要全表扫
        Index("ix_product_updated_at", "updated_at"),
        # 标签查询走 `tags ? 'x'`，只有 jsonb 的 GIN 索引能命中
        # 必须用默认的 jsonb_ops：jsonb_path_ops 只支持 @> / @? / @@，不认 ?
        Index("ix_product_tags_gin", "tags", postgresql_using="gin"),
        # 数据库层兜底：应用层校验可能被绕过（脚本、裸 SQL、将来新增的写路径）
        CheckConstraint("stock >= 0", name="ck_product_stock_nonneg"),
        CheckConstraint("price >= 0", name="ck_product_price_nonneg"),
    )

    @property
    def cover_tag(self) -> str:
        return self.tags[0] if self.tags else self.category

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Product id={self.id} title={self.title} status={self.status}>"
