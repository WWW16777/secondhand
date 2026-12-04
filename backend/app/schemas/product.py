"""商品相关的请求 / 响应模型。"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.core.config import settings
from app.models.product import ProductStatus

_IMAGE_URL_MAX = 500


def _clean_images(v: list[str]) -> list[str]:
    """校验图片地址：只接受本站上传路径或 http(s) 外链，去重并保序。

    不收 ``javascript:`` / ``data:`` / 相对路径穿越：这些都会被前端直接塞进
    ``<img src>``，是存储型 XSS 的常见入口。
    """
    cleaned: list[str] = []
    for raw in v:
        url = raw.strip()
        if not url or len(url) > _IMAGE_URL_MAX:
            continue
        if not (
            url.startswith(f"{settings.UPLOAD_URL_PREFIX}/")
            or url.startswith("https://")
            or url.startswith("http://")
        ):
            raise ValueError("图片地址必须是本站上传路径或 http(s) 链接")
        if url not in cleaned:
            cleaned.append(url)
    if len(cleaned) > settings.PRODUCT_MAX_IMAGES:
        raise ValueError(f"最多 {settings.PRODUCT_MAX_IMAGES} 张图片")
    return cleaned


class ProductCreate(BaseModel):
    title: str = Field(min_length=1, max_length=120)
    description: str = Field(default="", max_length=2000)
    # 金额用 Decimal 而不是 float：float 在传输/解析阶段就会丢精度
    # （0.1 + 0.2 != 0.3），钱不能拿来做二进制浮点运算。
    price: Decimal = Field(
        gt=0, le=9_999_999, max_digits=10, decimal_places=2, description="价格（元，两位小数）"
    )
    category: str = Field(default="其他", max_length=50)
    tags: list[str] = Field(default_factory=list, max_length=10, description="标签")
    images: list[str] = Field(default_factory=list, description="图片 URL 列表")
    stock: int = Field(default=1, ge=1, le=999, description="库存")
    publish_at: datetime | None = Field(
        default=None, description="预约发布时间，为空表示立即上架"
    )

    @field_validator("tags")
    @classmethod
    def clean_tags(cls, v: list[str]) -> list[str]:
        seen: list[str] = []
        for tag in v:
            tag = tag.strip()
            if tag and tag not in seen:
                seen.append(tag[:20])
        return seen

    @field_validator("images")
    @classmethod
    def clean_images(cls, v: list[str]) -> list[str]:
        return _clean_images(v)


class ProductUpdate(BaseModel):
    title: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=2000)
    price: Decimal | None = Field(default=None, gt=0, le=9_999_999, max_digits=10, decimal_places=2)
    category: str | None = Field(default=None, max_length=50)
    tags: list[str] | None = Field(default=None, max_length=10)
    images: list[str] | None = None
    stock: int | None = Field(default=None, ge=0, le=999)

    @field_validator("images")
    @classmethod
    def clean_images(cls, v: list[str] | None) -> list[str] | None:
        return None if v is None else _clean_images(v)


class ProductOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    seller_id: int
    seller_name: str = ""
    title: str
    description: str
    # 出参仍是 float：前端直接 toFixed(2) 展示，改字符串会连带改所有调用方。
    # 真正的精度保障在入参和数据库（Numeric）两侧，展示层丢的那点精度不影响金额。
    price: float
    category: str
    tags: list[str] = Field(default_factory=list)
    images: list[str] = Field(default_factory=list)
    stock: int
    status: ProductStatus
    status_text: str = ""
    publish_at: datetime | None = None
    view_count: int = 0
    created_at: datetime


class ProductRemoveRequest(BaseModel):
    """管理员违规下架商品的请求体。"""

    reason: str = Field(default="违反平台规则", max_length=200)


class ProductQuery(BaseModel):
    """商品列表查询条件。"""

    keyword: str | None = Field(default=None, max_length=50, description="标题模糊搜索")
    category: str | None = None
    tag: str | None = Field(default=None, description="按 JSONB 标签过滤")
    min_price: float | None = Field(default=None, ge=0)
    max_price: float | None = Field(default=None, ge=0)
    status: ProductStatus | None = None
    seller_id: int | None = None
    sort: str = Field(default="-created_at", description="排序字段，- 前缀为倒序")
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=10, ge=1, le=50)
