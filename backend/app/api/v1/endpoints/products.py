"""商品接口。"""
from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, File, Query, UploadFile

from app.api.deps import CurrentUser, DbSession, OptionalUser, rate_limit
from app.core.config import settings
from app.core.response import ApiResponse, PageResult
from app.models.product import ProductStatus
from app.schemas.product import (
    ProductCreate,
    ProductOut,
    ProductQuery,
    ProductUpdate,
)
from app.services.product import ProductService
from app.services.storage import save_image

router = APIRouter(prefix="/products", tags=["商品"])


@router.get(
    "",
    response_model=ApiResponse[PageResult[ProductOut]],
    summary="商品列表（支持关键词/分类/标签/价格区间筛选 + 缓存）",
)
async def list_products(
    session: DbSession,
    query: Annotated[ProductQuery, Depends()],
    user: OptionalUser,
) -> ApiResponse[PageResult[ProductOut]]:
    # 公开列表默认只看在售商品。注意这里只负责**默认值**，不负责越权判断：
    # 传了 ?status=removed 之类的过滤条件由服务层统一拦（见 ProductService.list_products）。
    if query.status is None:
        query.status = ProductStatus.ON_SALE
    items, total = await ProductService(session).list_products(query, user)
    return ApiResponse.ok(
        PageResult(items=items, total=total, page=query.page, page_size=query.page_size)
    )


@router.get(
    "/mine",
    response_model=ApiResponse[PageResult[ProductOut]],
    summary="我发布的商品",
)
async def my_products(
    session: DbSession,
    user: CurrentUser,
    status: ProductStatus | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(10, ge=1, le=50),
) -> ApiResponse[PageResult[ProductOut]]:
    query = ProductQuery(
        seller_id=user.id, status=status, page=page, page_size=page_size
    )
    # 必须把 user 当 viewer 传进去：这里 status 可能是 removed / scheduled，
    # 服务层会判"是不是本人的"，不传就等于卖家查自己的商品还被 403 挡住。
    items, total = await ProductService(session).list_products(query, user)
    return ApiResponse.ok(
        PageResult(items=items, total=total, page=page, page_size=page_size)
    )


@router.get(
    "/meta/categories",
    response_model=ApiResponse[list[dict]],
    summary="分类统计",
)
async def categories(session: DbSession) -> ApiResponse[list[dict]]:
    return ApiResponse.ok(await ProductService(session).categories())


@router.post(
    "/images",
    response_model=ApiResponse[dict],
    summary="上传商品图片（JPG/PNG/WEBP，≤2MB）",
    dependencies=[Depends(rate_limit("image_upload"))],
)
async def upload_product_image(
    user: CurrentUser, file: Annotated[UploadFile, File(description="图片文件")]
) -> ApiResponse[dict]:
    """先传图拿到 URL，再把 URL 放进 ``POST /products`` 的 ``images`` 字段。

    先传后建的好处：图片校验失败时不会留下一条"没有图"的脏商品记录。
    """
    url = await save_image(file)
    return ApiResponse.ok(
        {"url": url, "max_images": settings.PRODUCT_MAX_IMAGES}, message="上传成功"
    )


@router.post(
    "",
    response_model=ApiResponse[ProductOut],
    summary="发布商品（支持预约发布）",
    dependencies=[Depends(rate_limit("product_create"))],
)
async def create_product(
    payload: ProductCreate, session: DbSession, user: CurrentUser
) -> ApiResponse[ProductOut]:
    product = await ProductService(session).create(user, payload)
    message = "已预约发布" if product.publish_at else "发布成功"
    return ApiResponse.ok(product, message=message)


@router.get(
    "/{product_id}",
    response_model=ApiResponse[ProductOut],
    summary="商品详情",
)
async def get_product(
    product_id: int, session: DbSession, user: OptionalUser
) -> ApiResponse[ProductOut]:
    return ApiResponse.ok(await ProductService(session).get_detail(product_id, user))


@router.patch(
    "/{product_id}",
    response_model=ApiResponse[ProductOut],
    summary="编辑商品（仅卖家/管理员）",
)
async def update_product(
    product_id: int, payload: ProductUpdate, session: DbSession, user: CurrentUser
) -> ApiResponse[ProductOut]:
    product = await ProductService(session).update(product_id, user, payload)
    return ApiResponse.ok(product, message="已更新")


@router.post(
    "/{product_id}/off-shelf",
    response_model=ApiResponse[ProductOut],
    summary="下架商品",
)
async def off_shelf(
    product_id: int, session: DbSession, user: CurrentUser
) -> ApiResponse[ProductOut]:
    return ApiResponse.ok(
        await ProductService(session).off_shelf(product_id, user), message="已下架"
    )


@router.post(
    "/{product_id}/relist",
    response_model=ApiResponse[ProductOut],
    summary="重新上架",
)
async def relist(
    product_id: int, session: DbSession, user: CurrentUser
) -> ApiResponse[ProductOut]:
    return ApiResponse.ok(
        await ProductService(session).relist(product_id, user), message="已重新上架"
    )
