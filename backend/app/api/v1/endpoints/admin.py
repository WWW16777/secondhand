"""管理端接口（需管理员权限）。"""
from __future__ import annotations

from fastapi import APIRouter, Query

from app.api.deps import AdminUser, DbSession
from app.core.response import ApiResponse, PageResult
from app.models.product import ProductStatus
from app.schemas.product import ProductOut, ProductRemoveRequest
from app.schemas.user import UserActiveUpdate, UserOut
from app.services.admin import AdminService
from app.services.converters import product_to_out
from app.services.product import ProductService

router = APIRouter(prefix="/admin", tags=["管理端"])


@router.get("/stats", response_model=ApiResponse[dict], summary="平台统计")
async def stats(session: DbSession, _: AdminUser) -> ApiResponse[dict]:
    return ApiResponse.ok(await AdminService(session).stats())


@router.get(
    "/users",
    response_model=ApiResponse[PageResult[UserOut]],
    summary="用户列表",
)
async def list_users(
    session: DbSession,
    _: AdminUser,
    keyword: str | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
) -> ApiResponse[PageResult[UserOut]]:
    items, total = await AdminService(session).list_users(
        keyword=keyword, page=page, page_size=page_size
    )
    return ApiResponse.ok(
        PageResult(items=items, total=total, page=page, page_size=page_size)
    )


@router.post(
    "/users/{user_id}/active",
    response_model=ApiResponse[UserOut],
    summary="启用 / 禁用用户",
)
async def set_user_active(
    user_id: int, payload: UserActiveUpdate, session: DbSession, _: AdminUser
) -> ApiResponse[UserOut]:
    user = await AdminService(session).set_user_active(user_id, payload.is_active)
    return ApiResponse.ok(user, message="已更新用户状态")


@router.get(
    "/products",
    response_model=ApiResponse[PageResult[ProductOut]],
    summary="全部商品（含违规下架）",
)
async def list_all_products(
    session: DbSession,
    _: AdminUser,
    status: ProductStatus | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
) -> ApiResponse[PageResult[ProductOut]]:
    items, total = await AdminService(session).list_all_products(
        status=status, page=page, page_size=page_size
    )
    return ApiResponse.ok(
        PageResult(
            items=[product_to_out(p) for p in items],
            total=total,
            page=page,
            page_size=page_size,
        )
    )


@router.post(
    "/products/{product_id}/remove",
    response_model=ApiResponse[ProductOut],
    summary="违规商品下架",
)
async def remove_product(
    product_id: int, payload: ProductRemoveRequest, session: DbSession, admin: AdminUser
) -> ApiResponse[ProductOut]:
    product = await ProductService(session).remove_by_admin(
        product_id, admin, payload.reason
    )
    return ApiResponse.ok(product, message="已强制下架")
