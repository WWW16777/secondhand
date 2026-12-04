"""订单接口：下单 / 模拟支付 / 发货 / 收货 / 取消。"""
from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from app.api.deps import CurrentUser, DbSession, rate_limit
from app.core.response import ApiResponse, PageResult
from app.models.order import OrderStatus
from app.schemas.order import OrderAction, OrderCreate, OrderDetailOut, OrderOut
from app.services.order import OrderService

router = APIRouter(prefix="/orders", tags=["订单"])


@router.post(
    "",
    response_model=ApiResponse[OrderOut],
    summary="下单（分布式锁+乐观锁防超卖）",
    dependencies=[Depends(rate_limit("order_create"))],
)
async def create_order(
    payload: OrderCreate, session: DbSession, user: CurrentUser
) -> ApiResponse[OrderOut]:
    order = await OrderService(session).create(user, payload)
    return ApiResponse.ok(order, message="下单成功，请尽快付款")


@router.get(
    "",
    response_model=ApiResponse[PageResult[OrderOut]],
    summary="订单列表（买家/卖家视角）",
)
async def list_orders(
    session: DbSession,
    user: CurrentUser,
    role: str = Query("buyer", pattern="^(buyer|seller)$"),
    status: OrderStatus | None = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(10, ge=1, le=50),
) -> ApiResponse[PageResult[OrderOut]]:
    items, total = await OrderService(session).list_orders(
        user, role=role, status=status, page=page, page_size=page_size
    )
    return ApiResponse.ok(
        PageResult(items=items, total=total, page=page, page_size=page_size)
    )


@router.get(
    "/{order_id}",
    response_model=ApiResponse[OrderDetailOut],
    summary="订单详情（含状态流转日志）",
)
async def get_order(
    order_id: int, session: DbSession, user: CurrentUser
) -> ApiResponse[OrderDetailOut]:
    return ApiResponse.ok(await OrderService(session).get_detail(order_id, user))


@router.post(
    "/{order_id}/pay",
    response_model=ApiResponse[OrderOut],
    summary="模拟支付",
)
async def pay_order(
    order_id: int, payload: OrderAction, session: DbSession, user: CurrentUser
) -> ApiResponse[OrderOut]:
    order = await OrderService(session).pay(order_id, user, payload.remark)
    return ApiResponse.ok(order, message="支付成功")


@router.post("/{order_id}/ship", response_model=ApiResponse[OrderOut], summary="卖家发货")
async def ship_order(
    order_id: int, payload: OrderAction, session: DbSession, user: CurrentUser
) -> ApiResponse[OrderOut]:
    order = await OrderService(session).ship(order_id, user, payload.remark)
    return ApiResponse.ok(order, message="已发货")


@router.post(
    "/{order_id}/complete",
    response_model=ApiResponse[OrderOut],
    summary="买家确认收货",
)
async def complete_order(
    order_id: int, payload: OrderAction, session: DbSession, user: CurrentUser
) -> ApiResponse[OrderOut]:
    order = await OrderService(session).complete(order_id, user, payload.remark)
    return ApiResponse.ok(order, message="交易完成")


@router.post("/{order_id}/cancel", response_model=ApiResponse[OrderOut], summary="取消订单")
async def cancel_order(
    order_id: int, payload: OrderAction, session: DbSession, user: CurrentUser
) -> ApiResponse[OrderOut]:
    order = await OrderService(session).cancel(order_id, user, payload.remark)
    return ApiResponse.ok(order, message="订单已取消，库存已释放")
