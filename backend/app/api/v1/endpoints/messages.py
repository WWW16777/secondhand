"""站内信接口。"""
from __future__ import annotations

from fastapi import APIRouter, Query

from app.api.deps import CurrentUser, DbSession
from app.core.response import ApiResponse, PageResult
from app.schemas.message import MessageOut
from app.services.message import MessageService

router = APIRouter(prefix="/messages", tags=["站内信"])


@router.get("", response_model=ApiResponse[PageResult[MessageOut]], summary="我的站内信")
async def list_messages(
    session: DbSession,
    user: CurrentUser,
    only_unread: bool = False,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=50),
) -> ApiResponse[PageResult[MessageOut]]:
    items, total = await MessageService(session).list_messages(
        user.id, only_unread=only_unread, page=page, page_size=page_size
    )
    return ApiResponse.ok(
        PageResult(items=items, total=total, page=page, page_size=page_size)
    )


@router.get("/unread-count", response_model=ApiResponse[dict], summary="未读数量")
async def unread_count(session: DbSession, user: CurrentUser) -> ApiResponse[dict]:
    count = await MessageService(session).unread_count(user.id)
    return ApiResponse.ok({"unread": count})


@router.post("/read-all", response_model=ApiResponse[dict], summary="全部标记已读")
async def mark_all_read(session: DbSession, user: CurrentUser) -> ApiResponse[dict]:
    count = await MessageService(session).mark_all_read(user.id)
    return ApiResponse.ok({"updated": count}, message="已全部标记为已读")


@router.post("/{message_id}/read", response_model=ApiResponse[dict], summary="标记已读")
async def mark_read(
    message_id: int, session: DbSession, user: CurrentUser
) -> ApiResponse[dict]:
    await MessageService(session).mark_read(user.id, message_id)
    return ApiResponse.ok({"updated": 1}, message="已标记为已读")
