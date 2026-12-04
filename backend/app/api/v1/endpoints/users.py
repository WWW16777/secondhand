"""用户资料接口。"""
from __future__ import annotations

from fastapi import APIRouter

from app.api.deps import CurrentUser, DbSession
from app.core.response import ApiResponse
from app.schemas.user import PasswordChange, UserOut, UserUpdate
from app.services.auth import AuthService
from app.services.converters import user_to_out

router = APIRouter(prefix="/users", tags=["用户"])


@router.patch("/me", response_model=ApiResponse[UserOut], summary="修改个人资料")
async def update_me(
    payload: UserUpdate, user: CurrentUser, session: DbSession
) -> ApiResponse[UserOut]:
    updated = await AuthService(session).update_profile(
        user, nickname=payload.nickname, email=payload.email
    )
    return ApiResponse.ok(user_to_out(updated), message="资料已更新")


@router.post("/me/password", response_model=ApiResponse[dict], summary="修改密码")
async def change_password(
    payload: PasswordChange, user: CurrentUser, session: DbSession
) -> ApiResponse[dict]: 
    await AuthService(session).change_password(
        user, payload.old_password, payload.new_password
    )
    return ApiResponse.ok({"changed": True}, message="密码修改成功")
