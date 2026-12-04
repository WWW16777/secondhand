"""v1 版本路由汇总。"""
from __future__ import annotations

from fastapi import APIRouter

from app.api.v1.endpoints import admin, auth, messages, orders, products, users

api_router = APIRouter()
api_router.include_router(auth.router)
api_router.include_router(users.router)
api_router.include_router(products.router)
api_router.include_router(orders.router)
api_router.include_router(messages.router)
api_router.include_router(admin.router)
