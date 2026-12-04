"""账号安全字段 + 商品图片 + 订单防重复下单

1. ``users.token_version`` / ``users.email_verified_at``
   —— 令牌吊销与"只给已验证邮箱发重置码"的前提
2. ``products.images`` —— 商品图片 URL 列表（JSONB 数组）
3. ``uq_order_buyer_product_active`` —— 同一买家对同一商品只允许一个"进行中"订单
   （取消后可以重新下单，所以用**部分**唯一索引而不是普通唯一约束）

Revision ID: 0002_auth_security_and_images
Revises: 0001_baseline
Create Date: 2026-12-04
"""
from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0002_auth_security_and_images"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ------------------------------------------------------------ users
    op.add_column(
        "users",
        sa.Column(
            "email_verified_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="邮箱验证时间；为空表示未验证，找回密码不向未验证邮箱发码",
        ),
    )
    op.add_column(
        "users",
        sa.Column(
            "token_version",
            sa.Integer(),
            nullable=False,
            server_default="0",
            comment="令牌版本号；改密码/重置密码/登出所有设备时 +1，旧令牌立即失效",
        ),
    )

    # --------------------------------------------------------- products
    op.add_column(
        "products",
        sa.Column(
            "images",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
            comment="商品图片 URL 列表，最多 5 张",
        ),
    )

    # ----------------------------------------------------------- orders
    # 部分唯一索引：只约束"未取消"的订单。
    # 普通唯一约束会把已取消的订单也算进去，用户取消一次就再也不能买同一件商品。
    #
    # 如果升级时报 IntegrityError，说明开发库里已经存在同一买家对同一商品的多条
    # 进行中订单（压测脚本或验收脚本留下的）。这类数据不能由迁移静默删除，
    # 请先人工确认后清理，再重跑迁移。
    op.create_index(
        "uq_order_buyer_product_active",
        "orders",
        ["buyer_id", "product_id"],
        unique=True,
        postgresql_where=sa.text("status <> 'cancelled'"),
    )


def downgrade() -> None:
    op.drop_index("uq_order_buyer_product_active", table_name="orders")
    op.drop_column("products", "images")
    op.drop_column("users", "token_version")
    op.drop_column("users", "email_verified_at")
