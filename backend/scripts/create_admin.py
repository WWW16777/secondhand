"""管理员账号引导：新建管理员 / 把已有用户提权。


用法（CWD 必须在 backend/）::

    python scripts/create_admin.py create --username admin --email admin@example.com
    python scripts/create_admin.py promote alice

非交互（CI / 容器）密码取自环境变量 ``ADMIN_PASSWORD``::

    ADMIN_PASSWORD='强密码' python scripts/create_admin.py create \\
        --username ops --email ops@example.com --no-input

四条约束（与 Django createsuperuser 对齐）：

1. **幂等**：账号已存在、或已经是管理员 → 跳过，绝不重置密码
2. **不静默提权**：``promote`` 只改权限位，不碰密码；用户不存在就报错退出
3. **入参复用 ``UserRegister``**：用户名字符集、密码 72 字节上限等规则
   和注册接口共用一份定义，不会两边分叉
4. **密码不回显**：``getpass`` / 环境变量，避免留在终端 scrollback 和
   ``~/.bash_history`` 里
"""
from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import sys
from pathlib import Path

# 让脚本在 backend/ 下直接运行也能 import 到 app 包（与 create_db.py 同样的处理）
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pydantic import ValidationError  # noqa: E402
from sqlalchemy.exc import SQLAlchemyError  # noqa: E402

from app.core.security import hash_password  # noqa: E402
from app.db.base import utcnow  # noqa: E402
from app.db.session import SessionLocal, engine  # noqa: E402
from app.models.user import User  # noqa: E402
from app.repositories.user import UserRepository  # noqa: E402
from app.schemas.user import UserRegister  # noqa: E402

# 退出码：0 成功 / 1 业务上不满足条件（已存在、用户不存在）/ 2 入参不合法 / 3 数据库不可用
EXIT_OK, EXIT_SKIP, EXIT_INVALID, EXIT_DB = 0, 1, 2, 3


def _print_validation_errors(exc: ValidationError) -> None:
    print("[error] 入参不合法：")
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"]) or "body"
        msg = str(err["msg"]).removeprefix("Value error, ")
        print(f"        {loc}: {msg}")


async def _create(username: str, email: str, nickname: str, password: str) -> int:
    # 先校验再连库：参数错了不该先建一条 TCP 连接，也让 --help / 报错不依赖中间件
    try:
        payload = UserRegister(
            username=username, email=email, password=password, nickname=nickname or None
        )
    except ValidationError as exc:
        _print_validation_errors(exc)
        return EXIT_INVALID

    async with SessionLocal() as session:
        users = UserRepository(session)

        # 用户名和邮箱各查一次，给出"撞的是哪个"而不是一句笼统的冲突；
        # 只查一个会让另一个在 commit 时抛 IntegrityError（裸 traceback）
        if await users.get_by_username(payload.username):
            print(f"[skip] 用户名 {payload.username} 已存在，未做任何修改")
            print("       想把已有用户变成管理员，请用：promote <username>")
            return EXIT_SKIP
        if await users.get_by_email(payload.email):
            print(f"[skip] 邮箱 {payload.email} 已被占用，未做任何修改")
            return EXIT_SKIP

        user = User(
            username=payload.username,
            email=payload.email,
            nickname=payload.nickname or payload.username,
            hashed_password=hash_password(payload.password),
            is_admin=True,
            # 由运维通过 CLI 建的账号，邮箱视为已验证（没有走注册接口的验证流程）
            email_verified_at=utcnow(),
        )
        session.add(user)
        await session.commit()
        print(f"[ok] 管理员已创建：{user.username} (id={user.id})")
        print("     初始密码只在这一刻存在于内存，请尽快登录后修改")
        return EXIT_OK


async def _promote(username: str) -> int:
    async with SessionLocal() as session:
        users = UserRepository(session)
        user = await users.get_by_username(username)
        if user is None:
            print(f"[error] 用户 {username} 不存在")
            print("        请先通过注册接口建号（POST /api/v1/auth/register），再执行本命令提权")
            return EXIT_SKIP
        if user.is_admin:
            print(f"[skip] {username} 已经是管理员，未做任何修改")
            return EXIT_OK
        user.is_admin = True
        await session.commit()
        print(f"[ok] 已提升为管理员：{username} (id={user.id})")
        print("     权限立即生效，该用户无需重新登录（鉴权每次都从库里读 is_admin）")
        return EXIT_OK


def _ask_password(no_input: bool) -> str:
    env_password = os.environ.get("ADMIN_PASSWORD")

    if no_input:
        if not env_password:
            raise SystemExit("[error] --no-input 需要同时设置环境变量 ADMIN_PASSWORD")
        return env_password

    # 环境变量优先：CI / docker exec 里通常没有 tty
    if env_password:
        return env_password

    if not sys.stdin.isatty():
        raise SystemExit(
            "[error] 当前不是交互终端，无法用 getpass 读密码。\n"
            "        请设置 ADMIN_PASSWORD 环境变量，或加 --no-input 参数"
        )

    while True:
        password = getpass.getpass("密码（输入不回显）：")
        if password != getpass.getpass("再输一次："):
            print("  两次输入不一致，请重来")
            continue
        return password


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="create_admin.py",
        description="管理员账号引导（等价于 Django 的 createsuperuser）",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_create = sub.add_parser("create", help="新建一个管理员账号")
    p_create.add_argument("--username", required=True, help="3-50 位，仅字母/数字/下划线")
    p_create.add_argument("--email", required=True, help="邮箱，必须唯一")
    p_create.add_argument("--nickname", default="", help="昵称，为空时用用户名")
    p_create.add_argument(
        "--no-input", action="store_true", help="非交互模式，密码取自 ADMIN_PASSWORD"
    )

    p_promote = sub.add_parser("promote", help="把已有用户提权为管理员（不改密码）")
    p_promote.add_argument("username", help="已存在的用户名")
    return parser


async def _run(args: argparse.Namespace) -> int:
    try:
        if args.cmd == "create":
            password = _ask_password(args.no_input)
            return await _create(args.username, args.email, args.nickname, password)
        return await _promote(args.username)
    except (SQLAlchemyError, OSError) as exc:
        print(f"[error] 数据库不可用：{exc}")
        print("        请先确认中间件已启动（项目根目录：docker compose up -d --wait）")
        return EXIT_DB
    finally:
        # 必须在**同一个事件循环**里释放连接池：连接是绑定创建它那个 loop 的，
        # 换一个 asyncio.run 去 dispose 会报 "attached to a different loop"；
        # 不 dispose 则退出时 asyncpg 的 __del__ 会打 "Event loop is closed"
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
