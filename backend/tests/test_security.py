"""安全边界的回归测试。

这些用例对应"以前只在代码里、没有测试锁住"的修复：
- 非公开商品的三种视角（游客 / 本人 / 他人）
- 并发注册撞唯一约束必须是 409，不是 500
- 找回密码全流程 + 重置后旧令牌失效
- 账号连续失败锁定
- 重复下单被数据库兜住
- 图片上传的类型/大小校验

命名统一用 ``test_security_*``，方便单独跑：``pytest -q -k security``。
"""
from __future__ import annotations

import asyncio
import re
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import update

from app.core.config import settings
from app.db.base import utcnow
from app.db.session import SessionLocal
from app.models.user import User
from app.repositories.user import UserRepository
from tests.conftest import API, MAIL_SINK, auth, login, new_user, register

# 1x1 PNG，用于验证"真图片能过"
PNG_1PX = bytes.fromhex(
    "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4"
    "890000000a49444154789c6360000002000154a24f5f0000000049454e44ae426082"
)


async def _mark_email_verified(username: str) -> None:
    """测试里直接把邮箱标成已验证：验证码流程本身另有专门用例。"""
    async with SessionLocal() as session:
        await session.execute(
            update(User)
            .where(User.username == username)
            .values(email_verified_at=utcnow())
        )
        await session.commit()


async def _fetch_reset_code(email: str) -> str:
    """从 Redis 取验证码（MailHog 是否真的收到信，由另一个用例单独断言）。"""
    from redis.asyncio import from_url

    client = from_url(settings.REDIS_URL, decode_responses=True)
    try:
        code = await client.get(f"auth:code:reset:{email}")
        assert code, "验证码未写入 Redis"
        return code
    finally:
        await client.aclose()


# ======================= 商品可见性（越权回归） =======================
async def test_security_private_product_visibility(client):
    """scheduled / removed 商品：游客 403(列表) / 404(详情)，本人 200。"""
    seller_name, seller = await new_user(client)
    other_name, other = await new_user(client)

    publish_at = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    created = await client.post(
        f"{API}/products",
        headers=auth(seller),
        json={
            "title": "越权回归-预约中",
            "price": 10,
            "category": "其他",
            "stock": 1,
            "publish_at": publish_at,
        },
    )
    assert created.status_code == 200, created.text
    pid = created.json()["data"]["id"]
    assert created.json()["data"]["status"] == "scheduled"

    # 列表：游客/他人带着 status=scheduled 查 → 403
    guest_list = await client.get(f"{API}/products", params={"status": "scheduled"})
    assert guest_list.status_code == 403
    other_list = await client.get(
        f"{API}/products", headers=auth(other), params={"status": "scheduled"}
    )
    assert other_list.status_code == 403

    # 详情：游客/他人 → 404（不是 403：不能确认"这个 id 存在"）
    assert (await client.get(f"{API}/products/{pid}")).status_code == 404
    assert (
        await client.get(f"{API}/products/{pid}", headers=auth(other))
    ).status_code == 404
    # 本人 → 200
    owner = await client.get(f"{API}/products/{pid}", headers=auth(seller))
    assert owner.status_code == 200

    # 管理员违规下架后，对陌生人是 404，对管理员是 200
    admin = await login(client, "admin", "admin123")
    removed = await client.post(
        f"{API}/admin/products/{pid}/remove", headers=auth(admin), json={"reason": "测试"}
    )
    assert removed.status_code == 200
    assert (await client.get(f"{API}/products/{pid}")).status_code == 404
    assert (
        await client.get(f"{API}/products/{pid}", headers=auth(admin))
    ).status_code == 200


# ======================= 并发注册：必须 409 不是 500 =======================
async def test_security_concurrent_register_returns_409(client, monkeypatch):
    """绕过"先查后写"的检查，直接让两个请求撞数据库唯一约束。

    只并发打两次是不够的：查重通常就会拦掉一个，走不到冲突分支。
    这里把查重方法 monkeypatch 成永远返回 None，强制两个请求都到 INSERT，
    才能验证 ``IntegrityError`` 被正确转成 409（而不是 500）。
    """

    async def _none(*args, **kwargs):
        return None

    monkeypatch.setattr(UserRepository, "get_by_username", _none)
    monkeypatch.setattr(UserRepository, "get_by_email", _none)

    username = f"race{uuid.uuid4().hex[:8]}"
    payload = {
        "username": username,
        "email": f"{username}@test.com",
        "password": "123456",
    }
    r1, r2 = await asyncio.gather(
        client.post(f"{API}/auth/register", json=payload),
        client.post(f"{API}/auth/register", json=payload),
    )
    codes = sorted([r1.status_code, r2.status_code])
    assert codes == [200, 409], (r1.status_code, r1.text, r2.status_code, r2.text)
    conflict = r1 if r1.status_code == 409 else r2
    assert conflict.json()["code"] == 40900


# ========================== 找回密码 ==========================
async def test_security_password_reset_flow(client):
    username = f"reset{uuid.uuid4().hex[:8]}"
    email = f"{username}@test.com"
    await register(client, username, "oldpass123")
    await _mark_email_verified(username)

    # 1) 申请：响应必须和"邮箱不存在"完全一致（防枚举）
    sent = await client.post(f"{API}/auth/password/forgot", json={"email": email})
    assert sent.status_code == 200
    unknown = await client.post(
        f"{API}/auth/password/forgot", json={"email": f"nobody-{uuid.uuid4().hex}@test.com"}
    )
    assert unknown.status_code == 200
    assert unknown.json()["message"] == sent.json()["message"]

    # 2) 验证码确实经过了 SMTP（aiosmtpd 是真 SMTP 服务，不是控制台打印）
    mails = [m for m in MAIL_SINK if email in m]
    assert mails, f"SMTP 收件箱里没有发给 {email} 的邮件"
    assert re.search(r"\b\d{6}\b", mails[-1]), "邮件正文里没有 6 位验证码"

    code = await _fetch_reset_code(email)

    # 3) 用错码 → 400
    bad = await client.post(
        f"{API}/auth/password/reset",
        json={"email": email, "code": "000000", "new_password": "newpass123"},
    )
    assert bad.status_code == 400

    # 4) 用对码 → 成功
    ok = await client.post(
        f"{API}/auth/password/reset",
        json={"email": email, "code": code, "new_password": "newpass123"},
    )
    assert ok.status_code == 200, ok.text

    # 5) 旧密码失效、新密码可用
    old_login = await client.post(
        f"{API}/auth/login", json={"username": username, "password": "oldpass123"}
    )
    assert old_login.status_code == 401
    new_login = await client.post(
        f"{API}/auth/login", json={"username": username, "password": "newpass123"}
    )
    assert new_login.status_code == 200

    # 6) 同一个码不能再用一次
    replay = await client.post(
        f"{API}/auth/password/reset",
        json={"email": email, "code": code, "new_password": "another123"},
    )
    assert replay.status_code == 400


async def test_security_reset_revokes_existing_token(client):
    """重置密码后，重置前签发的令牌必须立刻失效（token_version 生效）。"""
    username = f"revoke{uuid.uuid4().hex[:8]}"
    email = f"{username}@test.com"
    await register(client, username, "oldpass123")
    await _mark_email_verified(username)

    old_token = await login(client, username, "oldpass123")
    assert (await client.get(f"{API}/auth/me", headers=auth(old_token))).status_code == 200

    await client.post(f"{API}/auth/password/forgot", json={"email": email})
    code = await _fetch_reset_code(email)
    reset = await client.post(
        f"{API}/auth/password/reset",
        json={"email": email, "code": code, "new_password": "newpass123"},
    )
    assert reset.status_code == 200

    after = await client.get(f"{API}/auth/me", headers=auth(old_token))
    assert after.status_code == 401
    assert after.json()["code"] == 40103


async def test_security_change_password_revokes_token(client):
    """改密码同样要让旧令牌失效（这是原来的缺口 2）。"""
    _, token = await new_user(client, "123456")
    changed = await client.post(
        f"{API}/users/me/password",
        headers=auth(token),
        json={"old_password": "123456", "new_password": "654321"},
    )
    assert changed.status_code == 200, changed.text
    assert (await client.get(f"{API}/auth/me", headers=auth(token))).status_code == 401


# ========================== 账号锁定 ==========================
async def test_security_account_lockout(client):
    username = f"lock{uuid.uuid4().hex[:8]}"
    await register(client, username, "rightpass")

    for _ in range(settings.ACCOUNT_LOCK_THRESHOLD):
        r = await client.post(
            f"{API}/auth/login", json={"username": username, "password": "wrong"}
        )
        assert r.status_code == 401

    # 密码正确也不行：账号已锁
    locked = await client.post(
        f"{API}/auth/login", json={"username": username, "password": "rightpass"}
    )
    assert locked.status_code == 429
    assert locked.json()["code"] == 42900


# ========================== 重复下单 ==========================
async def test_security_duplicate_order_rejected(client):
    """库存 > 1 时应用层状态检查拦不住重复下单，靠部分唯一索引兜底。"""
    _, seller = await new_user(client)
    _, buyer = await new_user(client)
    pid = (
        await client.post(
            f"{API}/products",
            headers=auth(seller),
            json={"title": "重复下单测试", "price": 9.9, "category": "其他", "stock": 5},
        )
    ).json()["data"]["id"]

    first = await client.post(f"{API}/orders", headers=auth(buyer), json={"product_id": pid})
    assert first.status_code == 200, first.text

    second = await client.post(f"{API}/orders", headers=auth(buyer), json={"product_id": pid})
    assert second.status_code == 409
    assert second.json()["code"] == 40900

    # 取消之后重新下单应该放行（部分索引不覆盖 cancelled）
    oid = first.json()["data"]["id"]
    cancelled = await client.post(
        f"{API}/orders/{oid}/cancel", headers=auth(buyer), json={}
    )
    assert cancelled.status_code == 200
    again = await client.post(f"{API}/orders", headers=auth(buyer), json={"product_id": pid})
    assert again.status_code == 200, again.text


# ========================== 图片上传 ==========================
async def test_security_upload_rejects_non_image(client):
    _, token = await new_user(client)
    bad = await client.post(
        f"{API}/products/images",
        headers=auth(token),
        files={"file": ("evil.html", b"<script>alert(1)</script>", "image/png")},
    )
    # 内容不是图片，即使 Content-Type 谎称 png 也要拒
    assert bad.status_code == 415
    assert bad.json()["code"] == 41500


async def test_security_upload_accepts_png_and_serves_it(client):
    _, token = await new_user(client)
    ok = await client.post(
        f"{API}/products/images",
        headers=auth(token),
        files={"file": ("a.png", PNG_1PX, "image/png")},
    )
    assert ok.status_code == 200, ok.text
    url = ok.json()["data"]["url"]
    assert url.startswith(settings.UPLOAD_URL_PREFIX)

    served = await client.get(url)
    assert served.status_code == 200
    assert served.content == PNG_1PX

    # 把 URL 放进商品里能正常读回
    created = await client.post(
        f"{API}/products",
        headers=auth(token),
        json={"title": "带图商品", "price": 1, "images": [url]},
    )
    assert created.status_code == 200, created.text
    assert created.json()["data"]["images"] == [url]


async def test_security_upload_rejects_bad_image_url(client):
    """商品图片地址不能是 javascript: / data:（存储型 XSS 入口）。"""
    _, token = await new_user(client)
    bad = await client.post(
        f"{API}/products",
        headers=auth(token),
        json={"title": "xss", "price": 1, "images": ["javascript:alert(1)"]},
    )
    assert bad.status_code == 422


# ========================== 限流维度 ==========================
async def test_security_user_rate_limit_key_exists(client, monkeypatch):
    """下单限流必须按用户维度计数（证明依赖真的挂上了，而不是只写在配置里）。"""
    from redis.asyncio import from_url

    _, seller = await new_user(client)
    _, buyer = await new_user(client)
    pid = (
        await client.post(
            f"{API}/products",
            headers=auth(seller),
            json={"title": "限流维度测试", "price": 1, "category": "其他", "stock": 5},
        )
    ).json()["data"]["id"]
    await client.post(f"{API}/orders", headers=auth(buyer), json={"product_id": pid})

    me = (await client.get(f"{API}/auth/me", headers=auth(buyer))).json()["data"]
    client_redis = from_url(settings.REDIS_URL, decode_responses=True)
    try:
        exists = await client_redis.exists(f"rl:order_create:{me['id']}")
        assert exists == 1, "下单限流没有按用户维度计数"
    finally:
        await client_redis.aclose()
