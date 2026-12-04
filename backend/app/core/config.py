"""全局配置。

通过 pydantic-settings 从环境变量 / ``backend/.env`` 读取。

本项目**只对接真实中间件**：PostgreSQL + Redis + Kafka。三者的连接串都必须显式
配置，缺任何一项都在启动时直接失败（见 ``validate_required``）——不做静默降级，
因为"服务看着在跑、其实中间件压根没接上"是最难排查的一类问题。
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parents[2]  # backend/


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=str(BASE_DIR / ".env"),
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    # ---------------- 应用 ----------------
    APP_NAME: str = "闲置物品二手交易平台"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = True
    API_V1_PREFIX: str = "/api/v1"

    # ---------------- 数据库（PostgreSQL）----------------
    # 例：postgresql+asyncpg://postgres:postgres@localhost:5432/secondhand
    DATABASE_URL: str = ""
    # 连接池与超时。三条都必须显式配置：
    #   pool_timeout      —— 池满后请求排队多久放弃（默认 30s 会让接口"假死"半分钟）
    #   command_timeout   —— 单条命令在客户端侧的硬超时
    #   statement_timeout —— 数据库侧超时（客户端断开后 SQL 仍占着连接，必须库侧也打断）
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20
    DB_POOL_TIMEOUT_SECONDS: float = 5.0
    DB_COMMAND_TIMEOUT_SECONDS: float = 10.0
    DB_STATEMENT_TIMEOUT_MS: int = 8000

    # ---------------- Redis ----------------
    # 例：redis://localhost:6379/0
    REDIS_URL: str = ""

    # ---------------- Kafka ----------------
    # 例：localhost:29092（容器对外映射的端口，不是容器内的 9092）
    KAFKA_BOOTSTRAP_SERVERS: str = ""
    KAFKA_GROUP_ID: str = "secondhand-platform"
    # topic 前缀：测试环境用 "test-" 把自己和开发/生产隔开。
    # 不隔离的话，测试发出的订单事件会被正在运行的开发服务消费到 ——
    # 这些事件里的 user_id 在开发库里不存在，消费者写站内信时外键失败，
    # 那条消息就成了"永远处理不了的毒消息"。
    KAFKA_TOPIC_PREFIX: str = ""
    # 单条消息最多处理几次。超过就记 ERROR 并跳过，不能让一条坏消息把分区卡死。
    KAFKA_MAX_HANDLE_ATTEMPTS: int = 5

    # ---------------- 认证授权 ----------------
    JWT_SECRET_KEY: str = "dev-secret-change-me-in-production"
    JWT_ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 60 * 24  # 1 天

    # ---------------- 缓存 / 限流 ----------------
    CACHE_TTL_SECONDS: int = 30
    # 雪崩防护：实际 TTL = 基础值 + random(0, CACHE_TTL_JITTER_SECONDS)。
    # 集群里同一批 key 往往在同一秒写入，固定 TTL 会让它们同一秒集体失效。
    CACHE_TTL_JITTER_SECONDS: int = 8
    # 穿透防护：查不到的数据也缓存，但只能用短 TTL ——
    # 太长会让"刚创建/刚上架"的数据在缓存里被判死，用户刷新也看不到。
    CACHE_NULL_TTL_SECONDS: int = 30
    # 击穿防护：未命中时抢一把分布式锁，只放一个请求去查库。
    # wait 必须很小：读路径宁可降级直查，也不能让用户等锁。
    CACHE_LOCK_WAIT_SECONDS: float = 0.2
    # 锁的租期必须大于"查库 + 回填"的耗时，否则锁会在回填前过期、保护失效。
    CACHE_LOCK_TTL_SECONDS: int = 5
    # 缓存对账：定期扫描数据库，纠正"精确失效漏删"造成的缓存陈旧（一致性的最后一道兜底）
    CACHE_RECONCILE_ENABLED: bool = True
    CACHE_RECONCILE_INTERVAL_SECONDS: int = 60
    RATE_LIMIT_MAX_REQUESTS: int = 60       # 普通接口：每分钟 60 次
    RATE_LIMIT_WINDOW_SECONDS: int = 60
    LOGIN_RATE_LIMIT_MAX: int = 10          # 登录接口：每分钟 10 次
    # 账号级失败锁定：同一账号连续失败 N 次锁 M 秒。
    # 限流按 IP 挡不住"换 IP 撞同一个账号"，这一层是按账号挡。
    ACCOUNT_LOCK_THRESHOLD: int = 5
    ACCOUNT_LOCK_SECONDS: int = 900
    # 反向代理：只有显式打开才信任 X-Forwarded-For。
    # 不打开时取到的必然是代理 IP，全站共用一个限流桶；打开时若不配代理又会被伪造头绕过。
    TRUST_PROXY_HEADERS: bool = False

    # ---------------- 邮件（找回密码 / 邮箱验证）----------------
    # 本地开发用 MailHog：docker compose 里的 mailhog 服务，SMTP 1025 / Web 8025。
    # 生产换成真实 SMTP，配置只改环境变量，代码不动。
    SMTP_HOST: str = "127.0.0.1"
    SMTP_PORT: int = 1025
    SMTP_USER: str = ""
    SMTP_PASSWORD: str = ""
    SMTP_FROM: str = "no-reply@secondhand.local"
    SMTP_START_TLS: bool = False
    SMTP_TIMEOUT_SECONDS: float = 10.0
    # 验证码有效期与冷却，找回密码 / 邮箱验证共用
    AUTH_CODE_TTL_SECONDS: int = 300
    AUTH_CODE_RESEND_SECONDS: int = 60
    AUTH_CODE_MAX_ATTEMPTS: int = 5

    # ---------------- 上传（商品图片）----------------
    UPLOAD_DIR: str = ""                   # 为空时落到 backend/uploads
    UPLOAD_MAX_BYTES: int = 2 * 1024 * 1024
    UPLOAD_URL_PREFIX: str = "/uploads"
    PRODUCT_MAX_IMAGES: int = 5

    # ---------------- 业务 ----------------
    SCHEDULER_INTERVAL_SECONDS: int = 5     # 预约发布轮询间隔

    # ------------------------------------------------------------------
    @property
    def resolved_database_url(self) -> str:
        """实际使用的数据库连接串。缺失即报错，绝不回退到别的存储。"""
        if not self.DATABASE_URL.strip():
            raise RuntimeError(
                "未配置 DATABASE_URL。请照 backend/.env.example 创建 backend/.env，例如：\n"
                "  DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/secondhand"
            )
        return self.DATABASE_URL

    def validate_required(self) -> None:
        """启动前校验必需的基础设施配置，缺一项就拒绝启动。"""
        missing = [
            name
            for name, value in (
                ("DATABASE_URL", self.DATABASE_URL),
                ("REDIS_URL", self.REDIS_URL),
                ("KAFKA_BOOTSTRAP_SERVERS", self.KAFKA_BOOTSTRAP_SERVERS),
            )
            if not value.strip()
        ]
        if missing:
            raise RuntimeError(
                "缺少必需的基础设施配置："
                + "、".join(missing)
                + "。请照 backend/.env.example 创建 backend/.env，"
                "或先执行 docker compose up -d --wait 起好中间件。"
            )

    @property
    def infra_summary(self) -> str:
        return "DB=PostgreSQL | Cache=Redis | MQ=Kafka"

    @property
    def resolved_upload_dir(self) -> Path:
        """上传目录。未配置时落在 backend/uploads（随代码目录，方便演示）。"""
        return Path(self.UPLOAD_DIR) if self.UPLOAD_DIR.strip() else BASE_DIR / "uploads"


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
