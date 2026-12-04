"""应用入口。

职责：
1. 生命周期管理（建表、种子数据、启动 MQ 消费者与调度器、优雅关闭）
2. 注册全局异常处理器，统一响应格式
3. 挂载限流中间件、CORS、静态前端
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy.exc import IntegrityError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.cors import CORSMiddleware

from app.api.v1.router import api_router
from app.core.config import settings
from app.core.exceptions import BizError, ErrorCode
from app.core.logging import get_logger, setup_logging
from app.db.seed import seed_data
from app.db.session import close_db, init_db
from app.infra.broker import close_broker, get_broker, start_broker_with_retry
from app.infra.cache import close_cache, get_cache, wait_cache_ready
from app.infra.ratelimit import RateLimitMiddleware
from app.worker import (
    register_consumers,
    start_cache_reconciler,
    start_scheduler,
    stop_cache_reconciler,
    stop_scheduler,
)

logger = get_logger(__name__)

FRONTEND_DIR = Path(__file__).resolve().parents[2] / "frontend"


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    settings.validate_required()  # 缺连接串直接启动失败，不做静默降级
    logger.info("=" * 68)
    logger.info("启动 %s v%s", settings.APP_NAME, settings.APP_VERSION)
    logger.info("基础设施：%s", settings.infra_summary)
    logger.info("=" * 68)

    await init_db()
    await seed_data()

    # 中间件必须在启动时确认可用：宁可起不来，也不要带着连不上的 Redis/Kafka 跑
    await wait_cache_ready()

    broker = get_broker()
    register_consumers(broker)  # 必须先注册再 start
    # Kafka 容器 healthcheck 通过 ≠ 客户端立刻可用，这里带退避重试
    await start_broker_with_retry()

    scheduler_task, scheduler_stop = start_scheduler()
    app.state.scheduler = (scheduler_task, scheduler_stop)

    reconciler_task, reconciler_stop = start_cache_reconciler()
    app.state.cache_reconciler = (reconciler_task, reconciler_stop)

    logger.info("服务已就绪，接口文档：http://127.0.0.1:8000/docs")
    try:
        yield
    finally:
        logger.info("正在关闭服务……")
        await stop_scheduler(scheduler_task, scheduler_stop)
        await stop_cache_reconciler(reconciler_task, reconciler_stop)
        await close_broker()
        await close_cache()
        await close_db()
        logger.info("已安全退出")


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description=(
        "基于 FastAPI + PostgreSQL(异步 ORM) + Redis + Kafka 的闲置物品二手交易平台后端。\n\n"
        "- **四层架构**：API / Service / Repository / Model\n"
        "- **认证授权**：JWT + Redis 黑名单失效，管理员违规下架\n"
        "- **数据优化**：JSONB 标签、联合索引、Redis 缓存/限流/分布式锁防超卖\n"
        "- **业务消息**：预约发布、订单状态机、模拟支付、Kafka 异步写站内信"
    ),
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

# ---------------------------- 中间件 ----------------------------
# 鉴权走 Authorization 头里的 Bearer 令牌，不依赖 cookie，所以不需要
# allow_credentials —— 而且 CORS 规范禁止 `*` 与 credentials 同时使用，
# 浏览器会直接拒绝这种响应。开发期放开来源即可。
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(
    RateLimitMiddleware,
    scope="global",
    # /health 必须排除：K8s / 负载均衡每 10 秒探一次，三个探针就能吃掉大半配额，
    # 最后被限流的会是真实用户。/uploads 是静态图片，不该走 API 配额。
    exclude_paths=(
        "/docs",
        "/redoc",
        "/openapi.json",
        "/favicon.ico",
        "/health",
        f"{settings.UPLOAD_URL_PREFIX}/",
    ),
)


# -------------------------- 全局异常处理 --------------------------
def _envelope(code: int, message: str, data=None, status_code: int = 200) -> JSONResponse:
    return JSONResponse(status_code=status_code,content={"code": code, "message": message, "data": data},)


@app.exception_handler(BizError)
async def biz_error_handler(request: Request, exc: BizError) -> JSONResponse:
    return _envelope(exc.code, exc.message, exc.data, exc.http_status)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    details = [{"field": ".".join(str(x) for x in err["loc"][1:]), "msg": err["msg"]}for err in exc.errors()]
    first = details[0]["msg"] if details else "参数不合法"
    return _envelope(ErrorCode.PARAM_ERROR, f"参数校验失败：{first}", {"errors": details}, 422)


@app.exception_handler(StarletteHTTPException)
async def http_error_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    return _envelope(exc.status_code * 100, str(exc.detail), None, exc.status_code)


@app.exception_handler(IntegrityError)
async def integrity_error_handler(request: Request, exc: IntegrityError) -> JSONResponse:
    """数据库约束冲突的兜底：统一 409，而不是落到最后变成 500。

    各 Service 已经尽可能做了"先查后写 + 捕获 IntegrityError"，
    但唯一约束是最后一道防线——任何漏掉捕获的新写路径都应该得到 409 而不是 500。
    这里不返回原始报错：``exc`` 里带表名、列名、甚至值，属于信息泄露。
    """
    logger.warning(
        "数据库约束冲突：%s %s（%s）",
        request.method,
        request.url.path,
        type(exc.orig).__name__,
    )
    return _envelope(ErrorCode.CONFLICT, "数据冲突，请刷新后重试", None, 409)


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("未捕获异常：%s %s", request.method, request.url.path)
    return _envelope(ErrorCode.INTERNAL_ERROR, "服务器内部错误，请稍后重试", None, 500)


# ---------------------------- 路由 ----------------------------
app.include_router(api_router, prefix=settings.API_V1_PREFIX)


@app.get("/health", tags=["系统"], summary="健康检查（含三个中间件探活）")
async def health():
    """三个依赖全部可达才算健康；任一不可用返回 503。

    只 ping 数据库是不够的：Redis 挂了，限流、黑名单、缓存、分布式锁全部失效，
    服务表面还能响应，实际已经不能正常工作。负载均衡必须能看出这一点。
    """
    from app.db.session import ping_db

    checks: dict[str, bool] = {"database": await ping_db()}
    try:
        checks["cache"] = await get_cache().ping()
    except Exception:  # noqa: BLE001 探活失败就是 down，不往上抛
        checks["cache"] = False
    try:
        checks["broker"] = await get_broker().healthcheck()
    except Exception:  # noqa: BLE001
        checks["broker"] = False

    healthy = all(checks.values())
    down = [name for name, ok in checks.items() if not ok]
    return JSONResponse(
        status_code=200 if healthy else 503,
        content={
            "code": 0 if healthy else ErrorCode.SERVICE_UNAVAILABLE,
            "message": "success" if healthy else f"依赖不可用：{', '.join(down)}",
            "data": {
                "status": "ok" if healthy else "degraded",
                **checks,
                "infra": settings.infra_summary,
            },
        },
    )


# -------------------------- 静态资源 --------------------------
# 上传目录必须先建出来：StaticFiles 在目录不存在时会在**第一次请求**时报错，
# 而不是启动时报错 —— 那种错很难定位。
UPLOAD_DIR = settings.resolved_upload_dir
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
app.mount(
    settings.UPLOAD_URL_PREFIX,
    StaticFiles(directory=str(UPLOAD_DIR)),
    name="uploads",
)

if FRONTEND_DIR.exists():
    app.mount("/", StaticFiles(directory=str(FRONTEND_DIR), html=True), name="frontend")
    logger.info("已挂载前端静态目录：%s", FRONTEND_DIR)
