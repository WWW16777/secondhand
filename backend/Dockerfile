# 多阶段构建：编译期依赖（gcc）留在 builder，运行镜像只带已装好的包。
# 好处：运行镜像更小，攻击面更小；不需要在线上镜像里保留编译器。
ARG PYTHON_VERSION=3.12

# ------------------------------- builder -------------------------------
FROM python:${PYTHON_VERSION}-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY backend/requirements.txt ./
# 装到独立前缀，方便整目录拷进运行镜像
RUN pip install --prefix=/install -r requirements.txt

# ------------------------------- runtime -------------------------------
FROM python:${PYTHON_VERSION}-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai

# curl 只给 HEALTHCHECK 用
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 appuser

COPY --from=builder /install /usr/local

# 保持与仓库一致的相对目录结构：/srv/backend/app + /srv/frontend
WORKDIR /srv/backend
COPY backend/app ./app
COPY backend/alembic.ini ./
COPY backend/migrations ./migrations
COPY frontend /srv/frontend

# 上传目录要在切用户之前建好并交给运行用户，否则容器里的上传会 Permission denied
RUN mkdir -p /srv/backend/uploads && chown -R appuser:appuser /srv

# 不以 root 运行：容器逃逸的最后一道门槛
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=25s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8000/health || exit 1

# 单 worker 是刻意的：预约发布调度器与缓存对账任务是进程内的。
# 要扩多副本，必须先把这两个任务改成分布式调度（调度器已加 Redis 锁，
# 但把后台任务和 API 实例绑在一起本身就不该是最终形态）。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
