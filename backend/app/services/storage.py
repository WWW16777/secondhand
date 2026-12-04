"""图片存储。

文件落在本地目录（``settings.resolved_upload_dir``），数据库里只存 URL。
生产该换成对象存储（OSS / S3 / MinIO），但接口形态不变 —— 这一层是唯一需要改的地方。

三道校验，缺一不可：
1. **大小**：先读 ``max+1`` 字节再判断，不能先 ``read()`` 全部（内存会被打爆）；
2. **真实类型**：看文件头魔数，不看 ``Content-Type``（客户端可以随便填）；
3. **文件名**：完全由服务端生成，绝不用客户端传来的名字（``../../etc/passwd``）。
"""
from __future__ import annotations

import asyncio
import uuid
from pathlib import Path

from fastapi import UploadFile

from app.core.config import settings
from app.core.exceptions import PayloadTooLargeError, UnsupportedMediaTypeError
from app.core.logging import get_logger

logger = get_logger(__name__)

# 只放行浏览器能安全渲染的位图。刻意不收 SVG：
# SVG 是 XML，可以内嵌 <script>，同源托管时等于存储型 XSS。
_MAGIC: tuple[tuple[bytes, str], ...] = (
    (b"\xff\xd8\xff", "jpg"),
    (b"\x89PNG\r\n\x1a\n", "png"),
    (b"GIF87a", "gif"),
    (b"GIF89a", "gif"),
)


def _detect_type(data: bytes) -> str:
    for magic, ext in _MAGIC:
        if data.startswith(magic):
            return ext
    # WEBP: RIFF....WEBP
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    raise UnsupportedMediaTypeError("只支持 JPG / PNG / WEBP / GIF 图片")


async def save_image(upload: UploadFile) -> str:
    """保存上传图片，返回可访问的 URL 路径。"""
    limit = settings.UPLOAD_MAX_BYTES
    # 多读 1 字节用于判断"是否超限"，避免把超大文件整个读进内存
    data = await upload.read(limit + 1)
    if len(data) > limit:
        raise PayloadTooLargeError(f"图片不能超过 {limit // 1024 // 1024} MB")
    if not data:
        raise UnsupportedMediaTypeError("文件为空")

    ext = _detect_type(data)
    name = f"{uuid.uuid4().hex}.{ext}"
    target_dir: Path = settings.resolved_upload_dir
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / name

    # 写盘是阻塞 IO，放线程池里做，别卡住事件循环
    await asyncio.to_thread(target.write_bytes, data)
    logger.info("图片已保存：%s（%d 字节）", name, len(data))
    return f"{settings.UPLOAD_URL_PREFIX}/{name}"
