"""图片上传 API: 收文件 → 返回 base64(供生图 leaf 内嵌传大模型, 不依赖图对外可达).

不存盘: 试生图场景图随请求走, 避免本地 static 对外部模型不可达的问题.
若后续接自部署模型/公网部署, 可切换为存盘返 URL(image_store), 前端不动.
"""

from __future__ import annotations

import base64

from fastapi import APIRouter, HTTPException, UploadFile, File

router = APIRouter(prefix="/api/v1/upload", tags=["Upload"])

# 限制: 仅图片, 10MB 上限
ALLOWED_CONTENT_TYPES = {"image/jpeg", "image/png", "image/webp"}
MAX_BYTES = 10 * 1024 * 1024


@router.post("/image")
async def upload_image(file: UploadFile = File(...)) -> dict:
    """收图片文件, 返回 data URL(base64 内嵌). 供生图 leaf payload 直接用."""
    if file.content_type not in ALLOWED_CONTENT_TYPES:
        raise HTTPException(400, f"仅支持 {', '.join(ALLOWED_CONTENT_TYPES)}")
    raw = await file.read()
    if not raw:
        raise HTTPException(400, "空文件")
    if len(raw) > MAX_BYTES:
        raise HTTPException(413, "图超过 10MB 限制")
    b64 = base64.b64encode(raw).decode("ascii")
    return {
        "data_url": f"data:{file.content_type};base64,{b64}",
        "mime": file.content_type,
        "size": len(raw),
        "filename": file.filename,
    }
