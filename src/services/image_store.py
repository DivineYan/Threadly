"""Mock 图存储服务: 生成本地占位 PNG(带 prompt 文字水印), 存 static/images/.
真接生图 API(SD/即梦)时, 图直接存这目录或对象存储, URL 指向 GET /static/images/{file}.
M4: 用 Pillow 画简单占位图(灰底+文字); Pillow 未装则退化为纯文本文件.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

STATIC_DIR = Path(__file__).resolve().parent.parent.parent / "static" / "images"
STATIC_DIR.mkdir(parents=True, exist_ok=True)


def save_mock_image(prompt_text: str, seed: str) -> str:
    """生成占位图, 返回文件名(不含路径). 同 seed+prompt 同图(幂等).
    无 Pillow 时写 .txt 占位(前端能展示 URL 即可)."""
    h = hashlib.sha256(f"{seed}:{prompt_text[:50]}".encode()).hexdigest()[:12]
    filename = f"mock_{h}.png"
    filepath = STATIC_DIR / filename
    if filepath.exists():
        return filename  # 幂等
    try:
        from PIL import Image, ImageDraw, ImageFont
        img = Image.new("RGB", (400, 400), color=(244, 242, 237))
        draw = ImageDraw.Draw(img)
        # 边框(Swiss 线性)
        draw.rectangle([1, 1, 398, 398], outline=(212, 209, 202), width=1)
        # seed 标签
        draw.text((16, 16), f"seed: {seed[:8]}", fill=(107, 127, 110))
        # prompt 文字(截断)
        text = prompt_text[:60] + ("..." if len(prompt_text) > 60 else "")
        try:
            font = ImageFont.truetype("arial.ttf", 14)
        except OSError:
            font = ImageFont.load_default()
        # 简单换行
        y = 200
        for line in [text[i:i+40] for i in range(0, len(text), 40)]:
            draw.text((16, y), line, fill=(26, 26, 26), font=font)
            y += 20
        img.save(filepath, "PNG")
    except ImportError:
        # 无 Pillow: 写文本占位
        filepath = filepath.with_suffix(".txt")
        filepath.write_text(f"mock image\nseed: {seed}\nprompt: {prompt_text}", encoding="utf-8")
        return filepath.name
    return filename


def image_url(filename: str) -> str:
    """返回可访问 URL."""
    return f"/static/images/{filename}"


__all__ = ["save_mock_image", "image_url", "STATIC_DIR"]
