"""API route registration."""

from __future__ import annotations

from fastapi import APIRouter

# 导入 fulfillment 触发 handler 注册(@register_handler)
import src.fulfillment  # noqa: F401

from src.api.job_api import router as job_router
from src.api.trigger_api import router as trigger_router


def create_api_router() -> APIRouter:
    """Return the root API router with all sub-routers attached."""
    api_router = APIRouter()
    api_router.include_router(job_router)
    api_router.include_router(trigger_router)
    return api_router


__all__ = ["create_api_router"]
