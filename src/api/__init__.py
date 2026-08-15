"""API route registration."""

from __future__ import annotations

from fastapi import APIRouter

# 导入 fulfillment + imagegen 触发 handler 注册(@register_handler)
import src.fulfillment  # noqa: F401
import src.imagegen  # noqa: F401
import src.analysis  # noqa: F401

from src.api.analysis_api import router as analysis_router
from src.api.job_api import router as job_router
from src.api.prompt_api import router as prompt_router
from src.api.trigger_api import router as trigger_router
from src.api.upload_api import router as upload_router
from src.api.product_api import router as product_router
from src.api.experiment_api import router as experiment_router


def create_api_router() -> APIRouter:
    """Return the root API router with all sub-routers attached."""
    api_router = APIRouter()
    api_router.include_router(job_router)
    api_router.include_router(trigger_router)
    api_router.include_router(prompt_router)
    api_router.include_router(analysis_router)
    api_router.include_router(upload_router)
    api_router.include_router(product_router)
    api_router.include_router(experiment_router)
    return api_router


__all__ = ["create_api_router"]
