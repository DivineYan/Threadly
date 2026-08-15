"""Cogniflow application entry (沿用 ir-ops lifespan 形态)."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

# Windows: aiopg(peewee-async 2.x backend)需 SelectorEventLoop
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from loguru import logger as log

from src.api import create_api_router
from src.config import get_settings
from src.database import close_database, init_database
from src.database.connection_budget import validate_connection_budget

settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage application lifespan: init DB only. 迁移由 `python -m src.database.migrate` 单独跑."""
    budget = validate_connection_budget(settings)
    log.info(
        "database budget role=api required={} available={} process_max={}",
        budget.required,
        budget.available,
        budget.api_per_process,
    )
    app.state.settings = settings
    app.state.db_manager = init_database(settings, databases=("ops", "guardrail"))
    log.info("Cogniflow API started on port {}", settings.server.port)
    try:
        yield
    finally:
        await close_database()


app = FastAPI(title="Cogniflow", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(create_api_router())

# 静态文件: mock 生图占位图(GET /static/images/xxx.png)
from pathlib import Path as _Path  # noqa: E402
_static_dir = _Path(__file__).parent / "static"
_static_dir.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=str(_static_dir)), name="static")


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


def main() -> None:
    # Windows + aiopg 必须 SelectorEventLoop; uvicorn.run 会自建 loop 覆盖 policy,
    # 故手动建 loop + Server, 保证 loop 类型在我们手里.
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        loop = asyncio.SelectorEventLoop()
    else:
        loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    config = uvicorn.Config(app, host="0.0.0.0", port=settings.server.port, loop=loop)
    server = uvicorn.Server(config)
    loop.run_until_complete(server.serve())


if __name__ == "__main__":
    main()
