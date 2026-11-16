# app/api/__init_.py

import time
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request

from dotenv import load_dotenv
from app.api.overview import router as overview
from app.api.analytics import router as analytics
from app.api.correlation import router as correlation
from app.api.holdings import router as holdings
from app.api.performance import router as performance
from app.api.watchlist import router as watchlist
from app.api.metadata import router as metadata
from app.api.quote import router as quote
from app.api.system import router as system
from app.api.rescrape import router as rescrape
from app.core.logger import get_logger
from app.core.security import SECURITY_HEADERS, load_api_secret, require_api_secret

load_dotenv()

logger = get_logger()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # Refuse to start without a strong shared secret.
    load_api_secret()
    yield


app = FastAPI(
    title="HSFW BE",
    lifespan=lifespan,
    dependencies=[Depends(require_api_secret)],
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)
app.include_router(overview)
app.include_router(analytics)
app.include_router(correlation)
app.include_router(holdings)
app.include_router(performance)
app.include_router(watchlist)
app.include_router(metadata)
app.include_router(quote)
app.include_router(system)
app.include_router(rescrape)


@app.middleware("http")
async def security_headers(request: Request, call_next):
    response = await call_next(request)
    for name, value in SECURITY_HEADERS.items():
        response.headers.setdefault(name, value)
    return response


@app.middleware("http")
async def log_request(request: Request, call_next):
    """Record every completed API request in the live API log."""
    started_at = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        logger.info(
            "API request | method=%s path=%s status=%d elapsed_ms=%.1f",
            request.method,
            request.url.path,
            status_code,
            (time.perf_counter() - started_at) * 1000,
        )


@app.get("/")
async def root():
    return {"status": "ok", "service": "HSFW BE"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "app.api:app", host="127.0.0.1", port=8080, reload=False, access_log=False
    )
