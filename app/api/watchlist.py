# app/api/routes/watchlist.py

from fastapi import APIRouter, Depends, Path, Query

from app.api.deps import get_watchlist_module
from app.data.gsheet import GSheet_Manager
from app.services.watchlist import WatchlistModule

from pydantic import BaseModel, Field
from app.api.schema import MAX_LIST_ITEMS, MAX_TICKER_LENGTH, ShortStr
from fastapi import HTTPException
from app.data.gsheet import WatchlistNotFoundError

router = APIRouter(prefix="/watchlist", tags=["Watchlist"])


@router.get("/")
def get_watchlist(module: WatchlistModule = Depends(get_watchlist_module)):
    items = GSheet_Manager().fetch_watchlist()
    return module.get_watchlist(items)


@router.get("/{ticker}")
def get_watchlist_detail(
    ticker: str = Path(max_length=MAX_TICKER_LENGTH),
    timeframe: str = Query("1m", pattern="^(1d|1w|1m|3m|6m|1y|5y|all)$"),
    overlays: list[ShortStr] = Query(
        default_factory=list, max_length=MAX_LIST_ITEMS
    ),
    module: WatchlistModule = Depends(get_watchlist_module),
):
    return module.get_watchlist_detail(
        ticker=ticker.upper(),
        timeframe=timeframe,
        overlays=overlays,
    )


class WatchlistUpsert(BaseModel):
    note: str | None = Field(default=None, max_length=2000)
    criteria: str | None = Field(default=None, max_length=2000)
    tags: list[ShortStr] | None = Field(default=None, max_length=20)


@router.put("/{ticker:path}")
def upsert_watchlist_item(
    payload: WatchlistUpsert, ticker: str = Path(max_length=MAX_TICKER_LENGTH)
):
    try:
        return GSheet_Manager().upsert_watchlist_row(
            ticker=ticker,
            note=payload.note,
            criteria=payload.criteria,
            tags=payload.tags,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.delete("/{ticker:path}")
def delete_watchlist_item(ticker: str = Path(max_length=MAX_TICKER_LENGTH)):
    try:
        GSheet_Manager().delete_watchlist_row(ticker)
    except WatchlistNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"status": "ok"}
