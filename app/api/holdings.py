# app/api/routes/holdings.py

from fastapi import APIRouter, Depends, Path, Query
from typing import Optional

from app.api.deps import get_holdings_module
from app.services.holdings import HoldingsModule
from app.services.filters import PortfolioFilters, DateRange
from datetime import date
from app.utils.parsers import sanitize_for_json
from app.api.schema import MAX_LIST_ITEMS, MAX_TICKER_LENGTH, ShortStr

router = APIRouter(prefix="/holdings", tags=["Holdings"])


@router.get("/")
def list_holdings(
    sectors: Optional[str] = Query(
        None, max_length=1000, description="Comma-separated sectors"
    ),
    search: Optional[str] = Query(
        None, max_length=100, description="Search by ticker or company name"
    ),
    module: HoldingsModule = Depends(get_holdings_module),
):
    sectors_list = sectors.split(",") if sectors else []
    filters = PortfolioFilters(
        date_range=DateRange(start=date(2000, 1, 1), end=date.today()),
        sectors=[sec.title() for sec in sectors_list],
    )
    results = module.get_holdings_list(filters)

    if search:
        q = search.lower()
        results = [
            r
            for r in results
            if q in r.get("ticker", "").lower() or q in r.get("name", "").lower()
        ]

    return results


@router.get("/{ticker}")
def get_holding_detail(
    ticker: str = Path(max_length=MAX_TICKER_LENGTH),
    timeframe: str = Query("1m", pattern="^(1d|1w|1m|3m|6m|1y|5y|all)$"),
    overlays: list[ShortStr] = Query(
        default_factory=list, max_length=MAX_LIST_ITEMS
    ),
    module: HoldingsModule = Depends(get_holdings_module),
):
    result = module.get_holding_detail(
        ticker=ticker.upper(),
        timeframe=timeframe,
        overlays=overlays,
    )
    return sanitize_for_json(result)
