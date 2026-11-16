from fastapi import APIRouter, BackgroundTasks, HTTPException, status
from pydantic import BaseModel, Field

from app.api.schema import MAX_TICKER_LENGTH
from app.core.logger import get_logger
from app.data.rescrape_queue import RescrapeQueue
from app.data.ticker import parse_ticker

router = APIRouter(prefix="/rescrape", tags=["Rescrape"])
logger = get_logger()


class RescrapeRequestBody(BaseModel):
    ticker: str = Field(max_length=MAX_TICKER_LENGTH)


def _enqueue(ticker: str) -> None:
    try:
        RescrapeQueue().schedule(ticker)
    except OSError:
        logger.exception("Could not queue rescrape | ticker=%s", ticker)


@router.post("", status_code=status.HTTP_202_ACCEPTED)
def schedule_rescrape(payload: RescrapeRequestBody, background: BackgroundTasks):
    """Accept a fundamentals refresh; queueing happens after the response."""
    ticker = parse_ticker(payload.ticker.strip().replace(" ", ""))
    if not ticker:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="ticker must use EXCHANGE:SYMBOL format",
        )

    background.add_task(_enqueue, ticker.key)
    return {"ticker": ticker.key, "status": "accepted"}
