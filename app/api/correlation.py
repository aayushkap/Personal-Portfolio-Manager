# app/api/correlation.py

from typing import Literal
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from app.services.correlation import CorrelationModule, Period
from app.api.deps import get_correlation_module
from app.api.schema import ShortStrList

router = APIRouter(prefix="/correlation", tags=["Correlation"])


class CorrelationRequest(BaseModel):
    instruments: ShortStrList
    period: Period = "1y"
    mode: Literal["pearson", "regression"] = "pearson"


@router.post("")
def get_correlation(
    body: CorrelationRequest,
    module: CorrelationModule = Depends(get_correlation_module),
):
    return module.get_matrix(body.instruments, body.period, body.mode)
