from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

PATHS = 200_000_000
MIN_PATHS = 1_000
MAX_PATHS = 2_000_000_000
MAX_SYMBOLS = 10_000
MAX_LEGS_PER_SYMBOL = 200
MAX_STREAMER_SYMBOL_LENGTH = 64


class StrikeQuote(BaseModel):
    strike: float = Field(gt=0)
    mid: float = Field(ge=0)
    iv: float = Field(gt=0)
    delta: float = Field(ge=-1, le=1)


class EvaluateRequest(BaseModel):
    symbol: str = Field(min_length=1, max_length=32)
    option_type: Literal["put_credit_vertical"]
    width: float = Field(gt=0)
    dte: int = Field(ge=1)
    close_dte: int = Field(ge=0)
    strikes: list[StrikeQuote] = Field(min_length=1)
    spot: float = Field(gt=0)
    risk_free_rate: float = Field(ge=-0.1, le=1)
    dividend_yield: float = Field(default=0.0, ge=0, le=1)
    realized_vol: float = Field(gt=0, le=5.0)
    drift: float = Field(ge=-1, le=5)
    profit_target: float = Field(gt=0, le=1)
    stop_loss: Optional[float] = Field(default=None, gt=0)
    paths: int = Field(default=PATHS, ge=MIN_PATHS, le=MAX_PATHS)

    @model_validator(mode="after")
    def check_consistency(self):
        if self.close_dte >= self.dte:
            raise ValueError("close_dte must be below dte")
        strikes = [q.strike for q in self.strikes]
        if len(set(strikes)) != len(strikes):
            raise ValueError("strikes must be unique")
        return self


class AnalyzeRequest(BaseModel):
    short_strike: float = Field(gt=0)
    long_strike: float = Field(gt=0)
    credit: float = Field(gt=0)
    expected_pnl: float
    avg_days_held: float = Field(gt=0)
    max_loss: Optional[float] = Field(default=None, gt=0)
    profit_target: Optional[float] = Field(default=None, gt=0, le=1)

    @model_validator(mode="after")
    def check_spread(self):
        if self.short_strike <= self.long_strike:
            raise ValueError("short_strike must be above long_strike")
        if self.credit >= self.short_strike - self.long_strike:
            raise ValueError("credit must be below the width")
        return self


class MarketDataRequest(BaseModel):
    symbols: list[str] = Field(min_length=1, max_length=MAX_SYMBOLS)

    @field_validator("symbols", mode="before")
    @classmethod
    def normalize_symbols(cls, value):
        if not isinstance(value, list):
            return value
        cleaned = (str(s).strip().upper() for s in value)
        return list(dict.fromkeys(s for s in cleaned if s))


class OptionJobRequest(MarketDataRequest):
    pass


class OptionChainRequest(BaseModel):
    symbol: str = Field(min_length=1, max_length=32)
    target_dte: int = Field(default=45, ge=1, le=365)
    min_delta: float = Field(gt=0, lt=1)
    max_delta: float = Field(gt=0, le=1)
    width: float = Field(gt=0)
    close_dte: int = Field(ge=0)

    @field_validator("symbol", mode="before")
    @classmethod
    def normalize_symbol(cls, value):
        return value.strip().upper() if isinstance(value, str) else value

    @model_validator(mode="after")
    def check_range(self):
        if self.min_delta >= self.max_delta:
            raise ValueError("min_delta must be below max_delta")
        if self.close_dte >= self.target_dte:
            raise ValueError("close_dte must be below target_dte")
        return self


class EvaluateBatchRequest(MarketDataRequest):
    target_dte: int = Field(default=45, ge=1, le=365)
    min_delta: float = Field(gt=0, lt=1)
    max_delta: float = Field(gt=0, le=1)
    width: float = Field(gt=0)
    close_dte: int = Field(ge=0)
    risk_free_rate: float = Field(ge=-0.1, le=1)
    drift: float = Field(ge=-1, le=5)
    profit_target: float = Field(gt=0, le=1)
    stop_loss: Optional[float] = Field(default=None, gt=0)
    paths: int = Field(default=PATHS, ge=MIN_PATHS, le=MAX_PATHS)

    @model_validator(mode="after")
    def check_range(self):
        if self.min_delta >= self.max_delta:
            raise ValueError("min_delta must be below max_delta")
        if self.close_dte >= self.target_dte:
            raise ValueError("close_dte must be below target_dte")
        return self


class LiveLeg(BaseModel):
    strike: float = Field(gt=0)
    streamer_symbol: str = Field(min_length=1, max_length=MAX_STREAMER_SYMBOL_LENGTH)


class LiveSymbol(BaseModel):
    symbol: str = Field(min_length=1, max_length=32)
    expiration: str = Field(min_length=1, max_length=16)
    dte: int = Field(ge=1, le=365)
    realized_vol: float = Field(gt=0, le=5.0)
    legs: list[LiveLeg] = Field(min_length=1, max_length=MAX_LEGS_PER_SYMBOL)

    @field_validator("symbol", mode="before")
    @classmethod
    def normalize_symbol(cls, value):
        return value.strip().upper() if isinstance(value, str) else value

    @model_validator(mode="after")
    def check_legs(self):
        strikes = [leg.strike for leg in self.legs]
        if len(set(strikes)) != len(strikes):
            raise ValueError("leg strikes must be unique")
        return self


class LiveEvaluateRequest(BaseModel):
    symbols: list[LiveSymbol] = Field(min_length=1, max_length=MAX_SYMBOLS)
    width: float = Field(gt=0)
    close_dte: int = Field(ge=0)
    risk_free_rate: float = Field(ge=-0.1, le=1)
    drift: float = Field(ge=-1, le=5)
    profit_target: float = Field(gt=0, le=1)
    stop_loss: Optional[float] = Field(default=None, gt=0)
    paths: int = Field(default=PATHS, ge=MIN_PATHS, le=MAX_PATHS)

    @model_validator(mode="after")
    def check_symbols(self):
        names = [s.symbol for s in self.symbols]
        if len(set(names)) != len(names):
            raise ValueError("symbols must be unique")
        if any(self.close_dte >= s.dte for s in self.symbols):
            raise ValueError("close_dte must be below every symbol's dte")
        return self
