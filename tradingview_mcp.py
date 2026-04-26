#!/usr/bin/env python3
"""
TradingView MCP Server

MCP server para acessar dados públicos do TradingView, incluindo:
- Análise técnica (indicadores RSI, MACD, médias móveis, etc.)
- Recomendações de compra/venda baseadas em indicadores
- Dados de múltiplos exchanges e timeframes

Requer: pip install mcp tradingview-ta httpx pydantic
"""

import json
import asyncio
import copy
import os
import time
from enum import Enum
from typing import Optional, List, Dict, Any
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
from threading import Lock

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel, Field, ConfigDict
from tradingview_ta import TA_Handler, Interval, Exchange, TradingView

# ============================================================================
# Constants
# ============================================================================

SUPPORTED_INTERVALS = {
    "1m": Interval.INTERVAL_1_MINUTE,
    "5m": Interval.INTERVAL_5_MINUTES,
    "15m": Interval.INTERVAL_15_MINUTES,
    "30m": Interval.INTERVAL_30_MINUTES,
    "1h": Interval.INTERVAL_1_HOUR,
    "2h": Interval.INTERVAL_2_HOURS,
    "4h": Interval.INTERVAL_4_HOURS,
    "1d": Interval.INTERVAL_1_DAY,
    "1w": Interval.INTERVAL_1_WEEK,
    "1M": Interval.INTERVAL_1_MONTH,
}

SUPPORTED_EXCHANGES = [
    "NASDAQ", "NYSE", "AMEX", "BINANCE", "BINANCEUS", "BYBIT", 
    "COINBASE", "KRAKEN", "BITSTAMP", "BITFINEX", "FTX",
    "B3", "BMV", "BMFBOVESPA",  # Latam
    "LSE", "XETR", "EURONEXT", "SIX",  # Europe
    "TSE", "HKEX", "SSE", "SZSE", "NSE", "BSE",  # Asia
    "ASX",  # Australia
    "FOREX", "FX_IDC", "OANDA",  # Forex
    "CRYPTO", "CRYPTOCAP",  # Crypto
    "INDEX", "DJ", "SP",  # Indices
    "COMEX", "NYMEX", "CME",  # Commodities
]

SUPPORTED_SCREENERS = [
    "america", "brazil", "australia", "canada", "egypt", "germany",
    "india", "israel", "italy", "japan", "mexico", "russia", "spain",
    "sweden", "taiwan", "turkey", "uk", "vietnam", "crypto", "forex",
    "cfd", "hongkong", "indonesia", "korea", "malaysia", "philippines",
    "singapore", "thailand", "china",
]
TRADINGVIEW_TIMEOUT = float(os.getenv("TRADINGVIEW_TIMEOUT", "30"))
TRADINGVIEW_CACHE_TTL = int(os.getenv("TRADINGVIEW_CACHE_TTL", "300"))
TRADINGVIEW_RATE_LIMIT_PER_MIN = int(os.getenv("TRADINGVIEW_RATE_LIMIT_PER_MIN", "10"))
TRADINGVIEW_BATCH_WORKERS = int(os.getenv("TRADINGVIEW_BATCH_WORKERS", "5"))
_TV_CACHE: Dict[str, tuple[float, Dict[str, Any]]] = {}
_TV_CACHE_LOCK = Lock()


class _SyncRateLimiter:
    def __init__(self, max_per_minute: int) -> None:
        self._min_interval = 60.0 / max(max_per_minute, 1)
        self._next_slot = 0.0
        self._lock = Lock()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next_slot:
                time.sleep(self._next_slot - now)
                now = time.monotonic()
            self._next_slot = max(now, self._next_slot) + self._min_interval


_TV_RATE_LIMITER = _SyncRateLimiter(TRADINGVIEW_RATE_LIMIT_PER_MIN)

# ============================================================================
# Initialize MCP Server
# ============================================================================

mcp = FastMCP("tradingview_mcp")

# ============================================================================
# Enums and Input Models
# ============================================================================

class ResponseFormat(str, Enum):
    """Output format for tool responses."""
    MARKDOWN = "markdown"
    JSON = "json"


class IntervalType(str, Enum):
    """Supported timeframe intervals."""
    MIN_1 = "1m"
    MIN_5 = "5m"
    MIN_15 = "15m"
    MIN_30 = "30m"
    HOUR_1 = "1h"
    HOUR_2 = "2h"
    HOUR_4 = "4h"
    DAY_1 = "1d"
    WEEK_1 = "1w"
    MONTH_1 = "1M"


class TechnicalAnalysisInput(BaseModel):
    """Input for technical analysis of a symbol."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    
    symbol: str = Field(
        ..., 
        description="Trading symbol (e.g., 'AAPL', 'BTCUSDT', 'PETR4')",
        min_length=1,
        max_length=20
    )
    exchange: str = Field(
        ...,
        description="Exchange name (e.g., 'NASDAQ', 'BINANCE', 'B3')",
        min_length=1,
        max_length=20
    )
    screener: str = Field(
        default="america",
        description="Market screener region (e.g., 'america', 'brazil', 'crypto')"
    )
    interval: IntervalType = Field(
        default=IntervalType.DAY_1,
        description="Timeframe interval for analysis"
    )
    response_format: ResponseFormat = Field(
        default=ResponseFormat.MARKDOWN,
        description="Output format: 'markdown' for human-readable or 'json' for machine-readable"
    )


class MultiSymbolAnalysisInput(BaseModel):
    """Input for analyzing multiple symbols at once."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    
    symbols: List[str] = Field(
        ...,
        description="List of trading symbols (e.g., ['AAPL', 'GOOGL', 'MSFT'])",
        min_length=1,
        max_length=10
    )
    exchange: str = Field(
        ...,
        description="Exchange name (e.g., 'NASDAQ', 'BINANCE')",
        min_length=1,
        max_length=20
    )
    screener: str = Field(
        default="america",
        description="Market screener region"
    )
    interval: IntervalType = Field(
        default=IntervalType.DAY_1,
        description="Timeframe interval for analysis"
    )
    response_format: ResponseFormat = Field(
        default=ResponseFormat.MARKDOWN,
        description="Output format"
    )


class IndicatorInput(BaseModel):
    """Input for getting specific indicators."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    
    symbol: str = Field(
        ..., 
        description="Trading symbol",
        min_length=1,
        max_length=20
    )
    exchange: str = Field(
        ...,
        description="Exchange name"
    )
    screener: str = Field(
        default="america",
        description="Market screener region"
    )
    interval: IntervalType = Field(
        default=IntervalType.DAY_1,
        description="Timeframe interval"
    )
    indicators: Optional[List[str]] = Field(
        default=None,
        description="Specific indicators to retrieve (e.g., ['RSI', 'MACD.macd', 'EMA20']). If None, returns all."
    )
    response_format: ResponseFormat = Field(
        default=ResponseFormat.JSON,
        description="Output format"
    )


class ScreenerInput(BaseModel):
    """Input for market screener search."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")
    
    screener: str = Field(
        default="america",
        description="Market region to scan (e.g., 'america', 'brazil', 'crypto')"
    )
    exchange: Optional[str] = Field(
        default=None,
        description="Filter by specific exchange (optional)"
    )
    response_format: ResponseFormat = Field(
        default=ResponseFormat.MARKDOWN,
        description="Output format"
    )


class ExchangeListInput(BaseModel):
    """Input for listing available exchanges."""
    model_config = ConfigDict(extra="forbid")
    
    response_format: ResponseFormat = Field(
        default=ResponseFormat.MARKDOWN,
        description="Output format"
    )


# ============================================================================
# Helper Functions
# ============================================================================

def _get_ta_handler(symbol: str, exchange: str, screener: str, interval: IntervalType) -> TA_Handler:
    """Create a TradingView TA_Handler instance."""
    return TA_Handler(
        symbol=symbol.upper(),
        exchange=exchange.upper(),
        screener=screener.lower(),
        interval=SUPPORTED_INTERVALS[interval.value]
    )


def _analysis_cache_key(symbol: str, exchange: str, screener: str, interval: IntervalType) -> str:
    return f"{symbol.upper()}::{exchange.upper()}::{screener.lower()}::{interval.value}"


def _get_cached_analysis(symbol: str, exchange: str, screener: str, interval: IntervalType) -> Optional[Dict[str, Any]]:
    cache_key = _analysis_cache_key(symbol, exchange, screener, interval)
    with _TV_CACHE_LOCK:
        cached = _TV_CACHE.get(cache_key)
        if cached is None:
            return None
        expires_at, payload = cached
        if time.time() >= expires_at:
            _TV_CACHE.pop(cache_key, None)
            return None
        return copy.deepcopy(payload)


def _set_cached_analysis(
    symbol: str,
    exchange: str,
    screener: str,
    interval: IntervalType,
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    cache_key = _analysis_cache_key(symbol, exchange, screener, interval)
    stored = copy.deepcopy(payload)
    with _TV_CACHE_LOCK:
        _TV_CACHE[cache_key] = (time.time() + max(TRADINGVIEW_CACHE_TTL, 1), stored)
    return copy.deepcopy(payload)


def _get_analysis_payload(
    symbol: str,
    exchange: str,
    screener: str,
    interval: IntervalType,
    *,
    use_cache: bool = True,
) -> Dict[str, Any]:
    if use_cache:
        cached = _get_cached_analysis(symbol, exchange, screener, interval)
        if cached is not None:
            return cached

    _TV_RATE_LIMITER.wait()
    handler = _get_ta_handler(symbol, exchange, screener, interval)
    analysis = handler.get_analysis()
    payload = {
        "symbol": symbol.upper(),
        "exchange": exchange.upper(),
        "screener": screener,
        "interval": interval.value,
        "summary": analysis.summary,
        "oscillators": analysis.oscillators,
        "moving_averages": analysis.moving_averages,
        "indicators": analysis.indicators,
    }
    return _set_cached_analysis(symbol, exchange, screener, interval, payload)


def _format_recommendation(rec: str) -> str:
    """Format recommendation with emoji."""
    emoji_map = {
        "STRONG_BUY": "🟢🟢 STRONG BUY",
        "BUY": "🟢 BUY",
        "NEUTRAL": "⚪ NEUTRAL",
        "SELL": "🔴 SELL",
        "STRONG_SELL": "🔴🔴 STRONG SELL",
    }
    return emoji_map.get(rec, rec)


def _format_analysis_markdown(analysis: dict, symbol: str, exchange: str, interval: str) -> str:
    """Format analysis results as markdown."""
    summary = analysis.get("summary", {})
    oscillators = analysis.get("oscillators", {})
    moving_averages = analysis.get("moving_averages", {})
    indicators = analysis.get("indicators", {})
    
    # Build markdown
    lines = [
        f"# Technical Analysis: {symbol} ({exchange})",
        f"**Timeframe:** {interval}",
        f"**Timestamp:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S UTC')}",
        "",
        "## Summary",
        f"**Overall Recommendation:** {_format_recommendation(summary.get('RECOMMENDATION', 'N/A'))}",
        "",
        "| Category | Buy | Neutral | Sell |",
        "|----------|-----|---------|------|",
        f"| **Overall** | {summary.get('BUY', 0)} | {summary.get('NEUTRAL', 0)} | {summary.get('SELL', 0)} |",
        "",
        "## Oscillators",
        f"**Recommendation:** {_format_recommendation(oscillators.get('RECOMMENDATION', 'N/A'))}",
        "",
        "| Oscillator | Value | Signal |",
        "|------------|-------|--------|",
    ]
    
    # Add oscillator details
    osc_compute = oscillators.get("COMPUTE", {})
    for osc_name, signal in osc_compute.items():
        value = indicators.get(osc_name, "N/A")
        if isinstance(value, float):
            value = f"{value:.4f}"
        lines.append(f"| {osc_name} | {value} | {signal} |")
    
    lines.extend([
        "",
        "## Moving Averages",
        f"**Recommendation:** {_format_recommendation(moving_averages.get('RECOMMENDATION', 'N/A'))}",
        "",
        "| Moving Average | Value | Signal |",
        "|----------------|-------|--------|",
    ])
    
    # Add MA details
    ma_compute = moving_averages.get("COMPUTE", {})
    for ma_name, signal in ma_compute.items():
        value = indicators.get(ma_name, "N/A")
        if isinstance(value, float):
            value = f"{value:.4f}"
        lines.append(f"| {ma_name} | {value} | {signal} |")
    
    # Key indicators section
    lines.extend([
        "",
        "## Key Indicators",
        "",
        f"- **RSI (14):** {indicators.get('RSI', 'N/A'):.2f}" if isinstance(indicators.get('RSI'), (int, float)) else f"- **RSI (14):** N/A",
        f"- **MACD:** {indicators.get('MACD.macd', 'N/A'):.4f}" if isinstance(indicators.get('MACD.macd'), (int, float)) else f"- **MACD:** N/A",
        f"- **MACD Signal:** {indicators.get('MACD.signal', 'N/A'):.4f}" if isinstance(indicators.get('MACD.signal'), (int, float)) else f"- **MACD Signal:** N/A",
        f"- **Stochastic %K:** {indicators.get('Stoch.K', 'N/A'):.2f}" if isinstance(indicators.get('Stoch.K'), (int, float)) else f"- **Stochastic %K:** N/A",
        f"- **ADX:** {indicators.get('ADX', 'N/A'):.2f}" if isinstance(indicators.get('ADX'), (int, float)) else f"- **ADX:** N/A",
        f"- **ATR:** {indicators.get('ATR', 'N/A'):.4f}" if isinstance(indicators.get('ATR'), (int, float)) else f"- **ATR:** N/A",
        "",
        "## Price Data",
        f"- **Close:** {indicators.get('close', 'N/A')}",
        f"- **Open:** {indicators.get('open', 'N/A')}",
        f"- **High:** {indicators.get('high', 'N/A')}",
        f"- **Low:** {indicators.get('low', 'N/A')}",
        f"- **Volume:** {indicators.get('volume', 'N/A'):,.0f}" if isinstance(indicators.get('volume'), (int, float)) else f"- **Volume:** N/A",
    ])
    
    return "\n".join(lines)


def _handle_error(e: Exception, symbol: str = "", exchange: str = "") -> str:
    """Handle errors with actionable messages."""
    error_msg = str(e).lower()
    
    if "symbol" in error_msg or "not found" in error_msg:
        return f"Error: Symbol '{symbol}' not found on exchange '{exchange}'. Please verify the symbol and exchange are correct. Use tradingview_list_exchanges to see available exchanges."
    
    if "exchange" in error_msg:
        return f"Error: Exchange '{exchange}' is not valid. Use tradingview_list_exchanges to see supported exchanges."
    
    if "screener" in error_msg:
        return f"Error: Invalid screener region. Supported screeners: {', '.join(SUPPORTED_SCREENERS)}"
    
    if "timeout" in error_msg or "connection" in error_msg:
        return "Error: Connection to TradingView timed out. Please try again."
    
    return f"Error: {str(e)}"


def with_timeout(timeout: float = TRADINGVIEW_TIMEOUT):
    """Run blocking tradingview-ta work in a worker thread with a timeout."""
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            try:
                return await asyncio.wait_for(
                    asyncio.to_thread(func, *args, **kwargs),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                return f"Error: TradingView request timed out after {timeout:.0f}s."
        return wrapper
    return decorator


# ============================================================================
# MCP Tools
# ============================================================================

@mcp.tool(
    name="tradingview_get_analysis",
    annotations={
        "title": "Get Technical Analysis",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True
    }
)
@with_timeout()
def tradingview_get_analysis(params: TechnicalAnalysisInput) -> str:
    """
    Get comprehensive technical analysis for a symbol from TradingView.
    
    Returns buy/sell recommendations based on multiple technical indicators including
    oscillators (RSI, MACD, Stochastic, etc.) and moving averages (SMA, EMA).
    
    Args:
        params (TechnicalAnalysisInput): Input parameters containing:
            - symbol (str): Trading symbol (e.g., 'AAPL', 'BTCUSDT')
            - exchange (str): Exchange name (e.g., 'NASDAQ', 'BINANCE')
            - screener (str): Market region (e.g., 'america', 'crypto')
            - interval (IntervalType): Timeframe (1m, 5m, 15m, 30m, 1h, 2h, 4h, 1d, 1w, 1M)
            - response_format (ResponseFormat): Output format (markdown/json)
    
    Returns:
        str: Technical analysis with recommendations and indicator values
        
    Examples:
        - AAPL on NASDAQ: symbol='AAPL', exchange='NASDAQ', screener='america'
        - BTCUSDT on Binance: symbol='BTCUSDT', exchange='BINANCE', screener='crypto'
        - PETR4 on B3: symbol='PETR4', exchange='BMFBOVESPA', screener='brazil'
    """
    try:
        result = _get_analysis_payload(
            params.symbol,
            params.exchange,
            params.screener,
            params.interval,
        )
        result["timestamp"] = datetime.now().isoformat()
        
        if params.response_format == ResponseFormat.JSON:
            return json.dumps(result, indent=2, default=str)
        else:
            return _format_analysis_markdown(
                result, 
                params.symbol.upper(), 
                params.exchange.upper(),
                params.interval.value
            )
            
    except Exception as e:
        return _handle_error(e, params.symbol, params.exchange)


@mcp.tool(
    name="tradingview_get_indicators",
    annotations={
        "title": "Get Specific Indicators",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True
    }
)
@with_timeout()
def tradingview_get_indicators(params: IndicatorInput) -> str:
    """
    Get specific technical indicator values for a symbol.
    
    Retrieves raw indicator values without buy/sell signals. Useful for custom
    analysis or when you need specific indicator values.
    
    Args:
        params (IndicatorInput): Input parameters containing:
            - symbol (str): Trading symbol
            - exchange (str): Exchange name
            - screener (str): Market region
            - interval (IntervalType): Timeframe
            - indicators (List[str], optional): Specific indicators to retrieve
            - response_format (ResponseFormat): Output format
    
    Returns:
        str: Indicator values in requested format
        
    Available Indicators:
        - Price: open, high, low, close, volume, change, change_abs
        - Moving Averages: SMA10, SMA20, SMA30, SMA50, SMA100, SMA200, EMA10, EMA20, EMA30, EMA50, EMA100, EMA200
        - Oscillators: RSI, RSI[1], Stoch.K, Stoch.D, CCI20, ADX, AO, Mom, MACD.macd, MACD.signal
        - Volatility: ATR, Volatility.D, Volatility.W, Volatility.M
        - Trend: ADX, ADX+DI, ADX-DI, ADX+DI[1], ADX-DI[1]
        - Volume: volume, VWMA, VWAP
        - Bollinger: BB.upper, BB.lower
        - Pivot Points: Pivot.M.Classic.S1, Pivot.M.Classic.R1, etc.
    """
    try:
        analysis_payload = _get_analysis_payload(
            params.symbol,
            params.exchange,
            params.screener,
            params.interval,
        )
        all_indicators = analysis_payload["indicators"]
        
        # Filter if specific indicators requested
        if params.indicators:
            filtered = {}
            for ind in params.indicators:
                if ind in all_indicators:
                    filtered[ind] = all_indicators[ind]
                else:
                    filtered[ind] = f"Not found (available: {', '.join(list(all_indicators.keys())[:10])}...)"
            indicators_result = filtered
        else:
            indicators_result = all_indicators
        
        result = {
            "symbol": params.symbol.upper(),
            "exchange": params.exchange.upper(),
            "interval": params.interval.value,
            "timestamp": datetime.now().isoformat(),
            "indicators": indicators_result
        }
        
        if params.response_format == ResponseFormat.JSON:
            return json.dumps(result, indent=2, default=str)
        else:
            lines = [
                f"# Indicators: {params.symbol.upper()} ({params.exchange.upper()})",
                f"**Interval:** {params.interval.value}",
                "",
                "| Indicator | Value |",
                "|-----------|-------|"
            ]
            for name, value in indicators_result.items():
                if isinstance(value, float):
                    value = f"{value:.6f}"
                lines.append(f"| {name} | {value} |")
            return "\n".join(lines)
            
    except Exception as e:
        return _handle_error(e, params.symbol, params.exchange)


@mcp.tool(
    name="tradingview_multi_analysis",
    annotations={
        "title": "Analyze Multiple Symbols",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True
    }
)
@with_timeout()
def tradingview_multi_analysis(params: MultiSymbolAnalysisInput) -> str:
    """
    Get technical analysis for multiple symbols at once.
    
    Useful for comparing multiple assets or scanning a watchlist.
    
    Args:
        params (MultiSymbolAnalysisInput): Input parameters containing:
            - symbols (List[str]): List of trading symbols (max 10)
            - exchange (str): Exchange name (same for all symbols)
            - screener (str): Market region
            - interval (IntervalType): Timeframe
            - response_format (ResponseFormat): Output format
    
    Returns:
        str: Comparison table with recommendations for all symbols
    """
    results = []
    errors = []

    def _analyze_symbol(symbol: str) -> Dict[str, Any]:
        analysis_payload = _get_analysis_payload(
            symbol,
            params.exchange,
            params.screener,
            params.interval,
        )
        summary = analysis_payload["summary"]
        indicators = analysis_payload["indicators"]
        return {
            "symbol": symbol.upper(),
            "recommendation": summary.get("RECOMMENDATION", "N/A"),
            "buy_signals": summary.get("BUY", 0),
            "neutral_signals": summary.get("NEUTRAL", 0),
            "sell_signals": summary.get("SELL", 0),
            "rsi": indicators.get("RSI"),
            "macd": indicators.get("MACD.macd"),
            "close": indicators.get("close"),
            "change_percent": indicators.get("change"),
        }

    symbols = params.symbols[:10]
    max_workers = max(1, min(TRADINGVIEW_BATCH_WORKERS, len(symbols)))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_map = {executor.submit(_analyze_symbol, symbol): symbol for symbol in symbols}
        for future, symbol in future_map.items():
            try:
                results.append(future.result())
            except Exception as e:
                errors.append({"symbol": symbol, "error": str(e)})
    
    output = {
        "exchange": params.exchange.upper(),
        "interval": params.interval.value,
        "timestamp": datetime.now().isoformat(),
        "results": results,
        "errors": errors if errors else None
    }
    
    if params.response_format == ResponseFormat.JSON:
        return json.dumps(output, indent=2, default=str)
    else:
        lines = [
            f"# Multi-Symbol Analysis ({params.exchange.upper()})",
            f"**Interval:** {params.interval.value}",
            f"**Symbols:** {len(results)} analyzed, {len(errors)} errors",
            "",
            "| Symbol | Recommendation | Buy | Neutral | Sell | RSI | Change % |",
            "|--------|---------------|-----|---------|------|-----|----------|"
        ]
        
        for r in results:
            rsi = f"{r['rsi']:.1f}" if r['rsi'] else "N/A"
            change = f"{r['change_percent']:.2f}%" if r['change_percent'] else "N/A"
            rec = _format_recommendation(r['recommendation'])
            lines.append(
                f"| {r['symbol']} | {rec} | {r['buy_signals']} | {r['neutral_signals']} | {r['sell_signals']} | {rsi} | {change} |"
            )
        
        if errors:
            lines.extend(["", "### Errors"])
            for err in errors:
                lines.append(f"- **{err['symbol']}**: {err['error']}")
        
        return "\n".join(lines)


@mcp.tool(
    name="tradingview_get_recommendation",
    annotations={
        "title": "Get Quick Recommendation",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True
    }
)
@with_timeout()
def tradingview_get_recommendation(params: TechnicalAnalysisInput) -> str:
    """
    Get a quick buy/sell recommendation for a symbol.
    
    Returns a simplified recommendation summary without detailed indicator values.
    Useful for quick screening or watchlist monitoring.
    
    Args:
        params (TechnicalAnalysisInput): Input parameters
    
    Returns:
        str: Quick recommendation summary
    """
    try:
        analysis_payload = _get_analysis_payload(
            params.symbol,
            params.exchange,
            params.screener,
            params.interval,
        )
        summary = analysis_payload["summary"]
        oscillators = analysis_payload["oscillators"]
        moving_averages = analysis_payload["moving_averages"]
        result = {
            "symbol": params.symbol.upper(),
            "exchange": params.exchange.upper(),
            "interval": params.interval.value,
            "recommendation": summary.get("RECOMMENDATION", "N/A"),
            "buy_signals": summary.get("BUY", 0),
            "neutral_signals": summary.get("NEUTRAL", 0),
            "sell_signals": summary.get("SELL", 0),
            "oscillators_recommendation": oscillators.get("RECOMMENDATION", "N/A"),
            "moving_averages_recommendation": moving_averages.get("RECOMMENDATION", "N/A"),
        }
        
        if params.response_format == ResponseFormat.JSON:
            return json.dumps(result, indent=2)
        else:
            return f"""## {params.symbol.upper()} ({params.exchange.upper()}) - {params.interval.value}

**Overall:** {_format_recommendation(result['recommendation'])}
- Buy Signals: {result['buy_signals']}
- Neutral: {result['neutral_signals']}
- Sell Signals: {result['sell_signals']}

**Oscillators:** {_format_recommendation(result['oscillators_recommendation'])}
**Moving Averages:** {_format_recommendation(result['moving_averages_recommendation'])}"""
            
    except Exception as e:
        return _handle_error(e, params.symbol, params.exchange)


@mcp.tool(
    name="tradingview_list_exchanges",
    annotations={
        "title": "List Supported Exchanges",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False
    }
)
@with_timeout()
def tradingview_list_exchanges(params: ExchangeListInput) -> str:
    """
    List all supported exchanges and screeners.
    
    Use this to find the correct exchange and screener values for other tools.
    
    Args:
        params (ExchangeListInput): Input parameters
    
    Returns:
        str: List of supported exchanges and screeners with usage examples
    """
    result = {
        "exchanges": SUPPORTED_EXCHANGES,
        "screeners": SUPPORTED_SCREENERS,
        "intervals": list(SUPPORTED_INTERVALS.keys()),
        "examples": {
            "US Stocks": {"symbol": "AAPL", "exchange": "NASDAQ", "screener": "america"},
            "Crypto (Binance)": {"symbol": "BTCUSDT", "exchange": "BINANCE", "screener": "crypto"},
            "Crypto (Coinbase)": {"symbol": "BTCUSD", "exchange": "COINBASE", "screener": "crypto"},
            "Brazil (B3)": {"symbol": "PETR4", "exchange": "BMFBOVESPA", "screener": "brazil"},
            "Forex": {"symbol": "EURUSD", "exchange": "FX_IDC", "screener": "forex"},
            "Germany": {"symbol": "SAP", "exchange": "XETR", "screener": "germany"},
            "UK": {"symbol": "HSBA", "exchange": "LSE", "screener": "uk"},
            "India": {"symbol": "RELIANCE", "exchange": "NSE", "screener": "india"},
            "Japan": {"symbol": "7203", "exchange": "TSE", "screener": "japan"},
        }
    }
    
    if params.response_format == ResponseFormat.JSON:
        return json.dumps(result, indent=2)
    else:
        lines = [
            "# TradingView Supported Exchanges & Screeners",
            "",
            "## Exchanges",
            ""
        ]
        
        # Group exchanges by category
        categories = {
            "US": ["NASDAQ", "NYSE", "AMEX"],
            "Crypto": ["BINANCE", "BINANCEUS", "BYBIT", "COINBASE", "KRAKEN", "BITSTAMP", "BITFINEX", "CRYPTO", "CRYPTOCAP"],
            "Europe": ["LSE", "XETR", "EURONEXT", "SIX"],
            "Latin America": ["B3", "BMV", "BMFBOVESPA"],
            "Asia": ["TSE", "HKEX", "SSE", "SZSE", "NSE", "BSE"],
            "Forex": ["FOREX", "FX_IDC", "OANDA"],
            "Indices": ["INDEX", "DJ", "SP"],
            "Commodities": ["COMEX", "NYMEX", "CME"],
        }
        
        for cat, exs in categories.items():
            lines.append(f"**{cat}:** {', '.join(exs)}")
        
        lines.extend([
            "",
            "## Screeners (Market Regions)",
            f"{', '.join(SUPPORTED_SCREENERS)}",
            "",
            "## Intervals",
            f"{', '.join(SUPPORTED_INTERVALS.keys())}",
            "",
            "## Usage Examples",
            ""
        ])
        
        for name, example in result["examples"].items():
            lines.append(f"- **{name}**: symbol='{example['symbol']}', exchange='{example['exchange']}', screener='{example['screener']}'")
        
        return "\n".join(lines)


@mcp.tool(
    name="tradingview_pivot_points",
    annotations={
        "title": "Get Pivot Points",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True
    }
)
@with_timeout()
def tradingview_pivot_points(params: TechnicalAnalysisInput) -> str:
    """
    Get pivot point levels for a symbol (support and resistance levels).
    
    Returns Classic pivot points including:
    - Pivot Point (P)
    - Support levels (S1, S2, S3)
    - Resistance levels (R1, R2, R3)
    
    Args:
        params (TechnicalAnalysisInput): Input parameters
    
    Returns:
        str: Pivot points with support and resistance levels
    """
    try:
        analysis_payload = _get_analysis_payload(
            params.symbol,
            params.exchange,
            params.screener,
            params.interval,
        )
        indicators = analysis_payload["indicators"]
        
        # Extract pivot points
        pivot_keys = [
            "Pivot.M.Classic.S3", "Pivot.M.Classic.S2", "Pivot.M.Classic.S1",
            "Pivot.M.Classic.Middle",
            "Pivot.M.Classic.R1", "Pivot.M.Classic.R2", "Pivot.M.Classic.R3",
        ]
        
        pivots = {}
        for key in pivot_keys:
            if key in indicators:
                short_key = key.replace("Pivot.M.Classic.", "")
                pivots[short_key] = indicators[key]
        
        # Also get Fibonacci pivots if available
        fib_keys = [
            "Pivot.M.Fibonacci.S3", "Pivot.M.Fibonacci.S2", "Pivot.M.Fibonacci.S1",
            "Pivot.M.Fibonacci.Middle",
            "Pivot.M.Fibonacci.R1", "Pivot.M.Fibonacci.R2", "Pivot.M.Fibonacci.R3",
        ]
        
        fib_pivots = {}
        for key in fib_keys:
            if key in indicators:
                short_key = key.replace("Pivot.M.Fibonacci.", "Fib_")
                fib_pivots[short_key] = indicators[key]
        
        result = {
            "symbol": params.symbol.upper(),
            "exchange": params.exchange.upper(),
            "interval": params.interval.value,
            "current_price": indicators.get("close"),
            "classic_pivots": pivots,
            "fibonacci_pivots": fib_pivots
        }
        
        if params.response_format == ResponseFormat.JSON:
            return json.dumps(result, indent=2, default=str)
        else:
            lines = [
                f"# Pivot Points: {params.symbol.upper()} ({params.exchange.upper()})",
                f"**Current Price:** {result['current_price']}",
                "",
                "## Classic Pivot Points",
                ""
            ]
            
            # Format Classic pivots
            for level in ["R3", "R2", "R1", "Middle", "S1", "S2", "S3"]:
                value = pivots.get(level, "N/A")
                if isinstance(value, float):
                    value = f"{value:.4f}"
                emoji = "🔴" if level.startswith("R") else ("🟢" if level.startswith("S") else "⚪")
                lines.append(f"- {emoji} **{level}:** {value}")
            
            if fib_pivots:
                lines.extend(["", "## Fibonacci Pivot Points", ""])
                for level in ["Fib_R3", "Fib_R2", "Fib_R1", "Fib_Middle", "Fib_S1", "Fib_S2", "Fib_S3"]:
                    value = fib_pivots.get(level, "N/A")
                    if isinstance(value, float):
                        value = f"{value:.4f}"
                    lines.append(f"- **{level.replace('Fib_', '')}:** {value}")
            
            return "\n".join(lines)
            
    except Exception as e:
        return _handle_error(e, params.symbol, params.exchange)


# ============================================================================
# Entry Point
# ============================================================================

if __name__ == "__main__":
    mcp.run()
