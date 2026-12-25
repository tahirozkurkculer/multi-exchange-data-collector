"""Public REST API fetchers and parsers for Binance, Bybit, OKX, Bitget, and Gate.

All endpoints are unauthenticated public GET endpoints. No API keys, signing,
or order-related endpoints are used anywhere in this module.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

from http_client import HttpClient

LOGGER = logging.getLogger("data_collector.exchanges")

# Binance uses 4133404800000 (2100-12-25 UTC) as a sentinel for perpetual contracts with no delist date.
BINANCE_PERP_DELIVERY_SENTINEL_MS = 4_000_000_000_000

BYBIT_STATUSES = ("PreLaunch", "Trading", "Delivering", "Closed")


# Bybit reports these with HTTP 200, so the HTTP client does not retry them.
BYBIT_RATE_LIMIT = 10006
BYBIT_SERVICE_ERROR = 10016
BYBIT_RETRY_DELAYS_S = (2.0, 5.0, 10.0)


class PartialHistoryError(RuntimeError):
    """A history download stopped early; `rows` holds everything received before that."""

    def __init__(self, message: str, rows: list[Any]) -> None:
        super().__init__(message)
        self.rows = rows


def _get_bybit_page(client: HttpClient, url: str, params: dict[str, Any]) -> dict[str, Any]:
    """Request one page, waiting and retrying while Bybit is overloaded or rate limiting."""
    for delay in BYBIT_RETRY_DELAYS_S:
        payload = client.get_json(url, params=params)
        code = payload.get("retCode")
        if code not in (BYBIT_RATE_LIMIT, BYBIT_SERVICE_ERROR):
            return payload
        time.sleep(delay)
        if code == BYBIT_SERVICE_ERROR and "/kline" in url:
            params["limit"] = min(params["limit"], 200)  # a smaller page is easier to answer
    return client.get_json(url, params=params)


def _parse_int(value: Any) -> int | None:
    if value is None or value == "" or value == "0" or value == 0 or value == "-1" or value == -1:
        return None
    try:
        iv = int(value)
        return iv if iv > 0 else None
    except (ValueError, TypeError):
        return None


def _parse_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------------------
# Contracts fetchers
# ---------------------------------------------------------------------------

def fetch_binance_contracts(client: HttpClient) -> list[dict[str, Any]]:
    """Fetch USDT perpetual contracts from Binance (/fapi/v1/exchangeInfo + /fapi/v1/fundingInfo).

    Keeps both PERPETUAL and non-standard perpetual contract types (such as
    TRADIFI_PERPETUAL), preserving `contractType` in `contract_type`. Excludes
    quarterly delivery futures (CURRENT_QUARTER, NEXT_QUARTER).
    """
    ex_info = client.get_json("https://fapi.binance.com/fapi/v1/exchangeInfo")
    funding_info = client.get_json("https://fapi.binance.com/fapi/v1/fundingInfo")

    interval_map: dict[str, float] = {}
    if isinstance(funding_info, list):
        for item in funding_info:
            sym = item.get("symbol")
            hrs = _parse_float(item.get("fundingIntervalHours"))
            if sym and hrs is not None:
                interval_map[sym] = hrs

    records: list[dict[str, Any]] = []
    for item in ex_info.get("symbols", []):
        if item.get("quoteAsset") != "USDT":
            continue
        ctype = str(item.get("contractType") or "")
        if "PERPETUAL" not in ctype.upper():
            continue

        symbol = item["symbol"]
        status = item.get("status")
        list_time = _parse_int(item.get("onboardDate"))
        raw_delivery = _parse_int(item.get("deliveryDate"))
        delist_time = (
            raw_delivery
            if (raw_delivery is not None and raw_delivery < BINANCE_PERP_DELIVERY_SENTINEL_MS)
            else None
        )
        interval_h = interval_map.get(symbol, 8.0)

        records.append(
            {
                "symbol": symbol,
                "status": status,
                "contract_type": ctype,
                "list_time": list_time,
                "delist_time": delist_time,
                "funding_interval_h": interval_h,
                "raw_json": json.dumps(item, separators=(",", ":"), ensure_ascii=False),
            }
        )
    return records


def fetch_bybit_contracts(client: HttpClient) -> list[dict[str, Any]]:
    """Fetch USDT linear perpetual contracts across all Bybit statuses."""
    by_symbol: dict[str, dict[str, Any]] = {}

    for status_filter in BYBIT_STATUSES:
        cursor = ""
        seen_cursors: set[str] = set()
        while True:
            params: dict[str, Any] = {
                "category": "linear",
                "status": status_filter,
                "limit": 1000,
            }
            if cursor:
                params["cursor"] = cursor

            payload = client.get_json("https://api.bybit.com/v5/market/instruments-info", params=params)
            if payload.get("retCode") != 0:
                raise RuntimeError(
                    f"Bybit instruments-info error (status={status_filter}): "
                    f"retCode={payload.get('retCode')} msg={payload.get('retMsg')}"
                )
            result = payload.get("result") or {}
            items = result.get("list") or []
            for item in items:
                if item.get("contractType") != "LinearPerpetual":
                    continue
                if item.get("quoteCoin") != "USDT" and item.get("settleCoin") != "USDT":
                    continue
                symbol = item["symbol"]
                interval_min = _parse_float(item.get("fundingInterval"))
                interval_h = (interval_min / 60.0) if interval_min is not None else None
                by_symbol[symbol] = {
                    "symbol": symbol,
                    "status": item.get("status"),
                    "contract_type": item.get("contractType"),
                    "list_time": _parse_int(item.get("launchTime")),
                    "delist_time": _parse_int(item.get("deliveryTime")),
                    "funding_interval_h": interval_h,
                    "raw_json": json.dumps(item, separators=(",", ":"), ensure_ascii=False),
                }

            next_cursor = str(result.get("nextPageCursor") or "")
            if not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor

    return list(by_symbol.values())


def fetch_okx_contracts(client: HttpClient) -> list[dict[str, Any]]:
    """Fetch USDT-settled linear SWAP (perpetual) contracts from OKX."""
    payload = client.get_json(
        "https://www.okx.com/api/v5/public/instruments",
        params={"instType": "SWAP"},
    )
    if str(payload.get("code")) != "0":
        raise RuntimeError(f"OKX instruments error: code={payload.get('code')} msg={payload.get('msg')}")

    records: list[dict[str, Any]] = []
    for item in payload.get("data") or []:
        if item.get("settleCcy") != "USDT":
            continue
        if item.get("ctType") and item.get("ctType") != "linear":
            continue
        records.append(
            {
                "symbol": item["instId"],
                "status": item.get("state"),
                "contract_type": item.get("instType", "SWAP"),
                "list_time": _parse_int(item.get("listTime")),
                "delist_time": _parse_int(item.get("expTime")),
                "funding_interval_h": None,
                "raw_json": json.dumps(item, separators=(",", ":"), ensure_ascii=False),
            }
        )
    return records


def fetch_bitget_contracts(client: HttpClient) -> list[dict[str, Any]]:
    """Fetch USDT-FUTURES perpetual contracts from Bitget v2."""
    payload = client.get_json(
        "https://api.bitget.com/api/v2/mix/market/contracts",
        params={"productType": "USDT-FUTURES"},
    )
    if str(payload.get("code")) != "00000":
        raise RuntimeError(f"Bitget contracts error: code={payload.get('code')} msg={payload.get('msg')}")

    records: list[dict[str, Any]] = []
    for item in payload.get("data") or []:
        if str(item.get("symbolType") or "").lower() != "perpetual":
            continue
        delist_time = _parse_int(item.get("offTime")) or _parse_int(item.get("deliveryTime"))
        records.append(
            {
                "symbol": item["symbol"],
                "status": item.get("symbolStatus"),
                "contract_type": item.get("symbolType"),
                "list_time": _parse_int(item.get("launchTime")),
                "delist_time": delist_time,
                "funding_interval_h": _parse_float(item.get("fundInterval")),
                "raw_json": json.dumps(item, separators=(",", ":"), ensure_ascii=False),
            }
        )
    return records


def fetch_gate_contracts(client: HttpClient) -> list[dict[str, Any]]:
    """Fetch USDT perpetual contracts from Gate.io v4."""
    payload = client.get_json("https://api.gateio.ws/api/v4/futures/usdt/contracts")
    if not isinstance(payload, list):
        raise RuntimeError(f"Gate contracts unexpected payload type: {type(payload).__name__}")

    records: list[dict[str, Any]] = []
    for item in payload:
        name = str(item.get("name") or "")
        if not name.endswith("_USDT"):
            continue
        if item.get("type") and item.get("type") != "direct":
            continue

        status = "delisting" if item.get("in_delisting") else item.get("status")
        launch_sec = _parse_int(item.get("launch_time")) or _parse_int(item.get("create_time"))
        list_time = launch_sec * 1000 if launch_sec is not None else None
        interval_sec = _parse_float(item.get("funding_interval"))
        interval_h = (interval_sec / 3600.0) if interval_sec is not None else None

        records.append(
            {
                "symbol": name,
                "status": status,
                "contract_type": item.get("contract_type") or "perpetual",
                "list_time": list_time,
                "delist_time": None,
                "funding_interval_h": interval_h,
                "raw_json": json.dumps(item, separators=(",", ":"), ensure_ascii=False),
            }
        )
    return records


CONTRACT_FETCHERS = {
    "binance": fetch_binance_contracts,
    "bybit": fetch_bybit_contracts,
    "okx": fetch_okx_contracts,
    "bitget": fetch_bitget_contracts,
    "gate": fetch_gate_contracts,
}


# ---------------------------------------------------------------------------
# Funding history fetchers
# ---------------------------------------------------------------------------

def fetch_okx_funding_history(
    client: HttpClient,
    symbol: str,
    since_ms: int | None = None,
    limit: int = 100,
    max_pages: int = 100,
) -> list[tuple[str, int, float]]:
    """Fetch OKX realized funding history for a SWAP symbol using `after` pagination."""
    rows: list[tuple[str, int, float]] = []
    seen_ts: set[int] = set()
    after: int | None = None

    for _ in range(max_pages):
        params: dict[str, Any] = {"instId": symbol, "limit": limit}
        if after is not None:
            params["after"] = after

        payload = client.get_json("https://www.okx.com/api/v5/public/funding-rate-history", params=params)
        if str(payload.get("code")) != "0":
            raise RuntimeError(
                f"OKX funding-rate-history error for {symbol}: code={payload.get('code')} msg={payload.get('msg')}"
            )
        data = payload.get("data") or []
        if not data:
            break

        reached_since = False
        min_ts: int | None = None
        new_in_page = 0

        for item in data:
            ts_ms = _parse_int(item.get("fundingTime"))
            if ts_ms is None:
                continue
            if min_ts is None or ts_ms < min_ts:
                min_ts = ts_ms
            if since_ms is not None and ts_ms <= since_ms:
                reached_since = True
                continue
            if ts_ms in seen_ts:
                continue
            rate_raw = item.get("realizedRate")
            if rate_raw is None or rate_raw == "":
                rate_raw = item.get("fundingRate")
            rate = _parse_float(rate_raw)
            if rate is None:
                continue
            seen_ts.add(ts_ms)
            rows.append((symbol, ts_ms, rate))
            new_in_page += 1

        if reached_since or len(data) < limit or min_ts is None or min_ts == after or new_in_page == 0:
            break
        after = min_ts

    return rows


def fetch_bitget_funding_history(
    client: HttpClient,
    symbol: str,
    since_ms: int | None = None,
    page_size: int = 100,
    max_pages: int = 100,
) -> list[tuple[str, int, float]]:
    """Fetch Bitget v2 USDT-FUTURES funding history using `pageNo` pagination."""
    rows: list[tuple[str, int, float]] = []
    seen_ts: set[int] = set()

    for page_no in range(1, max_pages + 1):
        params: dict[str, Any] = {
            "symbol": symbol,
            "productType": "USDT-FUTURES",
            "pageSize": page_size,
            "pageNo": page_no,
        }
        payload = client.get_json("https://api.bitget.com/api/v2/mix/market/history-fund-rate", params=params)
        if str(payload.get("code")) != "00000":
            raise RuntimeError(
                f"Bitget history-fund-rate error for {symbol}: code={payload.get('code')} msg={payload.get('msg')}"
            )
        data = payload.get("data") or []
        if not data:
            break

        reached_since = False
        new_in_page = 0

        for item in data:
            ts_ms = _parse_int(item.get("fundingTime"))
            rate = _parse_float(item.get("fundingRate"))
            if ts_ms is None or rate is None:
                continue
            if since_ms is not None and ts_ms <= since_ms:
                reached_since = True
                continue
            if ts_ms in seen_ts:
                continue
            seen_ts.add(ts_ms)
            rows.append((symbol, ts_ms, rate))
            new_in_page += 1

        if reached_since or len(data) < page_size or new_in_page == 0:
            break

    return rows


def fetch_bybit_funding_history(
    client: HttpClient,
    symbol: str,
    since_ms: int | None = None,
    limit: int = 200,
    max_pages: int = 200,
) -> list[tuple[str, int, float]]:
    """Fetch Bybit linear funding history using `endTime` backward pagination (used for delist rescue)."""
    rows: list[tuple[str, int, float]] = []
    seen_ts: set[int] = set()
    end_time: int | None = None

    for _ in range(max_pages):
        params: dict[str, Any] = {
            "category": "linear",
            "symbol": symbol,
            "limit": limit,
        }
        if end_time is not None:
            params["endTime"] = end_time

        payload = _get_bybit_page(client, "https://api.bybit.com/v5/market/funding/history", params)
        if payload.get("retCode") != 0:
            raise RuntimeError(
                f"Bybit funding history error for {symbol}: retCode={payload.get('retCode')} msg={payload.get('retMsg')}"
            )
        items = (payload.get("result") or {}).get("list") or []
        if not items:
            break

        reached_since = False
        min_ts: int | None = None
        new_in_page = 0

        for item in items:
            ts_ms = _parse_int(item.get("fundingRateTimestamp"))
            rate = _parse_float(item.get("fundingRate"))
            if ts_ms is None or rate is None:
                continue
            if min_ts is None or ts_ms < min_ts:
                min_ts = ts_ms
            if since_ms is not None and ts_ms <= since_ms:
                reached_since = True
                continue
            if ts_ms in seen_ts:
                continue
            seen_ts.add(ts_ms)
            rows.append((symbol, ts_ms, rate))
            new_in_page += 1

        if reached_since or len(items) < limit or min_ts is None or new_in_page == 0:
            break
        next_end = min_ts - 1
        if end_time is not None and next_end >= end_time:
            break
        end_time = next_end

    return rows


# ---------------------------------------------------------------------------
# 1h Candles fetchers (used for delist rescue on OKX, Bitget, Bybit)
# ---------------------------------------------------------------------------

def fetch_okx_candles_1h(
    client: HttpClient,
    symbol: str,
    since_ms: int | None = None,
    limit: int = 100,
    max_pages: int = 500,
) -> list[tuple[str, int, float, float, float, float, float, float | None]]:
    """Fetch all available 1H candles from OKX for a symbol being rescued.

    With `since_ms`, paging stops once that candle has been fetched again.
    """
    rows: list[tuple[str, int, float, float, float, float, float, float | None]] = []
    seen_ts: set[int] = set()
    after: int | None = None

    for _ in range(max_pages):
        params: dict[str, Any] = {"instId": symbol, "bar": "1H", "limit": limit}
        if after is not None:
            params["after"] = after
        payload = client.get_json("https://www.okx.com/api/v5/market/history-candles", params=params)
        if str(payload.get("code")) != "0":
            raise RuntimeError(
                f"OKX history-candles error for {symbol}: code={payload.get('code')} msg={payload.get('msg')}"
            )
        data = payload.get("data") or []
        if not data:
            break

        min_ts: int | None = None
        new_in_page = 0
        for item in data:
            ts_ms = _parse_int(item[0])
            if ts_ms is None:
                continue
            if min_ts is None or ts_ms < min_ts:
                min_ts = ts_ms
            if ts_ms in seen_ts:
                continue
            seen_ts.add(ts_ms)
            quote_vol = _parse_float(item[7]) if len(item) > 7 else None
            rows.append(
                (
                    symbol,
                    ts_ms,
                    float(item[1]),
                    float(item[2]),
                    float(item[3]),
                    float(item[4]),
                    float(item[5]),
                    quote_vol,
                )
            )
            new_in_page += 1

        # A short page is not always the end of the history, so stop only when nothing new arrives.
        if min_ts is None or min_ts == after or new_in_page == 0:
            break
        if since_ms is not None and min_ts <= since_ms:
            break
        after = min_ts

    return rows


def fetch_bitget_candles_1h(
    client: HttpClient,
    symbol: str,
    since_ms: int | None = None,
    limit: int = 200,
    max_pages: int = 500,
) -> list[tuple[str, int, float, float, float, float, float, float | None]]:
    """Fetch all available 1H candles from Bitget v2 for a symbol being rescued.

    With `since_ms`, paging stops once that candle has been fetched again.
    """
    rows: list[tuple[str, int, float, float, float, float, float, float | None]] = []
    seen_ts: set[int] = set()
    end_time: int | None = None

    for _ in range(max_pages):
        params: dict[str, Any] = {
            "symbol": symbol,
            "productType": "USDT-FUTURES",
            "granularity": "1H",
            "limit": limit,
        }
        if end_time is not None:
            params["endTime"] = end_time

        payload = client.get_json("https://api.bitget.com/api/v2/mix/market/history-candles", params=params)
        if str(payload.get("code")) != "00000":
            raise RuntimeError(
                f"Bitget history-candles error for {symbol}: code={payload.get('code')} msg={payload.get('msg')}"
            )
        data = payload.get("data") or []
        if not data:
            break

        min_ts: int | None = None
        new_in_page = 0
        for item in data:
            ts_ms = _parse_int(item[0])
            if ts_ms is None:
                continue
            if min_ts is None or ts_ms < min_ts:
                min_ts = ts_ms
            if ts_ms in seen_ts:
                continue
            seen_ts.add(ts_ms)
            quote_vol = _parse_float(item[6]) if len(item) > 6 else None
            rows.append(
                (
                    symbol,
                    ts_ms,
                    float(item[1]),
                    float(item[2]),
                    float(item[3]),
                    float(item[4]),
                    float(item[5]),
                    quote_vol,
                )
            )
            new_in_page += 1

        # A short page is not always the end of the history, so stop only when nothing new arrives.
        if min_ts is None or new_in_page == 0:
            break
        if since_ms is not None and min_ts <= since_ms:
            break
        next_end = min_ts - 1
        if end_time is not None and next_end >= end_time:
            break
        end_time = next_end

    return rows


def fetch_bybit_candles_1h(
    client: HttpClient,
    symbol: str,
    since_ms: int | None = None,
    limit: int = 1000,
    max_pages: int = 500,
) -> list[tuple[str, int, float, float, float, float, float, float | None]]:
    """Fetch all available 1H candles from Bybit v5 for a symbol being rescued.

    With `since_ms`, paging stops once that candle has been fetched again.
    """
    rows: list[tuple[str, int, float, float, float, float, float, float | None]] = []
    seen_ts: set[int] = set()
    end_time: int | None = None

    for _ in range(max_pages):
        params: dict[str, Any] = {
            "category": "linear",
            "symbol": symbol,
            "interval": "60",
            "limit": limit,
        }
        if end_time is not None:
            params["end"] = end_time

        payload = _get_bybit_page(client, "https://api.bybit.com/v5/market/kline", params)
        if payload.get("retCode") != 0:
            raise PartialHistoryError(
                f"Bybit kline error for {symbol}: retCode={payload.get('retCode')} msg={payload.get('retMsg')} "
                f"(end={end_time}, {len(rows)} candles received)",
                rows,
            )
        items = (payload.get("result") or {}).get("list") or []
        if not items:
            break

        min_ts: int | None = None
        new_in_page = 0
        for item in items:
            ts_ms = _parse_int(item[0])
            if ts_ms is None:
                continue
            if min_ts is None or ts_ms < min_ts:
                min_ts = ts_ms
            if ts_ms in seen_ts:
                continue
            seen_ts.add(ts_ms)
            quote_vol = _parse_float(item[6]) if len(item) > 6 else None
            rows.append(
                (
                    symbol,
                    ts_ms,
                    float(item[1]),
                    float(item[2]),
                    float(item[3]),
                    float(item[4]),
                    float(item[5]),
                    quote_vol,
                )
            )
            new_in_page += 1

        # A short page is not the end of the history: Bybit counts `limit` hours back
        # from `end`, so hours after a contract closed leave the first page short.
        if min_ts is None or new_in_page == 0:
            break
        if since_ms is not None and min_ts <= since_ms:
            break
        next_end = min_ts - 1
        if end_time is not None and next_end >= end_time:
            break
        end_time = next_end

    return rows


FUNDING_FETCHERS = {
    "okx": fetch_okx_funding_history,
    "bitget": fetch_bitget_funding_history,
    "bybit": fetch_bybit_funding_history,
}

CANDLE_FETCHERS = {
    "okx": fetch_okx_candles_1h,
    "bitget": fetch_bitget_candles_1h,
    "bybit": fetch_bybit_candles_1h,
}
