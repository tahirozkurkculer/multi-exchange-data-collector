"""Offline test suite for data_collector using saved API fixtures.

Runs completely offline (no network requests). Exits 0 on success.
"""

from __future__ import annotations

import copy
import json
import os
import re
import socket
import sys
import tempfile
import unittest
from typing import Any
from unittest import mock

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FIXTURES_DIR = os.path.join(BASE_DIR, "tests", "fixtures")
sys.path.insert(0, BASE_DIR)

from openpyxl import load_workbook

import collect
import exchanges
import export_excel
from storage import ExchangeDB


def load_fixture(name: str) -> Any:
    path = os.path.join(FIXTURES_DIR, f"{name}.json")
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


class FakeHttpClient:
    """Offline mock of HttpClient backed by programmable handlers."""

    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        self.calls.append((url, dict(params) if params else None))
        return self._handler(url, params or {})


class TestFixturesAndParsers(unittest.TestCase):
    def test_binance_keeps_tradifi_and_excludes_quarterly(self) -> None:
        ex_info = copy.deepcopy(load_fixture("binance_exchange_info"))
        # Add a synthetic quarterly contract to verify exclusion.
        q_sym = copy.deepcopy(ex_info["symbols"][0])
        q_sym["symbol"] = "BTCUSDT_261225"
        q_sym["contractType"] = "CURRENT_QUARTER"
        ex_info["symbols"].append(q_sym)
        funding_info = load_fixture("binance_funding_info")

        def handler(url: str, params: dict[str, Any]) -> Any:
            if "exchangeInfo" in url:
                return ex_info
            if "fundingInfo" in url:
                return funding_info
            raise AssertionError(f"Unexpected URL: {url}")

        records = exchanges.fetch_binance_contracts(FakeHttpClient(handler))
        by_sym = {r["symbol"]: r for r in records}
        self.assertIn("BTCUSDT", by_sym)
        self.assertEqual(by_sym["BTCUSDT"]["contract_type"], "PERPETUAL")
        self.assertIn("XAUUSDT", by_sym)
        self.assertEqual(by_sym["XAUUSDT"]["contract_type"], "TRADIFI_PERPETUAL")
        self.assertNotIn("BTCUSDT_261225", by_sym)

    def test_okx_funding_pagination_and_realized_fallback(self) -> None:
        page1 = copy.deepcopy(load_fixture("okx_funding_history"))
        # Blank out realizedRate on item 0 to verify fallback to fundingRate.
        page1["data"][0]["realizedRate"] = ""
        # Build page 2 with older timestamps.
        oldest_p1 = int(page1["data"][-1]["fundingTime"])
        page2 = {
            "code": "0",
            "msg": "",
            "data": [
                {
                    "instId": "BTC-USDT-SWAP",
                    "fundingTime": str(oldest_p1 - 28800_000),
                    "realizedRate": "0.00011",
                    "fundingRate": "0.00010",
                },
                {
                    "instId": "BTC-USDT-SWAP",
                    "fundingTime": str(oldest_p1 - 57600_000),
                    "realizedRate": "0.00012",
                    "fundingRate": "0.00010",
                },
            ],
        }

        def handler(url: str, params: dict[str, Any]) -> Any:
            if "after" not in params:
                return page1
            if str(params["after"]) == str(oldest_p1):
                return page2
            return {"code": "0", "msg": "", "data": []}

        client = FakeHttpClient(handler)
        rows = exchanges.fetch_okx_funding_history(client, "BTC-USDT-SWAP", since_ms=None, limit=5)
        self.assertEqual(len(rows), 7)
        self.assertEqual(len(client.calls), 2)
        # Verify fallback worked for first item.
        ts0 = int(page1["data"][0]["fundingTime"])
        rate_map = {ts: rate for _, ts, rate in rows}
        self.assertAlmostEqual(rate_map[ts0], float(page1["data"][0]["fundingRate"]))

    def test_bitget_funding_pagination_and_resume(self) -> None:
        page1 = copy.deepcopy(load_fixture("bitget_funding_history"))
        oldest_p1 = int(page1["data"][-1]["fundingTime"])
        page2 = {
            "code": "00000",
            "msg": "success",
            "data": [
                {
                    "symbol": "BTCUSDT",
                    "fundingRate": "0.0002",
                    "fundingTime": str(oldest_p1 - 28800_000),
                }
            ],
        }

        def handler(url: str, params: dict[str, Any]) -> Any:
            pno = int(params.get("pageNo", 1))
            if pno == 1:
                return page1
            if pno == 2:
                return page2
            return {"code": "00000", "msg": "success", "data": []}

        # Full fetch gets both pages (6 rows).
        client_full = FakeHttpClient(handler)
        rows_full = exchanges.fetch_bitget_funding_history(client_full, "BTCUSDT", since_ms=None, page_size=5)
        self.assertEqual(len(rows_full), 6)
        self.assertEqual(len(client_full.calls), 2)

        # Resume from the 3rd item's timestamp stops on page 1 and returns only 2 newer rows.
        since_ts = int(page1["data"][2]["fundingTime"])
        client_inc = FakeHttpClient(handler)
        rows_inc = exchanges.fetch_bitget_funding_history(client_inc, "BTCUSDT", since_ms=since_ts, page_size=5)
        self.assertEqual(len(rows_inc), 2)
        self.assertEqual(len(client_inc.calls), 1)
        self.assertTrue(all(ts > since_ts for _, ts, _ in rows_inc))


class TestStorageAndEvents(unittest.TestCase):
    def test_no_duplicate_funding_on_rerun(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "okx.db")
            with ExchangeDB(db_path) as db:
                mode = db.conn.execute("PRAGMA journal_mode;").fetchone()[0]
                self.assertEqual(mode.lower(), "wal")

                rows = [("BTC-USDT-SWAP", 1700000000000, 0.0001), ("BTC-USDT-SWAP", 1700028800000, 0.0002)]
                ins1 = db.insert_funding_rows(rows)
                ins2 = db.insert_funding_rows(rows)
                self.assertEqual(ins1, 2)
                self.assertEqual(ins2, 0)
                self.assertEqual(db.get_last_funding_ts("BTC-USDT-SWAP"), 1700028800000)

    def test_status_change_events_and_delist_rescue_triggers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "okx.db")
            now_ms = 1_800_000_000_000
            initial = [
                {
                    "symbol": "AAA-USDT-SWAP",
                    "status": "live",
                    "contract_type": "SWAP",
                    "list_time": 1_700_000_000_000,
                    "delist_time": None,
                    "funding_interval_h": 8.0,
                    "raw_json": "{}",
                },
                {
                    "symbol": "BBB-USDT-SWAP",
                    "status": "live",
                    "contract_type": "SWAP",
                    "list_time": 1_700_000_000_000,
                    "delist_time": None,
                    "funding_interval_h": 8.0,
                    "raw_json": "{}",
                },
                {
                    "symbol": "CCC-USDT-SWAP",
                    "status": "live",
                    "contract_type": "SWAP",
                    "list_time": 1_700_000_000_000,
                    "delist_time": None,
                    "funding_interval_h": 8.0,
                    "raw_json": "{}",
                },
            ]

            with ExchangeDB(db_path) as db:
                res1 = db.upsert_contracts("okx", initial, now_ms)
                self.assertEqual(res1["new_contracts"], 3)
                self.assertEqual(res1["rescues_queued"], 0)

                # Second snapshot:
                # - AAA transitions live -> suspend (triggers rescue + status event)
                # - BBB gets delist_time 5 days ahead + funding_interval_h 8 -> 4 (triggers rescue + events)
                # - CCC disappears from list (triggers rescue + disappeared event)
                updated = [
                    {**initial[0], "status": "suspend"},
                    {
                        **initial[1],
                        "delist_time": now_ms + 5 * 86400 * 1000,
                        "funding_interval_h": 4.0,
                    },
                ]
                res2 = db.upsert_contracts("okx", updated, now_ms + 3600_000)
                self.assertEqual(res2["disappeared"], 1)
                self.assertEqual(res2["rescues_queued"], 3)

                events = db.conn.execute(
                    "SELECT symbol, field, old, new FROM contract_events WHERE ts = ?",
                    (now_ms + 3600_000,),
                ).fetchall()
                ev_set = {(e["symbol"], e["field"], e["old"], e["new"]) for e in events}
                self.assertIn(("AAA-USDT-SWAP", "status", "live", "suspend"), ev_set)
                self.assertIn(("BBB-USDT-SWAP", "funding_interval_h", "8.0", "4.0"), ev_set)
                self.assertIn(("CCC-USDT-SWAP", "disappeared", "live", "DISAPPEARED"), ev_set)

                pending = db.get_pending_rescues("okx")
                self.assertEqual({r["symbol"] for r in pending}, {"AAA-USDT-SWAP", "BBB-USDT-SWAP", "CCC-USDT-SWAP"})


class TestEndToEndOffline(unittest.TestCase):
    def test_one_exchange_error_does_not_stop_others_and_rescue_executes(self) -> None:
        fixtures = {
            "binance_exchange_info": load_fixture("binance_exchange_info"),
            "binance_funding_info": load_fixture("binance_funding_info"),
            "bybit_instruments_all": load_fixture("bybit_instruments_all"),
            "bybit_instruments_closed": load_fixture("bybit_instruments_closed"),
            "bybit_funding_history": load_fixture("bybit_funding_history"),
            "bybit_kline_1h": load_fixture("bybit_kline_1h"),
            "okx_instruments": load_fixture("okx_instruments"),
            "okx_funding_history": load_fixture("okx_funding_history"),
            "okx_history_candles_1h": load_fixture("okx_history_candles_1h"),
            "bitget_contracts": load_fixture("bitget_contracts"),
            "bitget_funding_history": load_fixture("bitget_funding_history"),
            "bitget_history_candles_1h": load_fixture("bitget_history_candles_1h"),
            "gate_contracts": load_fixture("gate_contracts"),
        }

        fail_okx_contracts = True

        def handler(url: str, params: dict[str, Any]) -> Any:
            if "fapi.binance.com/fapi/v1/exchangeInfo" in url:
                return fixtures["binance_exchange_info"]
            if "fapi.binance.com/fapi/v1/fundingInfo" in url:
                return fixtures["binance_funding_info"]
            if "api.bybit.com/v5/market/instruments-info" in url:
                if params.get("status") == "Trading":
                    return fixtures["bybit_instruments_all"]
                if params.get("status") == "Closed":
                    return fixtures["bybit_instruments_closed"]
                return {"retCode": 0, "retMsg": "OK", "result": {"list": [], "nextPageCursor": ""}}
            if "www.okx.com/api/v5/public/instruments" in url:
                if fail_okx_contracts:
                    raise RuntimeError("Simulated OKX outage")
                return fixtures["okx_instruments"]
            if "www.okx.com/api/v5/public/funding-rate-history" in url:
                return fixtures["okx_funding_history"]
            if "www.okx.com/api/v5/market/history-candles" in url:
                return fixtures["okx_history_candles_1h"]
            if "api.bitget.com/api/v2/mix/market/contracts" in url:
                return fixtures["bitget_contracts"]
            if "api.bitget.com/api/v2/mix/market/history-fund-rate" in url:
                if int(params.get("pageNo", 1)) == 1:
                    return fixtures["bitget_funding_history"]
                return {"code": "00000", "msg": "success", "data": []}
            if "api.bitget.com/api/v2/mix/market/history-candles" in url:
                return fixtures["bitget_history_candles_1h"]
            if "api.gateio.ws/api/v4/futures/usdt/contracts" in url:
                return fixtures["gate_contracts"]
            raise AssertionError(f"Unhandled URL: {url} params={params}")

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, "data")
            status_path = os.path.join(tmp, "status.json")
            client = FakeHttpClient(handler)

            status = collect.run_collection(client=client, data_dir=data_dir, status_path=status_path, now_ms=1_800_000_000_000)

            # OKX failed, but Binance, Bybit, Bitget, Gate all succeeded.
            self.assertIsNotNone(status["jobs"]["okx"]["contracts"]["last_error"])
            for ex in ("binance", "bybit", "bitget", "gate"):
                self.assertIsNone(status["jobs"][ex]["contracts"]["last_error"])
                self.assertGreater(status["jobs"][ex]["contracts"]["total_contracts"], 0)
            # Bitget funding ran and inserted rows.
            self.assertGreater(status["jobs"]["bitget"]["funding"]["inserted_rows"], 0)

            # Now simulate a Bitget delist rescue by inserting a pending rescue row and re-running.
            fail_okx_contracts = False
            with ExchangeDB(os.path.join(data_dir, "bitget.db")) as db:
                db.conn.execute(
                    "INSERT OR REPLACE INTO rescue (exchange, symbol, triggered, done, attempts, note) VALUES ('bitget', 'BTCUSDT', 1800000000000, 0, 0, 'test')"
                )
                db.conn.commit()

            status2 = collect.run_collection(client=client, data_dir=data_dir, status_path=status_path, now_ms=1_800_003_600_000)
            self.assertIsNone(status2["jobs"]["okx"]["contracts"]["last_error"])
            self.assertEqual(status2["jobs"]["bitget"]["rescue"]["completed"], 1)
            with ExchangeDB(os.path.join(data_dir, "bitget.db")) as db:
                r = db.conn.execute("SELECT done, attempts FROM rescue WHERE symbol='BTCUSDT'").fetchone()
                self.assertEqual(r["done"], 1)
                self.assertEqual(r["attempts"], 1)
                candles_cnt = db.conn.execute("SELECT COUNT(*) FROM candles_1h WHERE symbol='BTCUSDT'").fetchone()[0]
                self.assertGreater(candles_cnt, 0)

    def test_single_instance_lock(self) -> None:
        sock1 = collect.acquire_single_instance_lock(port=47619)
        self.assertIsNotNone(sock1)
        try:
            sock2 = collect.acquire_single_instance_lock(port=47619)
            self.assertIsNone(sock2)
        finally:
            if sock1:
                sock1.close()


HOUR = 3_600_000


class TestDelistDownload(unittest.TestCase):
    CLOSE = 1_800_000_000_000  # a full hour
    LISTED = CLOSE - 2500 * HOUR

    def _client(self, clock: dict[str, int]) -> FakeHttpClient:
        """Bybit mock: a page covers `limit` hours back from `end`, whether or not they have candles."""

        def handler(url: str, params: dict[str, Any]) -> Any:
            if "funding/history" in url:
                last = min(params.get("endTime", clock["now"]), clock["now"], self.CLOSE) // (8 * HOUR)
                times = [n * 8 * HOUR for n in range(last, last - params["limit"], -1)]
                items = [{"fundingRateTimestamp": str(t), "fundingRate": "0.0001"} for t in times if t >= self.LISTED]
                return {"retCode": 0, "result": {"list": items}}
            end = min(params.get("end", clock["now"]), clock["now"]) // HOUR * HOUR
            times = [end - n * HOUR for n in range(params["limit"])]
            items = []
            for t in times:
                if self.LISTED <= t < self.CLOSE:
                    volume = min(clock["now"] - t, HOUR) / HOUR  # below 1 while the hour is running
                    items.append([str(t), "1", "1", "1", "1", str(volume), "1"])
            return {"retCode": 0, "result": {"list": items}}

        return FakeHttpClient(handler)

    def _contract(self, status: str, delist_time: int | None) -> dict[str, Any]:
        return {"symbol": "XUSDT", "status": status, "contract_type": "perpetual", "list_time": self.LISTED,
                "delist_time": delist_time, "funding_interval_h": 8.0, "raw_json": "{}"}

    def test_short_candle_page_does_not_end_okx_or_bitget_history(self) -> None:
        """A page may skip hours after the close, so the first one can be short."""
        hour, close = 3_600_000, 500_000 * 3_600_000

        def handler(url: str, params: dict[str, Any]) -> dict[str, Any]:
            newest = close + 10 * hour
            if "okx" in url:
                newest = params.get("after", newest + hour) - hour
            elif "endTime" in params:
                newest = params["endTime"] // hour * hour
            hours = [newest - i * hour for i in range(params["limit"])]
            data = [[str(ts)] + ["1"] * 7 for ts in hours if close - 700 * hour < ts <= close]
            return {"code": "0" if "okx" in url else "00000", "data": data}

        for fetcher in (exchanges.fetch_okx_candles_1h, exchanges.fetch_bitget_candles_1h):
            self.assertEqual(len(fetcher(FakeHttpClient(handler), "X")), 700, fetcher.__name__)

    def test_closed_contract_gets_full_candle_history(self) -> None:
        client = self._client({"now": self.CLOSE + 9 * HOUR})
        rows = exchanges.fetch_bybit_candles_1h(client, "XUSDT")
        self.assertEqual(sorted(r[1] for r in rows), list(range(self.LISTED, self.CLOSE, HOUR)))

    def test_download_continues_until_contract_closes(self) -> None:
        clock = {"now": self.CLOSE - 48 * HOUR + HOUR // 2}
        client = self._client(clock)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "bybit.db")

            def run(status: str) -> tuple[int, int, int]:
                with ExchangeDB(path) as db:
                    db.upsert_contracts("bybit", [self._contract(status, self.CLOSE)], clock["now"])
                client.calls.clear()
                collect.run_rescue_stage(client, tmp, {}, clock["now"], exchanges=("bybit",))
                with ExchangeDB(path) as db:
                    done = db.conn.execute("SELECT done FROM rescue").fetchone()[0]
                    count, volume = db.conn.execute("SELECT COUNT(*), MIN(volume) FROM candles_1h").fetchone()
                return done, count, volume

            self.assertEqual(run("Trading"), (0, 2453, 0.5))
            clock["now"] += 6 * HOUR
            self.assertEqual(run("Trading")[:2], (0, 2459))
            self.assertEqual(len(client.calls), 2)  # only the newest page of candles and funding
            clock["now"] = self.CLOSE + 2 * HOUR
            # Every hour is stored and the half-finished candles were replaced.
            self.assertEqual(run("Closed"), (1, 2500, 1.0))
            run("Closed")
            self.assertEqual(client.calls, [])

    def test_service_error_is_retried_and_partial_history_is_kept(self) -> None:
        clock = {"now": self.CLOSE + 9 * HOUR}
        good = self._client(clock)
        failures = {"left": 0, "code": 0}

        def handler(url: str, params: dict[str, Any]) -> Any:
            if "kline" in url and "end" in params and failures["left"] > 0:  # the second page fails
                failures["left"] -= 1
                return {"retCode": failures["code"], "retMsg": "simulated"}
            return good.get_json(url, params)

        client = FakeHttpClient(handler)
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(exchanges, "BYBIT_RETRY_DELAYS_S", (0, 0, 0)):
            for code in (10006, 10016):  # rate limit, service error
                failures.update(left=2, code=code)
                self.assertEqual(len(exchanges.fetch_bybit_candles_1h(client, "XUSDT")), 2500)

            failures["left"] = 4  # more than the retries of one page
            path = os.path.join(tmp, "bybit.db")
            with ExchangeDB(path) as db:
                db.upsert_contracts("bybit", [self._contract("Closed", self.CLOSE)], clock["now"])
            for expected in ((0, 1, 990), (1, 2, 2500)):
                collect.run_rescue_stage(client, tmp, {}, clock["now"], exchanges=("bybit",))
                with ExchangeDB(path) as db:
                    done, attempts = db.conn.execute("SELECT done, attempts FROM rescue").fetchone()
                    candles = db.conn.execute("SELECT COUNT(*) FROM candles_1h").fetchone()[0]
                    funding = db.conn.execute("SELECT COUNT(*) FROM funding").fetchone()[0]
                self.assertEqual((done, attempts, candles), expected)
                self.assertGreater(funding, 0)

    def test_finished_downloads_of_older_versions_run_again_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "bybit.db")
            with ExchangeDB(path) as db:
                db.conn.execute("INSERT INTO rescue VALUES ('bybit', 'XUSDT', 1, 1, 2, 'ok')")
                db.conn.execute("PRAGMA user_version = 0")
                db.conn.commit()
            with ExchangeDB(path) as db:
                self.assertEqual(len(db.get_pending_rescues("bybit")), 1)
                db.update_rescue("bybit", "XUSDT", done=1, attempts=1, note="ok")
            with ExchangeDB(path) as db:
                self.assertEqual(len(db.get_pending_rescues("bybit")), 0)


class TestExcelReport(unittest.TestCase):
    NOW = 1_800_000_000_000

    def _database(self, folder: str) -> None:
        def contract(symbol: str, status: str, hours: float) -> dict[str, Any]:
            return {"symbol": symbol, "status": status, "contract_type": "perpetual", "list_time": None,
                    "delist_time": None, "funding_interval_h": hours, "raw_json": "{}"}

        with ExchangeDB(os.path.join(folder, "bitget.db")) as db:
            db.upsert_contracts("bitget", [contract("AAA", "normal", 8.0), contract("BBB", "normal", 8.0)],
                                self.NOW - 3_600_000)
            db.upsert_contracts("bitget", [contract("AAA", "normal", 4.0)], self.NOW)
            db.insert_funding_rows([
                ("AAA", self.NOW, -0.01),
                ("AAA", self.NOW - 86_400_000, 0.002),
                ("AAA", self.NOW - 30 * 86_400_000, 0.5),  # outside the 7-day window
            ])

    def test_report_matches_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self._database(tmp)
            out = os.path.join(tmp, "reports", "report.xlsx")
            export_excel.build_report(tmp, out)
            wb = load_workbook(out, data_only=True)
            self.assertEqual(wb.sheetnames, ["Summary", "Changes", "Funding", "Contracts"])
            # bitget: 2 contracts, 1 active, 1 inactive, 2 changes, 3 funding records
            self.assertEqual([c.value for c in wb["Summary"][5]], ["bitget", 2, 1, 1, 2, 3, 0])
            row = [c.value for c in wb["Funding"][5]]
            self.assertEqual(row[:3], ["bitget", "AAA", 2])
            self.assertAlmostEqual(row[3], -0.004)
            self.assertAlmostEqual(row[6], -0.008)
            changed = {(r[2], r[3]) for r in wb["Changes"].iter_rows(min_row=5, values_only=True)}
            self.assertEqual(changed, {("AAA", "Funding interval (h)"), ("BBB", "Removed from exchange")})
            wb.close()

    def test_missing_databases_give_clear_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                export_excel.build_report(tmp, os.path.join(tmp, "report.xlsx"))


class TestSecurityStaticChecks(unittest.TestCase):
    """Ensure the codebase never places orders, signs requests, or reads .env files."""

    FORBIDDEN_PATTERNS = [
        (r"\bdotenv\b|load_dotenv|\.env\b", "No .env loading or reading allowed"),
        (r"\bhmac\b|X-MBX-APIKEY|OK-ACCESS-SIGN|ACCESS-SIGN|X-BAPI-SIGN|KEY-SIGN", "No signed/authenticated API requests allowed"),
        (r"/order\b|/orders\b|place-order|create_order|cancel_order", "No order endpoints allowed"),
        (r"method\s*=\s*['\"](POST|PUT|DELETE)['\"]", "Only HTTP GET requests allowed"),
    ]

    def test_no_secrets_orders_or_signed_requests(self) -> None:
        py_files = [
            f
            for f in os.listdir(BASE_DIR)
            if f.endswith(".py") and f != os.path.basename(__file__)
        ]
        self.assertGreaterEqual(len(py_files), 4)
        for fname in py_files:
            fpath = os.path.join(BASE_DIR, fname)
            with open(fpath, "r", encoding="utf-8") as f:
                content = f.read()
            for pattern, reason in self.FORBIDDEN_PATTERNS:
                match = re.search(pattern, content, flags=re.IGNORECASE)
                self.assertIsNone(match, f"Security violation in {fname}: {reason} (matched {match.group(0) if match else ''!r})")


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__])
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
