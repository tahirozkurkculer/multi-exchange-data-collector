"""Main entry point for the standalone multi-exchange public data collector.

Execution order:
    1. Contract lists (Binance, Bybit, OKX, Bitget, Gate)
    2. Delist rescue (OKX, Bitget, Bybit)
    3. Funding rate history (OKX, Bitget)

Uses a single-instance TCP socket lock on 127.0.0.1:47614, rotating file logs
(5 MB x 5), per-exchange SQLite databases in WAL mode, and atomic status.json.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import socket
import sys
import time
from typing import Any

from exchanges import CANDLE_FETCHERS, CONTRACT_FETCHERS, FUNDING_FETCHERS, PartialHistoryError
from http_client import HttpClient
from storage import WAITING_NOTE, ExchangeDB

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
LOG_PATH = os.path.join(BASE_DIR, "collector.log")
STATUS_PATH = os.path.join(BASE_DIR, "status.json")

LOCK_HOST = "127.0.0.1"
LOCK_PORT = 47614

CONTRACT_EXCHANGES = ("binance", "bybit", "okx", "bitget", "gate")
RESCUE_EXCHANGES = ("okx", "bitget", "bybit")
FUNDING_EXCHANGES = ("okx", "bitget")
MAX_RESCUE_ATTEMPTS = 20

LOGGER = logging.getLogger("data_collector")


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def setup_logging(log_path: str = LOG_PATH) -> None:
    root = logging.getLogger()
    if root.handlers:
        return
    root.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s")

    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=5 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(fmt)
    root.addHandler(file_handler)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(fmt)
    root.addHandler(stream_handler)


def acquire_single_instance_lock(host: str = LOCK_HOST, port: int = LOCK_PORT) -> socket.socket | None:
    """Bind a local TCP socket to prevent overlapping collector runs."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind((host, port))
        sock.listen(1)
        return sock
    except OSError:
        sock.close()
        return None


def load_status(path: str) -> dict[str, Any]:
    if not os.path.exists(path):
        return {"jobs": {}}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            if isinstance(data, dict):
                data.setdefault("jobs", {})
                return data
    except Exception:
        pass
    return {"jobs": {}}


def save_status(path: str, status: dict[str, Any]) -> None:
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(status, f, indent=2, ensure_ascii=False)
    os.replace(tmp_path, path)


def _record_job_result(
    status: dict[str, Any],
    exchange: str,
    job: str,
    inserted_rows: int,
    error: str | None = None,
    extra: dict[str, Any] | None = None,
) -> None:
    jobs = status.setdefault("jobs", {})
    ex_entry = jobs.setdefault(exchange, {})
    prev = ex_entry.get(job, {})
    entry: dict[str, Any] = {
        "last_success": utc_now_iso() if error is None else prev.get("last_success"),
        "inserted_rows": inserted_rows,
        "last_error": error,
    }
    if extra:
        entry.update(extra)
    ex_entry[job] = entry


def db_path_for(data_dir: str, exchange: str) -> str:
    return os.path.join(data_dir, f"{exchange}.db")


def run_contracts_stage(
    client: HttpClient,
    data_dir: str,
    status: dict[str, Any],
    now_ms: int,
    exchanges: tuple[str, ...] = CONTRACT_EXCHANGES,
) -> None:
    for exchange in exchanges:
        try:
            fetcher = CONTRACT_FETCHERS[exchange]
            records = fetcher(client)
            with ExchangeDB(db_path_for(data_dir, exchange)) as db:
                summary = db.upsert_contracts(exchange, records, now_ms)
            LOGGER.info(
                "Contracts [%s]: total=%d new=%d updated=%d disappeared=%d events=%d rescues_queued=%d",
                exchange,
                summary["total_incoming"],
                summary["new_contracts"],
                summary["updated_contracts"],
                summary["disappeared"],
                summary["events_logged"],
                summary["rescues_queued"],
            )
            _record_job_result(
                status,
                exchange,
                "contracts",
                inserted_rows=summary["new_contracts"],
                error=None,
                extra={
                    "total_contracts": summary["total_incoming"],
                    "events_logged": summary["events_logged"],
                    "rescues_queued": summary["rescues_queued"],
                },
            )
        except Exception as exc:
            LOGGER.exception("Contracts [%s] failed: %s", exchange, exc)
            _record_job_result(status, exchange, "contracts", inserted_rows=0, error=str(exc))


def run_rescue_stage(
    client: HttpClient,
    data_dir: str,
    status: dict[str, Any],
    now_ms: int,
    exchanges: tuple[str, ...] = RESCUE_EXCHANGES,
    max_attempts: int = MAX_RESCUE_ATTEMPTS,
) -> None:
    for exchange in exchanges:
        total_inserted = 0
        completed = 0
        waiting = 0
        failed = 0
        last_err: str | None = None
        try:
            with ExchangeDB(db_path_for(data_dir, exchange)) as db:
                pending = db.get_pending_rescues(exchange, max_attempts=max_attempts)
                if not pending:
                    _record_job_result(
                        status,
                        exchange,
                        "rescue",
                        inserted_rows=0,
                        error=None,
                        extra={"pending": 0, "completed": 0},
                    )
                    continue

                funding_fn = FUNDING_FETCHERS[exchange]
                candle_fn = CANDLE_FETCHERS[exchange]

                for row in pending:
                    sym = row["symbol"]
                    attempts = int(row["attempts"]) + 1
                    try:
                        # A contract that is still open was already downloaded once: only add what is new.
                        resume = (row["note"] or "").startswith(WAITING_NOTE)
                        candle_since = db.get_last_candle_ts(sym) if resume else None
                        funding_since = db.get_last_funding_ts(sym) if resume else None
                        partial: PartialHistoryError | None = None
                        try:
                            candles = candle_fn(client, sym, since_ms=candle_since)
                        except PartialHistoryError as exc:
                            # Keep what arrived and still save the funding history, then retry later.
                            partial, candles = exc, exc.rows
                        c_ins = db.insert_candles_1h(candles)
                        funding = funding_fn(client, sym, since_ms=funding_since)
                        f_ins = db.insert_funding_rows(funding)
                        total_inserted += c_ins + f_ins
                        if partial is not None:
                            raise partial
                        counts = f"candles={len(candles)} (+{c_ins}), funding={len(funding)} (+{f_ins})"
                        if db.is_awaiting_close(exchange, sym, now_ms):
                            note = f"{WAITING_NOTE}: {counts}"
                            db.update_rescue(exchange, sym, done=0, attempts=0, note=note)
                            waiting += 1
                            LOGGER.info("Rescue [%s/%s] saved so far, %s", exchange, sym, note)
                            continue
                        note = f"ok: {counts}"
                        db.update_rescue(exchange, sym, done=1, attempts=attempts, note=note)
                        completed += 1
                        LOGGER.info("Rescue [%s/%s] succeeded (attempt %d): %s", exchange, sym, attempts, note)
                    except Exception as sym_exc:
                        failed += 1
                        last_err = f"{sym}: {sym_exc}"
                        note = f"attempt {attempts} failed: {sym_exc}"[:500]
                        db.update_rescue(exchange, sym, done=0, attempts=attempts, note=note)
                        LOGGER.warning("Rescue [%s/%s] failed (attempt %d/%d): %s", exchange, sym, attempts, max_attempts, sym_exc)

            _record_job_result(
                status,
                exchange,
                "rescue",
                inserted_rows=total_inserted,
                error=last_err if (failed > 0 and completed == 0 and waiting == 0) else None,
                extra={"pending": len(pending), "completed": completed, "waiting": waiting, "failed": failed},
            )
        except Exception as exc:
            LOGGER.exception("Rescue [%s] stage failed: %s", exchange, exc)
            _record_job_result(status, exchange, "rescue", inserted_rows=total_inserted, error=str(exc))


def run_funding_stage(
    client: HttpClient,
    data_dir: str,
    status: dict[str, Any],
    exchanges: tuple[str, ...] = FUNDING_EXCHANGES,
) -> None:
    for exchange in exchanges:
        total_inserted = 0
        symbols_ok = 0
        symbols_err = 0
        last_err: str | None = None
        try:
            fetcher = FUNDING_FETCHERS[exchange]
            with ExchangeDB(db_path_for(data_dir, exchange)) as db:
                symbols = db.get_active_symbols(exchange)
                LOGGER.info("Funding [%s]: fetching history for %d active symbols", exchange, len(symbols))
                for idx, sym in enumerate(symbols, start=1):
                    try:
                        last_ts = db.get_last_funding_ts(sym)
                        rows = fetcher(client, sym, since_ms=last_ts)
                        inserted = db.insert_funding_rows(rows)
                        total_inserted += inserted
                        symbols_ok += 1
                    except Exception as sym_exc:
                        symbols_err += 1
                        last_err = f"{sym}: {sym_exc}"
                        LOGGER.warning("Funding [%s/%s] failed: %s", exchange, sym, sym_exc)
                    if idx % 100 == 0 or idx == len(symbols):
                        LOGGER.info(
                            "Funding [%s]: progress %d/%d symbols (inserted=%d, errors=%d)",
                            exchange,
                            idx,
                            len(symbols),
                            total_inserted,
                            symbols_err,
                        )

            _record_job_result(
                status,
                exchange,
                "funding",
                inserted_rows=total_inserted,
                error=last_err if (symbols_err > 0 and symbols_ok == 0) else None,
                extra={"symbols_ok": symbols_ok, "symbols_err": symbols_err},
            )
        except Exception as exc:
            LOGGER.exception("Funding [%s] stage failed: %s", exchange, exc)
            _record_job_result(status, exchange, "funding", inserted_rows=total_inserted, error=str(exc))


def run_collection(
    client: HttpClient | None = None,
    data_dir: str = DATA_DIR,
    status_path: str = STATUS_PATH,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Run one full collection pass (contracts -> delist rescue -> funding)."""
    os.makedirs(data_dir, exist_ok=True)
    http = client or HttpClient()
    ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)

    started_wall = time.monotonic()
    status = load_status(status_path)
    status["last_run_start"] = utc_now_iso()

    run_contracts_stage(http, data_dir, status, ts_ms)
    run_rescue_stage(http, data_dir, status, ts_ms)
    run_funding_stage(http, data_dir, status)

    elapsed = round(time.monotonic() - started_wall, 2)
    status["last_run_end"] = utc_now_iso()
    status["last_run_duration_s"] = elapsed
    save_status(status_path, status)
    LOGGER.info("Collection pass finished in %.2fs", elapsed)
    return status


def main() -> int:
    setup_logging(LOG_PATH)
    lock_sock = acquire_single_instance_lock()
    if lock_sock is None:
        LOGGER.warning("Another instance is already running (lock %s:%d). Exiting.", LOCK_HOST, LOCK_PORT)
        return 0
    try:
        LOGGER.info("Starting collector run (lock %s:%d acquired)", LOCK_HOST, LOCK_PORT)
        run_collection()
        return 0
    finally:
        lock_sock.close()


if __name__ == "__main__":
    sys.exit(main())
