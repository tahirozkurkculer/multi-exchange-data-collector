"""Per-exchange SQLite storage with WAL mode for contracts, events, funding, candles, and rescue queue."""

from __future__ import annotations

import os
import sqlite3
from typing import Any, Iterable

RESCUE_EXCHANGES = frozenset({"okx", "bitget", "bybit"})
DELIST_WINDOW_MS = 14 * 86400 * 1000
RECENT_DELIST_GRACE_MS = 24 * 3600 * 1000
# Wait this long after the delisting time so the last candle and funding record are final.
CLOSE_SETTLE_MS = 3600 * 1000
CLOSED_STATUSES = ("closed", "off", "offline", "disappeared")
# Note prefix of downloads that are complete so far but whose contract is still open.
WAITING_NOTE = "waiting for close"
SCHEMA_VERSION = 1

# Status substrings that indicate a contract is delisting, settling, closed, or offline.
DELIST_STATUS_KEYWORDS = (
    "delist",
    "closed",
    "close",
    "settling",
    "settle",
    "delivering",
    "offline",
    "suspend",
    "off",
    "disappeared",
)

# Statuses that represent an active/upcoming delisting process even on first observation.
ACTIVE_DELISTING_KEYWORDS = (
    "delist",
    "settling",
    "delivering",
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS contracts (
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    status TEXT,
    contract_type TEXT,
    list_time INTEGER,
    delist_time INTEGER,
    funding_interval_h REAL,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    raw_json TEXT,
    PRIMARY KEY (exchange, symbol)
);

CREATE TABLE IF NOT EXISTS contract_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    field TEXT NOT NULL,
    old TEXT,
    new TEXT
);

CREATE INDEX IF NOT EXISTS idx_contract_events_ex_sym
    ON contract_events (exchange, symbol, ts);

CREATE TABLE IF NOT EXISTS funding (
    symbol TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    rate REAL NOT NULL,
    PRIMARY KEY (symbol, ts_ms)
);

CREATE TABLE IF NOT EXISTS candles_1h (
    symbol TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL NOT NULL,
    quote_volume REAL,
    PRIMARY KEY (symbol, ts_ms)
);

CREATE TABLE IF NOT EXISTS rescue (
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    triggered INTEGER NOT NULL,
    done INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    note TEXT,
    PRIMARY KEY (exchange, symbol)
);
"""


def is_delist_like_status(status: str | None) -> bool:
    if not status:
        return False
    low = status.strip().lower()
    if low in ("normal", "trading", "live", "prelaunch", "preopen", "listed"):
        return False
    return any(kw in low for kw in DELIST_STATUS_KEYWORDS)


def is_actively_delisting_status(status: str | None) -> bool:
    if not status:
        return False
    low = status.strip().lower()
    return any(kw in low for kw in ACTIVE_DELISTING_KEYWORDS)


def _str_or_none(val: Any) -> str | None:
    if val is None:
        return None
    return str(val)


class ExchangeDB:
    """SQLite database wrapper for a single exchange."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.conn = sqlite3.connect(db_path, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA busy_timeout=15000;")
        self.conn.executescript(SCHEMA_SQL)
        self._migrate()
        self.conn.commit()

    def _migrate(self) -> None:
        """Queue finished downloads again once: older versions could store them incomplete."""
        if self.conn.execute("PRAGMA user_version").fetchone()[0] >= SCHEMA_VERSION:
            return
        self.conn.execute("UPDATE rescue SET done = 0, attempts = 0, note = 'requeued after upgrade' WHERE done = 1")
        self.conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "ExchangeDB":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def upsert_contracts(
        self,
        exchange: str,
        records: list[dict[str, Any]],
        now_ms: int,
    ) -> dict[str, Any]:
        """Upsert contract snapshot, emit contract_events, and enqueue rescue triggers.

        Each record dict must contain:
            symbol, status, contract_type, list_time, delist_time,
            funding_interval_h, raw_json
        """
        cur = self.conn.cursor()
        existing_rows = cur.execute(
            """
            SELECT symbol, status, contract_type, list_time, delist_time,
                   funding_interval_h, first_seen, last_seen
            FROM contracts
            WHERE exchange = ?
            """,
            (exchange,),
        ).fetchall()
        existing: dict[str, sqlite3.Row] = {row["symbol"]: row for row in existing_rows}

        events_to_insert: list[tuple[int, str, str, str, str | None, str | None]] = []
        rescues_to_queue: list[tuple[str, str, int, str]] = []
        incoming_symbols: set[str] = set()
        new_count = 0
        updated_count = 0

        for rec in records:
            sym = rec["symbol"]
            incoming_symbols.add(sym)
            status = rec.get("status")
            contract_type = rec.get("contract_type")
            list_time = rec.get("list_time")
            delist_time = rec.get("delist_time")
            interval_h = rec.get("funding_interval_h")
            raw_json = rec.get("raw_json")

            prev = existing.get(sym)
            if prev is None:
                new_count += 1
                cur.execute(
                    """
                    INSERT INTO contracts (
                        exchange, symbol, status, contract_type, list_time,
                        delist_time, funding_interval_h, first_seen, last_seen, raw_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        exchange,
                        sym,
                        status,
                        contract_type,
                        list_time,
                        delist_time,
                        interval_h,
                        now_ms,
                        now_ms,
                        raw_json,
                    ),
                )
                events_to_insert.append((now_ms, exchange, sym, "new_contract", None, _str_or_none(status)))

                if exchange in RESCUE_EXCHANGES:
                    if is_actively_delisting_status(status):
                        rescues_to_queue.append((exchange, sym, now_ms, f"status={status}"))
                    elif delist_time is not None and (now_ms - RECENT_DELIST_GRACE_MS) <= delist_time <= (now_ms + DELIST_WINDOW_MS):
                        rescues_to_queue.append((exchange, sym, now_ms, f"delist_time={delist_time}"))
            else:
                updated_count += 1
                old_status = prev["status"]
                old_delist = prev["delist_time"]
                old_interval = prev["funding_interval_h"]

                if old_status != status:
                    events_to_insert.append(
                        (now_ms, exchange, sym, "status", _str_or_none(old_status), _str_or_none(status))
                    )
                    if (
                        exchange in RESCUE_EXCHANGES
                        and is_delist_like_status(status)
                        and not is_delist_like_status(old_status)
                    ):
                        rescues_to_queue.append((exchange, sym, now_ms, f"status:{old_status}->{status}"))

                if old_delist != delist_time:
                    events_to_insert.append(
                        (now_ms, exchange, sym, "delist_time", _str_or_none(old_delist), _str_or_none(delist_time))
                    )

                if old_interval != interval_h:
                    events_to_insert.append(
                        (
                            now_ms,
                            exchange,
                            sym,
                            "funding_interval_h",
                            _str_or_none(old_interval),
                            _str_or_none(interval_h),
                        )
                    )

                if exchange in RESCUE_EXCHANGES and delist_time is not None:
                    if (now_ms - RECENT_DELIST_GRACE_MS) <= delist_time <= (now_ms + DELIST_WINDOW_MS):
                        rescues_to_queue.append((exchange, sym, now_ms, f"delist_time={delist_time}"))

                cur.execute(
                    """
                    UPDATE contracts
                    SET status = ?, contract_type = ?, list_time = ?, delist_time = ?,
                        funding_interval_h = ?, last_seen = ?, raw_json = ?
                    WHERE exchange = ? AND symbol = ?
                    """,
                    (
                        status,
                        contract_type,
                        list_time,
                        delist_time,
                        interval_h,
                        now_ms,
                        raw_json,
                        exchange,
                        sym,
                    ),
                )

        # Detect contracts that disappeared from the exchange's contract list.
        disappeared_count = 0
        for sym, prev in existing.items():
            if sym in incoming_symbols:
                continue
            old_status = prev["status"]
            if old_status == "DISAPPEARED":
                continue
            disappeared_count += 1
            events_to_insert.append((now_ms, exchange, sym, "disappeared", _str_or_none(old_status), "DISAPPEARED"))
            cur.execute(
                "UPDATE contracts SET status = 'DISAPPEARED' WHERE exchange = ? AND symbol = ?",
                (exchange, sym),
            )
            if exchange in RESCUE_EXCHANGES:
                rescues_to_queue.append((exchange, sym, now_ms, f"disappeared(prev={old_status})"))

        if events_to_insert:
            cur.executemany(
                """
                INSERT INTO contract_events (ts, exchange, symbol, field, old, new)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                events_to_insert,
            )

        queued_rescues = 0
        if rescues_to_queue:
            before = self.conn.total_changes
            cur.executemany(
                """
                INSERT OR IGNORE INTO rescue (exchange, symbol, triggered, done, attempts, note)
                VALUES (?, ?, ?, 0, 0, ?)
                """,
                rescues_to_queue,
            )
            queued_rescues = self.conn.total_changes - before

        self.conn.commit()
        return {
            "total_incoming": len(records),
            "new_contracts": new_count,
            "updated_contracts": updated_count,
            "disappeared": disappeared_count,
            "events_logged": len(events_to_insert),
            "rescues_queued": queued_rescues,
        }

    def get_active_symbols(self, exchange: str) -> list[str]:
        """Return symbols that are not permanently closed/disappeared."""
        rows = self.conn.execute(
            "SELECT symbol, status FROM contracts WHERE exchange = ? ORDER BY symbol",
            (exchange,),
        ).fetchall()
        result: list[str] = []
        for row in rows:
            st = (row["status"] or "").strip().lower()
            if st in ("closed", "disappeared", "off"):
                continue
            result.append(row["symbol"])
        return result

    def get_last_funding_ts(self, symbol: str) -> int | None:
        row = self.conn.execute(
            "SELECT MAX(ts_ms) AS max_ts FROM funding WHERE symbol = ?",
            (symbol,),
        ).fetchone()
        return int(row["max_ts"]) if row and row["max_ts"] is not None else None

    def get_last_candle_ts(self, symbol: str) -> int | None:
        return self.conn.execute(
            "SELECT MAX(ts_ms) FROM candles_1h WHERE symbol = ?", (symbol,)
        ).fetchone()[0]

    def is_awaiting_close(self, exchange: str, symbol: str, now_ms: int) -> bool:
        """True while a delisting contract can still produce new candles or funding records."""
        row = self.conn.execute(
            "SELECT status, delist_time FROM contracts WHERE exchange = ? AND symbol = ?",
            (exchange, symbol),
        ).fetchone()
        if row is None:
            return False
        if row["delist_time"] is not None and row["delist_time"] <= now_ms:
            return now_ms < row["delist_time"] + CLOSE_SETTLE_MS
        if (row["status"] or "").strip().lower() in CLOSED_STATUSES:
            return False
        return row["delist_time"] is not None or is_delist_like_status(row["status"])

    def insert_funding_rows(self, rows: Iterable[tuple[str, int, float]]) -> int:
        row_list = list(rows)
        if not row_list:
            return 0
        before = self.conn.total_changes
        self.conn.executemany(
            "INSERT OR IGNORE INTO funding (symbol, ts_ms, rate) VALUES (?, ?, ?)",
            row_list,
        )
        self.conn.commit()
        return self.conn.total_changes - before

    def insert_candles_1h(
        self,
        rows: Iterable[tuple[str, int, float, float, float, float, float, float | None]],
    ) -> int:
        """Store candles and return how many are new.

        Existing candles are updated, because the newest one may have been saved mid-hour.
        """
        row_list = list(rows)
        if not row_list:
            return 0
        count_sql = "SELECT COUNT(*) FROM candles_1h"
        before = self.conn.execute(count_sql).fetchone()[0]
        self.conn.executemany(
            """
            INSERT INTO candles_1h
                (symbol, ts_ms, open, high, low, close, volume, quote_volume)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (symbol, ts_ms) DO UPDATE SET
                open = excluded.open, high = excluded.high, low = excluded.low,
                close = excluded.close, volume = excluded.volume,
                quote_volume = excluded.quote_volume
            """,
            row_list,
        )
        self.conn.commit()
        return self.conn.execute(count_sql).fetchone()[0] - before

    def get_pending_rescues(self, exchange: str, max_attempts: int = 20) -> list[sqlite3.Row]:
        return self.conn.execute(
            """
            SELECT exchange, symbol, triggered, done, attempts, note
            FROM rescue
            WHERE exchange = ? AND done = 0 AND attempts < ?
            ORDER BY triggered ASC
            """,
            (exchange, max_attempts),
        ).fetchall()

    def update_rescue(
        self,
        exchange: str,
        symbol: str,
        done: int,
        attempts: int,
        note: str,
    ) -> None:
        self.conn.execute(
            """
            UPDATE rescue
            SET done = ?, attempts = ?, note = ?
            WHERE exchange = ? AND symbol = ?
            """,
            (done, attempts, note, exchange, symbol),
        )
        self.conn.commit()
