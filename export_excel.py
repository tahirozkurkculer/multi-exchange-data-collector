"""Build an Excel report from the collected SQLite databases.

Usage:
    python export_excel.py [--data-dir data] [--out reports/market_report.xlsx] [--days 7]

Databases are opened read-only. The reporting window ends at the newest funding
record or contract snapshot found in the data, not at the current clock time,
so the same databases always give the same report.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import pathlib
import sqlite3
import sys
from typing import Any

import xlsxwriter

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
EXCHANGES = ("binance", "bybit", "okx", "bitget", "gate")
INACTIVE_STATUSES = ("closed", "disappeared", "off", "settling")
DAY_MS = 86_400_000

FIELD_LABELS = {
    "status": "Status",
    "delist_time": "Delisting date",
    "funding_interval_h": "Funding interval (h)",
    "disappeared": "Removed from exchange",
}


def to_datetime(ms: int | None) -> dt.datetime | None:
    """Milliseconds since epoch -> naive UTC datetime (Excel has no time zones)."""
    if ms is None:
        return None
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).replace(tzinfo=None, microsecond=0)


def is_active(status: str | None) -> bool:
    return (status or "").strip().lower() not in INACTIVE_STATUSES


def open_read_only(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{pathlib.Path(path).resolve().as_uri()}?mode=ro", uri=True, timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn


def load_data(data_dir: str, days: int) -> dict[str, Any]:
    """Read everything the report needs. Missing databases are skipped."""
    conns = {}
    for exchange in EXCHANGES:
        path = os.path.join(data_dir, f"{exchange}.db")
        if os.path.exists(path):
            conns[exchange] = open_read_only(path)
    if not conns:
        raise FileNotFoundError(f"No exchange databases found in {data_dir}. Run collect.py first.")

    try:
        newest = [
            value
            for conn in conns.values()
            for value in conn.execute(
                "SELECT (SELECT MAX(ts_ms) FROM funding), (SELECT MAX(last_seen) FROM contracts)"
            ).fetchone()
            if value is not None
        ]
        if not newest:
            raise ValueError("The databases are empty. Run collect.py first.")
        end_ms = max(newest)
        start_ms = end_ms - days * DAY_MS

        first_ms = min(
            value
            for conn in conns.values()
            for value in conn.execute("SELECT MIN(first_seen) FROM contracts").fetchone()
            if value is not None
        )
        contracts, funding, changes, totals = [], [], [], {}
        for exchange, conn in conns.items():
            for r in conn.execute("SELECT * FROM contracts ORDER BY symbol"):
                contracts.append(
                    (
                        exchange,
                        r["symbol"],
                        "Yes" if is_active(r["status"]) else "No",
                        r["status"],
                        r["contract_type"],
                        r["funding_interval_h"],
                        to_datetime(r["list_time"]),
                        to_datetime(r["delist_time"]),
                    )
                )
            for r in conn.execute(
                """
                SELECT symbol, COUNT(*) AS n, AVG(rate) AS mean, MIN(rate) AS low,
                       MAX(rate) AS high, SUM(rate) AS total
                FROM funding WHERE ts_ms > ? AND ts_ms <= ?
                GROUP BY symbol
                """,
                (start_ms, end_ms),
            ):
                funding.append((exchange, r["symbol"], r["n"], r["mean"], r["low"], r["high"], r["total"]))
            for r in conn.execute(
                "SELECT * FROM contract_events WHERE field != 'new_contract' AND ts > ? AND ts <= ?",
                (start_ms, end_ms),
            ):
                old, new = r["old"], r["new"]
                if r["field"] == "delist_time":
                    old, new = (
                        to_datetime(int(v)).strftime("%Y-%m-%d %H:%M") if v else "not set" for v in (old, new)
                    )
                elif r["field"] == "funding_interval_h":
                    old, new = (f"{float(v):g}" if v else "not set" for v in (old, new))
                changes.append(
                    (to_datetime(r["ts"]), exchange, r["symbol"], FIELD_LABELS.get(r["field"], r["field"]), old, new)
                )
            totals[exchange] = {
                "funding": conn.execute("SELECT COUNT(*) FROM funding").fetchone()[0],
                "candles": conn.execute("SELECT COUNT(*) FROM candles_1h").fetchone()[0],
            }
    finally:
        for conn in conns.values():
            conn.close()

    funding.sort(key=lambda row: row[6])
    changes.sort(key=lambda row: (row[0], row[1], row[2]), reverse=True)
    return {
        "start": to_datetime(start_ms),
        "end": to_datetime(end_ms),
        "first_run": to_datetime(first_ms),
        "days": days,
        "contracts": contracts,
        "funding": funding,
        "changes": changes,
        "totals": totals,
    }


def write_table(wb, ws, title: str, note: str, columns, rows) -> None:
    """Write a titled, filterable table. `columns` is a list of (header, width, format)."""
    base = {"font_name": "Arial", "font_size": 10}
    ws.hide_gridlines(2)
    ws.write(0, 0, title, wb.add_format({**base, "bold": True, "font_size": 14}))
    ws.write(1, 0, note, wb.add_format({**base, "font_color": "#595959"}))
    head = {**base, "bold": True, "font_color": "white", "bg_color": "#1F3A5F", "text_wrap": True, "valign": "vcenter"}
    for col, (header, width, fmt) in enumerate(columns):
        ws.set_column(col, col, width, fmt)
        right = fmt.text_h_align == 3  # match the header to its column
        ws.write(3, col, header, wb.add_format({**head, "align": "right" if right else "left"}))
    ws.set_row(3, 30)
    for i, row in enumerate(rows, start=4):
        for col, value in enumerate(row):
            if value is None:
                continue
            fmt = columns[col][2]
            if isinstance(value, dt.datetime):
                ws.write_datetime(i, col, value, fmt)
            elif isinstance(value, str):
                ws.write_string(i, col, value, fmt)
            else:
                ws.write_number(i, col, value, fmt)
    ws.freeze_panes(4, 2)
    if rows:
        ws.autofilter(3, 0, 3 + len(rows), len(columns) - 1)
    ws.set_landscape()
    ws.fit_to_pages(1, 0)
    ws.repeat_rows(3)


def build_report(data_dir: str, out_path: str, days: int = 7) -> dict[str, Any]:
    """Create the workbook and return the data it was built from."""
    if days < 1:
        raise ValueError("days must be at least 1")
    data = load_data(data_dir, days)
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)

    wb = xlsxwriter.Workbook(out_path)
    base = {"font_name": "Arial", "font_size": 10}
    text = wb.add_format({**base, "num_format": "@", "align": "left"})
    whole = wb.add_format({**base, "num_format": "#,##0", "align": "right"})
    hours = wb.add_format({**base, "num_format": "0", "align": "right"})
    rate = wb.add_format({**base, "num_format": "0.0000%;[Red]-0.0000%", "align": "right"})
    date = wb.add_format({**base, "num_format": "yyyy-mm-dd", "align": "right"})
    stamp = wb.add_format({**base, "num_format": "yyyy-mm-dd hh:mm", "align": "left"})

    summary = wb.add_worksheet("Summary")
    changes_ws = wb.add_worksheet("Changes")
    funding_ws = wb.add_worksheet("Funding")
    contracts_ws = wb.add_worksheet("Contracts")
    period = f"{data['start']:%Y-%m-%d %H:%M} to {data['end']:%Y-%m-%d %H:%M} UTC"

    write_table(
        wb, changes_ws, "Contract changes", f"Changes detected {period}. Times are UTC.",
        [("Detected", 20, stamp), ("Exchange", 12, text), ("Symbol", 22, text),
         ("What changed", 24, text), ("Before", 20, text), ("After", 20, text)],
        data["changes"],
    )
    write_table(
        wb, funding_ws, "Funding rates by contract",
        f"{period}. Lowest total first. Negative: shorts pay longs.",
        [("Exchange", 12, text), ("Symbol", 24, text), ("Payments", 11, whole), ("Average rate", 14, rate),
         ("Lowest", 14, rate), ("Highest", 14, rate), (f"{days}-day total", 14, rate)],
        data["funding"],
    )
    write_table(
        wb, contracts_ws, "All tracked contracts", "Latest snapshot from each exchange.",
        [("Exchange", 12, text), ("Symbol", 24, text), ("Active", 9, text), ("Exchange status", 18, text),
         ("Type", 20, text), ("Funding interval (h)", 14, hours), ("Listed", 13, date), ("Delisting", 13, date)],
        data["contracts"],
    )

    # Summary: counts are live formulas over the other sheets, with cached
    # values so that previewers which do not calculate still show numbers.
    summary.hide_gridlines(2)
    summary.set_column(0, 0, 18)
    summary.set_column(1, 6, 17)
    title = wb.add_format({**base, "bold": True, "font_size": 16})
    muted = wb.add_format({**base, "font_color": "#595959"})
    left_head = wb.add_format({**base, "bold": True, "font_color": "white", "bg_color": "#1F3A5F"})
    right_head = wb.add_format(
        {**base, "bold": True, "font_color": "white", "bg_color": "#1F3A5F", "align": "right", "text_wrap": True}
    )
    total_text = wb.add_format({**base, "bold": True, "top": 1})
    total_num = wb.add_format({**base, "bold": True, "top": 1, "num_format": "#,##0"})
    summary.write(0, 0, "Exchange data report", title)
    summary.write(1, 0, f"Period: {period}", muted)
    for col, header in enumerate(
        ("Exchange", "Contracts", "Active", "Inactive", f"Changes ({days} days)", "Funding records stored",
         "Hourly candles stored")
    ):
        summary.write(3, col, header, right_head if col else left_head)
    summary.set_row(3, 30)

    n_contracts, n_changes = max(len(data["contracts"]), 1) + 4, max(len(data["changes"]), 1) + 4
    names = list(data["totals"])
    first, last = 5, 4 + len(names)
    columns_total = [0] * 6
    for i, exchange in enumerate(names):
        row = first + i  # 1-based Excel row
        own = [c for c in data["contracts"] if c[0] == exchange]
        active = sum(1 for c in own if c[2] == "Yes")
        values = [len(own), active, len(own) - active, sum(1 for c in data["changes"] if c[1] == exchange),
                  data["totals"][exchange]["funding"], data["totals"][exchange]["candles"]]
        columns_total = [a + b for a, b in zip(columns_total, values)]
        summary.write(row - 1, 0, exchange, text)
        summary.write_formula(row - 1, 1, f"=COUNTIF(Contracts!$A$5:$A${n_contracts},$A{row})", whole, values[0])
        summary.write_formula(
            row - 1, 2,
            f'=COUNTIFS(Contracts!$A$5:$A${n_contracts},$A{row},Contracts!$C$5:$C${n_contracts},"Yes")',
            whole, values[1],
        )
        summary.write_formula(row - 1, 3, f"=B{row}-C{row}", whole, values[2])
        summary.write_formula(row - 1, 4, f"=COUNTIF(Changes!$B$5:$B${n_changes},$A{row})", whole, values[3])
        summary.write_number(row - 1, 5, values[4], whole)
        summary.write_number(row - 1, 6, values[5], whole)
    summary.write(last, 0, "Total", total_text)
    for col, value in enumerate(columns_total, start=1):
        letter = "ABCDEFG"[col]
        summary.write_formula(last, col, f"=SUM({letter}{first}:{letter}{last})", total_num, value)
    summary.write(last + 2, 0, "Inactive: closed, settling or removed by the exchange.", muted)
    summary.write(last + 3, 0, "Stored totals cover the whole database, not only the period above.", muted)
    summary.write(last + 4, 0, f"Changes are detected from the first run onwards ({data['first_run']:%Y-%m-%d}).", muted)

    chart = wb.add_chart({"type": "bar", "subtype": "stacked"})
    for col, color in ((2, "#1F3A5F"), (3, "#B8C4D3")):
        chart.add_series(
            {
                "name": ["Summary", 3, col],
                "categories": ["Summary", first - 1, 0, last - 1, 0],
                "values": ["Summary", first - 1, col, last - 1, col],
                "fill": {"color": color},
                "gap": 60,
            }
        )
    font = {"name": "Arial", "size": 9}
    chart.set_title({"name": "Contracts by exchange", "name_font": {"name": "Arial", "size": 12}, "overlay": False})
    chart.set_y_axis({"reverse": True, "num_font": font})
    chart.set_x_axis({"num_font": font, "num_format": "#,##0", "major_gridlines": {"visible": True, "line": {"color": "#E3E3E3"}}, "label_position": "high"})
    chart.set_legend({"position": "bottom", "font": font})
    chart.set_size({"width": 880, "height": 300})
    summary.insert_chart(last + 6, 0, chart)
    summary.set_landscape()
    summary.fit_to_pages(1, 1)
    wb.close()
    return data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export the collected data to an Excel report.")
    parser.add_argument("--data-dir", default=os.path.join(BASE_DIR, "data"))
    parser.add_argument("--out", default=os.path.join(BASE_DIR, "reports", "market_report.xlsx"))
    parser.add_argument("--days", type=int, default=7, help="length of the reporting window (default: 7)")
    args = parser.parse_args(argv)
    try:
        data = build_report(args.data_dir, args.out, args.days)
    except (FileNotFoundError, ValueError, OSError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(f"Saved {args.out}: {len(data['contracts'])} contracts, "
          f"{len(data['funding'])} funding rows, {len(data['changes'])} changes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
