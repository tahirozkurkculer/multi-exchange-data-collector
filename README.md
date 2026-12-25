# Multi-Exchange Data Collector

A Python tool that collects public data from five APIs on a schedule, stores it in SQLite, detects what changed since the last run and exports a formatted Excel report.

The sources here are crypto exchanges (Binance, Bybit, OKX, Bitget, Gate.io). The same structure works for any set of APIs, such as product catalogues, price lists or listings.

![Excel report](docs/report.png)

Open the full example: [`sample_output/market_report.xlsx`](sample_output/market_report.xlsx)

## What it does

- **Collects** the contract lists of five exchanges, and funding rate history from OKX and Bitget
- **Detects changes** between runs: new or removed contracts, status, delisting dates and funding intervals
- **Saves data before it disappears:** when a contract on OKX, Bitget or Bybit is being delisted, its price and funding history is downloaded and kept up to date until it closes
- **Reports** to Excel: summary with chart, changes, funding rates and all contracts

The sample was built from a database with 4,624 contracts and 586,075 funding records.

## How it handles problems

| Problem | What happens |
|---|---|
| Rate limit or server error | Waits and retries with increasing delays |
| One exchange is down | The others continue; the error is written to `status.json` |
| Run started twice | The second run exits |
| Same record received again | Ignored, so there are no duplicates |
| Run interrupted | The next run continues from the last saved record of each symbol |
| History download fails | Received data is kept; retried on later runs, up to 20 times |

## Quick start

Developed on Windows with Python 3.14; tests also pass on Linux with Python 3.13.

```bash
pip install -r requirements.txt
python collect.py         # one collection run
python export_excel.py    # writes reports/market_report.xlsx
```

The first run downloads the available history, so it takes longer than later ones. No API keys are needed.

Report options: `python export_excel.py --days 30 --out my_report.xlsx`

On Windows, `install_schedule.bat` runs the collector every 6 hours and `remove_schedule.bat` stops it. On Linux, use cron.

## Tests

```bash
pip install -r requirements-dev.txt
python run_tests.py
```

The 15 tests run offline on saved API responses. They cover pagination, resuming, duplicates, change detection, delisted contracts, one exchange failing, the run lock and the numbers in the Excel report. One test also checks that the code contains no order endpoints or signed requests.

## Files

| File | Purpose |
|---|---|
| `collect.py` | Runs the collection steps, logging and status file |
| `exchanges.py` | One set of functions per API, returning a common format |
| `http_client.py` | GET requests with rate limiting and retries |
| `storage.py` | SQLite tables, change detection and download queue |
| `export_excel.py` | Excel report |

## Notes

Personal project, built with AI-assisted coding. It only reads public market data; it does not trade and is not financial advice.
