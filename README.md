# Derivatives trade reporting lakehouse

Reported trades do not stand still. They get corrected, cancelled, sent twice, or arrive with
missing values. So two questions are harder than they look:

1. **What did we report on 7 January, given what we knew that day?**
2. **Why is today's figure for 7 January different?**

This project takes daily swap trade files, keeps every version of every trade, and answers both.
It runs on one laptop with free, open-source tools.

**[Open the live dashboard](https://sumanth-trade-lakehouse.streamlit.app)** (synthetic data only)

![Dashboard built from synthetic sample data](docs/dashboard.png)

## Run it

You need Python 3.11, 3.12 or 3.13.

```powershell
# Windows PowerShell
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -e ".[dashboard,dev]"
.venv\Scripts\lakehouse demo
.venv\Scripts\lakehouse as-of 2026-01-07
.venv\Scripts\streamlit run dashboard/app.py
```

On Linux or macOS, create the environment with `python3` and use `.venv/bin/` in place of
`.venv\Scripts\`. `demo` creates 19,117 synthetic rows, loads them, builds the tables and tests them.

To run it on a daily schedule in Airflow, start Docker, run `docker compose up --build`, and
open http://localhost:8080. Switch the `trade_lakehouse` DAG on, because new DAGs start paused.

## How it works

```mermaid
flowchart LR
    F[Daily zip files] --> B[Bronze<br/>Parquet, text as received]
    B --> O{One outcome<br/>per row}
    O -->|broken| Q[Quarantine<br/>with reasons]
    O -->|repeated| D[Duplicate]
    O -->|accepted| C[Link corrections<br/>to their trade]
    C --> G[Gold<br/>trade history, SCD Type 2]
    G --> R[Reports and dashboard]
```

| Problem | What the pipeline does |
|---|---|
| The same file is loaded twice | The file's SHA-256 is its Bronze name, so repeats are skipped |
| The load crashes halfway | Data goes to a temporary file, then is renamed in one step |
| A file has missing columns or cut-off rows | The whole file is refused and the run fails with the reason |
| A row is wrong | It goes to `silver.quarantine` with every rule it broke |
| A trade is reported before it was executed | It is quarantined: its execution time is after the file's day (UTC) |
| A correction corrects another correction | A recursive query walks the chain back to one trade |
| A message names itself as the one it changes | It starts its own trade, marked `is_orphan`, instead of being lost |
| A message arrives today about an event from years ago | Versions follow message ID order, not event time |
| A trade ends | It counts as zero from that day. A late change is kept in its history, but only a revive opens it again |
| An amount is not known yet | It is kept as unknown and left out of totals, which say how many trades they leave out |
| A trade changes currency | The old amount leaves its own currency and the new one enters the other. They are never added |
| Rows vanish without anyone noticing | A test fails unless every source row is accounted for |

The rules for ended trades and unknown amounts follow the
[CFTC technical specification for parts 43 and 45](https://cftc.gov/media/9921/Part43_45TechnicalSpecification12132023CLEAN/download),
version 3.3. Appendix F says that a change or correction never opens an ended trade again, and that
only a revive does. Footnote 50 gives the code for an amount that is not available: twenty nines, a
point and five nines. Only that exact value is read as unknown, so a large amount is never hidden.

## Results

Measured on a Windows 11 laptop (8-core AMD Ryzen 7 4800H, 16 GB RAM) with **synthetic** data:
60 files, 2,309,798 rows. Times cover the whole command, including start-up.

| Step | Result |
|---|---|
| Load all files to Bronze | 19.7 s |
| Build Silver and Gold, and run all dbt checks | 31.2 s |
| Load again with nothing new | 0.6 s |
| Rows unaccounted for | 0 |

One "as of" question over 2,273,798 synthetic trade versions:

| Approach | Time |
|---|---|
| Correlated subquery | 906 ms |
| Window function | 1,648 ms |
| **Stored date ranges (SCD Type 2)** | **34 ms** |

Each figure is the median of 15 runs, and the middle one of five such measurements. The fastest
method took between 26 and 37 ms.

Reproduce these with `lakehouse demo --days 20 --trades-per-day 20000`, then
`lakehouse benchmark`. This replaces the smaller sample; plain `lakehouse demo` brings it back.

## How it is tested

- **Planted defects.** The generator records each bad row it creates. The pipeline must find
  exactly those.
- **History check.** A second database is built from only the files up to a given day. The full
  database, asked "as of" that day, must give the same answer.
- **Restatement check.** First reported + corrections + errors + ended + real changes must equal
  the current figure in every row. A separate calculation in Python checks every step, for every
  group and every day.
- **Order check.** Every update must be a later version of the same trade as the message it updates.
- **Real cases.** Surprising rows found in the public files are copied in shape, with invented values,
  into the synthetic data, so every test run covers them.
- 16 pytest tests, plus 22 dbt tests on each build. GitHub Actions runs them on Linux and
  Windows with Python 3.11, 3.12 and 3.13.

## Using real data

Public swap trades are published on DTCC's
[Public Price Dissemination dashboard](https://pddata.dtcc.com/ppd/cftcdashboard), under
**Cumulative Reports**. Read the site's legal terms, download the zip files you want into
`data/real/landing/` without renaming them, then run `lakehouse run --source real`.

Tested with the Rates files for 21, 22 and 23 December 2026:

| Rows received | Accepted | Quarantined | Duplicates | Unaccounted for |
|---|---|---|---|---|
| 44,743 | 44,742 | 1 | 0 | 0 |

The first load failed the reconciliation test, because 128 valid rows were missing from Gold. That
led to three fixes: messages that name themselves, version order, and zero notional on terminations.

The amount is unknown in 92 rows, most of them the end of a trade. The code above was once read as a
number, and three open trades then added 100 quintillion each to the totals.

To run Airflow on this data, set `$env:LAKEHOUSE_SOURCE = "real"` before `docker compose up`.

`data/` is git-ignored: do not publish the raw files. Downloading is manual on purpose.

## Design choices and limits

- **DuckDB, not Spark or a cloud warehouse.** The data fits on one machine. The cost: one writer
  at a time, so runs cannot overlap.
- **Silver and Gold are rebuilt in full each run.** It is simple and always consistent with
  Bronze. With much more history, the next step would be incremental models.
- **"As of" follows the report date in the file name**, not the time the file was loaded.
- **Notional is never added across currencies**, because there is no exchange-rate source here.
- **Capped notionals** (published as `250,000,000+`) are a minimum, so totals are understated.
- **"Active" means not terminated or errored.** Trades past their expiration date still count.
- **Real data was tested for one asset class (Rates) and three days.** Other files may hold surprises.
- **Updates to trades from before the first file** are kept and marked `is_orphan`. They are left
  out of the restatement report, because their first value is unknown.
