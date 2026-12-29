# Derivatives trade reporting lakehouse

Reported trades do not stand still. They get corrected, cancelled, sent twice, or arrive with
missing values. So two questions are harder than they look:

1. **What did we report on 7 January, given what we knew that day?**
2. **Why is today's figure for 7 January different?**

This project takes daily swap trade files, keeps every version of every trade, and answers both. A
second part compares two systems live and finds trades they do not agree on. Everything runs on one
laptop with free, open-source tools.

**[Open the live dashboard](https://sumanth-trade-lakehouse.streamlit.app)** (synthetic data only)

![The Overview page: one trade over time, and why a total changed](docs/dashboard.png)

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
`.venv\Scripts\`. `demo` creates 19,117 synthetic rows, loads them, builds the tables and tests
them.

To run it on a daily schedule in Airflow, start Docker, run `docker compose up --build`, and
open http://localhost:8080. Switch the `trade_lakehouse` DAG on, because new DAGs start paused.

### Find breaks live

The online page replays a recording. To run the real thing, start Docker, then:

```powershell
.venv\Scripts\python -m pip install -e ".[live]"
docker compose -f docker-compose.kafka.yml up -d --wait
.venv\Scripts\lakehouse live watch
```

Leave that running. In a second window, send synthetic trades with planted breaks. When the last
time limit has passed, about 80 seconds after the start, check that exactly those were found:

```powershell
.venv\Scripts\lakehouse live send
.venv\Scripts\lakehouse live compare
```

Stop with Ctrl+C, then `docker compose -f docker-compose.kafka.yml down`.

## How the daily part works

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
| An amount is blank or not known yet | It is kept as unknown and left out of totals, which say how many trades they leave out |
| A trade changes currency | The old amount leaves its own currency and the new one enters the other. They are never added |
| Rows vanish without anyone noticing | A test fails unless every source row is accounted for |

The rules for ended trades and unknown amounts follow the
[CFTC technical specification for parts 43 and 45](https://cftc.gov/media/9921/Part43_45TechnicalSpecification12132023CLEAN/download),
version 3.3. Appendix F says that a change or correction never opens an ended trade again, and that
only a revive does. Footnote 50 gives the code for an amount that is not available: twenty nines, a
point and five nines. Only that exact value is read as unknown, so a large amount is never hidden.
That a blank amount counts as unknown too, and not as zero, is a choice of this project.

## How the live part works

![The Live breaks page: what each system says about the same trade](docs/live_breaks.png)

```mermaid
flowchart LR
    A[Front office] --> K[Kafka<br/>one shared clock]
    B[Back office] --> K
    K --> D[Detector<br/>Python]
    D --> S[SQLite<br/>trades, breaks, position]
    S --> P[Live breaks page]
```

Both systems should send the same trade within 30 seconds. If not, there is a break: one side is
**missing** or **late**, the two sides are **mismatched**, or one system sent the trade twice.

| Problem | What the detector does |
|---|---|
| The two systems' clocks differ | Kafka stamps every message, so only one clock counts |
| A trade is not read yet, but not missing | It is called missing only after everything up to its limit was read |
| The detector dies halfway | Trades, breaks and the reading position are saved together, or not at all |
| A message is read twice | It has the same position in Kafka, so it replaces itself |
| Kafka deleted messages we have not read | It stops and says so. Skipping them would give wrong breaks |
| Two copies of a trade differ | It keeps the first, shows both, and leaves the choice to a person |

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

The live detector, in tests with a real Kafka on the same laptop: 623 messages for 300 synthetic
trades, 129 planted breaks.

| Check | Result |
|---|---|
| Planted breaks found | 129 of 129 |
| Breaks reported that were not planted | 0 |
| Forced stops of the detector | 37, of which 21 while saving |
| Trades lost or counted twice after them | 0 |
| Time to recover | typically 1.4 s, at most 1.9 s |

## How it is tested

- **Planted defects.** The generator records each bad row it creates. The pipeline must find exactly
  those.
- **History check.** A second database is built from only the files up to a given day. The full
  database, asked "as of" that day, must give the same answer.
- **Restatement check.** First reported + corrections + errors + ended + real changes must equal the
  current figure in every row. A separate calculation in Python checks every step, for every group
  and every day.
- **Order check.** Every update must be a later version of the same trade as the message it updates.
- **Real cases.** Surprising rows found in the public files are copied in shape, with invented
  values, into the synthetic data, so every test run covers them.
- **Crash check.** The detector is stopped by force again and again, and Kafka is restarted, while
  messages flow. The breaks must be the same as in a run without crashes.
- **Page check.** Every page is opened in a real browser at four screen sizes, light and dark. The
  numbers on the pages are compared with the database.
- 279 pytest tests, 18 of them with a real Kafka, and 27 dbt checks on each build. GitHub Actions
  runs them on Linux and Windows with Python 3.11, 3.12 and 3.13, and the Kafka tests on Linux.

**Not tested:** Safari, Firefox, a real phone, a screen reader, a power cut, and Kafka being away
for more than two minutes while trades are sent.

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

The amount is the code above in 92 rows, most of them the end of a trade. It was once read as a
number, and three open trades then added 100 quintillion each to the totals. The amount is blank in
161 more rows, but all of those end a trade or report it in error, so no total depends on them.

To run Airflow on this data, set `$env:LAKEHOUSE_SOURCE = "real"` before `docker compose up`.

`data/` is git-ignored: do not publish the raw files. Downloading is manual on purpose.

## Security

Checked on 29 December 2026:

- **Dependencies:** every Python package that this project installs was compared with the public
  [OSV](https://osv.dev) list. Pillow, which Streamlit installs, has one open issue without a fix,
  [CVE-2026-137940](https://osv.dev/vulnerability/GHSA-rr9w-vmjp-9cg9). It needs a pixel calculation
  (`ImageMath`) that this app does not use.
- **Code and Git history:** the code was scanned with ruff's security rules, and the whole history
  for passwords, keys and personal data. Nothing needed fixing.

Airflow and Kafka have no login. They are for local use only, and their ports are open only to your
own computer. The Docker images themselves were not scanned.

## Design choices and limits

- **SQLite for the live part, not DuckDB.** The dashboard must read while the detector writes.
- **One detector, one Kafka, no alerts.** That is enough for one laptop. If the detector is off,
  nothing is lost, but nobody is told about a new break until it runs again.
- **DuckDB, not Spark or a cloud warehouse.** The data fits on one machine. The cost: one writer at
  a time, so runs cannot overlap.
- **Silver and Gold are rebuilt in full each run.** It is simple and always consistent with Bronze.
  With much more history, the next step would be incremental models.
- **"As of" follows the report date in the file name**, not the time the file was loaded.
- **Notional is never added across currencies**, because there is no exchange-rate source here.
- **Capped notionals** (published as `250,000,000+`) are a minimum, so totals are understated.
- **"Active" means not terminated or errored.** Trades past their expiration date still count.
- **Real data was tested for one asset class (Rates) and three days.** Other files may hold
  surprises.
- **Updates to trades from before the first file** are kept and marked `is_orphan`. They are left
  out of the restatement report, because their first value is unknown.