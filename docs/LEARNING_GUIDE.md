# Learning guide

Work through one part at a time: read the file, do the exercise, then answer the question aloud
before reading the answer. If you can do all eight, you can defend this project in an interview.

## 1. The data
**Read:** `src/lakehouse/sample.py`

Each row is a message about a trade, not a trade. `NEWT` is new, `CORR` corrects, `MODI` modifies,
`TERM` terminates, `EROR` says it should never have been reported. An update names the earlier
message in `Original Dissemination Identifier`.

**Exercise:** Open one zip in `data/sample/landing`. Find a `CORR` row and trace it to its original.

**Q: Why not just update the old row?**
Because the old value was reported to someone. An auditor can ask what we said that day, and an
overwritten row cannot answer.

## 2. Bronze: loading files safely
**Read:** `src/lakehouse/ingest.py`

*Idempotent* means that running it twice gives the same result as once. The file's hash is part of
its Bronze name, so a repeat is recognised and skipped.

**Exercise:** Run `lakehouse ingest` twice. Then delete one file from `data/sample/bronze` and run
it again. What was loaded?

**Q: What if the process is killed while writing?**
It writes to a `.partial` file and renames it at the end. Rename is atomic, so readers see the
complete file or nothing, and the next run loads it again.

**Q: Why store everything as text?**
If a conversion rule is wrong, we fix the rule and rebuild. Had we converted while loading, the
original value would be lost.

## 3. Silver: one outcome per row
**Read:** `dbt/models/staging/stg_messages.sql`, `dbt/models/silver/message_outcomes.sql`

`try_cast` turns an unreadable value into NULL instead of stopping the run. The rules then give
each row one outcome: accepted, quarantined or duplicate.

**Exercise:** Add a rule that quarantines trades lasting more than 60 years. Run
`lakehouse transform`, and check the reconciliation test still passes.

The rule `execution_after_report_date` rejects a trade executed after the day of the file it came
in. The limit is midnight UTC: 23:59:59 on the report date passes and 00:00:00 the next day does
not. The unit test `trade_cannot_be_executed_after_its_report_date` in `dbt/models/schema.yml`
checks both sides of that limit.

**Q: Why quarantine and not delete?**
A deleted row is a silent gap in a report. A quarantined row can be counted, explained and fixed.

A notional of zero is refused, except on a `TERM` message: when a trade ends, nothing may be left.

**Q: Why compare execution time with the report date, not with today's date?**
The answer must not depend on when we run the pipeline. Rebuilding last month's data next year has
to give the same result.

**Q: How do you know a rule works?**
The generator plants rows that break it and records how many. The test then checks that the
pipeline finds exactly that number: fewer means missed errors, more means good rows were rejected.

## 4. Linking corrections
**Read:** `dbt/models/silver/message_chains.sql`

Message 3 corrects 2, which corrects 1. All three are one trade. The recursive query starts at the
first message and keeps joining the next until nothing is left.

**Exercise:** Read the unit test `correction_of_a_correction_stays_one_trade` in
`dbt/models/schema.yml`. Add a chain of four.

**Q: What if the original message is missing?**
The update starts its own chain, named after the missing ID, and is marked `is_orphan`.

**Q: What if a message names itself as its original?**
This happens in the public files: 123 of 44,743 rows did it. The first version of this query never
reached them, so they and 5 rows that followed them disappeared. Now such a message starts its own
trade. The reconciliation test is what caught it, not a person.

## 5. Gold: trade history (the most important part)
**Read:** `dbt/models/gold/fct_trade_versions.sql`, `AS_OF_SQL` in `src/lakehouse/report.py`

SCD Type 2 keeps one row per version with the dates it was true: `valid_from` up to, but not
including, `valid_to`. The current version has no `valid_to`.

**Exercise:** Pick a trade with three versions. Work out by hand what was known on each date, then
check with SQL.

**Q: Why is `valid_to` exclusive?**
So that each date matches exactly one version. If both ends were inclusive, the day of a change
would match two and the trade would be counted twice.

**Q: Why order versions by message ID and not by event time?**
Message IDs rise as messages are published. Event time says when something happened, which can be
long before: some terminations sent in December 2026 had event times from 2024. Ordered by event
time, they came before older messages and the trades looked active again. In three days of real data,
455 of 37,418 trades ended with the wrong status.

**Q: How do you know the history is right?**
A test rebuilds a database from only the files up to a day, and compares it with the full
database asked about that day. They must match.

## 6. Reports that explain themselves
**Read:** `dbt/models/gold/rpt_restatements.sql`, `rpt_reconciliation.sql`

Reconciliation is the control you know from work: rows in must equal rows accepted + quarantined +
duplicate. The source count comes from Python and the rest from SQL, so one bug cannot hide in both.

**Exercise:** In `fct_trade_versions.sql`, add `where trade_status <> 'TERMINATED'` at the end.
Run `lakehouse transform`. Which test catches it? Undo the change.

**Q: Why was the date-range query faster?**
In our benchmark on synthetic data it took 34 ms, against 906 ms and 1,648 ms. The other two must
find the latest version of every trade each time. SCD Type 2 did that work once, during the build, so the query is a simple filter. The cost is a longer build.

## 7. Airflow and Docker
**Read:** `airflow/dags/trade_lakehouse.py`, `airflow/Dockerfile`, `docker-compose.yml`

Airflow decides when tasks run, in what order, and what happens on failure. It holds no business
logic: each task calls the same command you run by hand.

**Exercise:** Put a file named `bad.zip` in the landing folder and trigger the DAG. Read the
failed task's log. Then delete the file and wait two minutes: the retry succeeds by itself.

**Q: Why must the sample files be identical on Windows and Linux?**
Docker shares the `data` folder with Windows, and a file is recognised by its hash. Python writes a
different "system" byte into zips on each, so the same trades were once loaded twice. The pipeline
marked the copies as duplicates, and a test now checks that the bytes match.

**Q: Why two virtual environments?**
Airflow and dbt each need many packages, and their versions can clash. Separate environments mean
upgrading one cannot break the other.

**Q: Why is `catchup` off?**
Each run loads every file not yet loaded, so a missed day is picked up by the next run.

## 8. CI and the dashboard
**Read:** `.github/workflows/ci.yml`, `dashboard/app.py`

Every push to `main` and every pull request runs the linter and all tests on Linux and Windows. The dashboard only reads Gold, so
its figures match the reports.

**Exercise:** On a branch, break a rule on purpose, open a pull request, and watch CI fail.

**Q: What would you change for 100 times the data?**
Incremental models first, so only new days are processed. Then a warehouse or Spark, once one
machine is not enough. Bronze is already Parquet and the logic is in dbt, but DuckDB-specific SQL
such as `list_filter` and `try_cast` would need changes.
