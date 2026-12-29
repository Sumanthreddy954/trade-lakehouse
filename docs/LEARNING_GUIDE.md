# Learning guide

Work through one part at a time: read the file, do the exercise, then answer the question aloud
before reading the answer. Parts 1 to 8 are the daily pipeline. Parts 9 to 15 are version 2, the
live break detector. The last page is a two-minute demo.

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
time, a termination can come before older messages, and the wrong message decides the status. In
three days of real data, 283 of 37,545 trades would end with the wrong status.

**Q: A trade ended, and then a change arrives for it. Is it open again?**
No. The change is kept in its history, but the trade stays ended and counts as zero. Only a revive
(`REVI`) opens it again. This is the rule in the official CFTC specification, linked in the README.
In three days of real data, 301 trades received such a late change. The first version of this
project opened them again by mistake.

**Q: What is an amount of 99,999,999,999,999,999,999.99999?**
The official code for "not available". Read as a number, it once added 100 quintillion to a total.
Now exactly that value is marked unknown. The row stays, because it may be the message that ends a
trade, and each total says how many trades it leaves out. The rule is not "very large", because that
could hide a real amount.

**Q: What if a change arrives with no amount at all?**
It is unknown too, not zero. The trade is still open, so zero would say that its value was lost. It
is left out of the total and counted, until a real amount arrives. A new trade with no amount and no
quantity is set aside, because nothing says how big it is.

**Q: How do you know the history is right?**
A test rebuilds a database from only the files up to a day, and compares it with the full
database asked about that day. They must match.

## 6. Reports that explain themselves
**Read:** `dbt/models/gold/fct_notional_changes.sql`, `rpt_restatements.sql`,
`rpt_reconciliation.sql`

Every change of a total has one of these causes: a correction, an error, an ended trade or a real
change. `fct_notional_changes` stores each change with its cause, and the reports only add them up.
So reported then + all causes = known now.

Reconciliation is the control you know from work: rows in must equal rows accepted + quarantined +
duplicate. The source count comes from Python and the rest from SQL, so one bug cannot hide in both.

**Exercise:** In `fct_trade_versions.sql`, add `where trade_status <> 'TERMINATED'` at the end.
Run `lakehouse transform`. Which test catches it? Undo the change.

**Q: What if a correction also changes the currency?**
On the first day, only the last currency of that day counts. On a later day, the old amount leaves
its own currency and the new amount enters the other one. Yen and dollars are never added together.

**Q: Why was the date-range query faster?**
In our benchmark on synthetic data it took 34 ms, against 906 ms and 1,648 ms. The other two must
find the latest version of every trade each time. SCD Type 2 did that work once, during the build,
so the query is a simple filter. The cost is a longer build.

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
**Read:** `.github/workflows/ci.yml`, `dashboard/app.py`, `dashboard/views/time_travel.py`

Every push to `main` and every pull request runs the linter and all tests on Linux and Windows. The
Kafka tests run on Linux only, because GitHub offers Docker for them there. The dashboard only reads
Gold, so its figures match the reports.

**Exercise:** On a branch, break a rule on purpose, open a pull request, and watch CI fail.

**Q: What would you change for 100 times the data?**
Incremental models first, so only new days are processed. Then a warehouse or Spark, once one
machine is not enough. Bronze is already Parquet and the logic is in dbt, but DuckDB-specific SQL
such as `list_filter` and `try_cast` would need changes.

# Version 2: finding breaks live

Install the Kafka library once with `.venv\Scripts\python -m pip install -e ".[live]"`. The
exercises in parts 10, 12 and 13 need Docker. The other parts do not.

## 9. What a break is
**Read:** `src/lakehouse/live/simulate.py`

A bank often records one trade in two systems. The front office agrees the trade, and the back
office settles it. When the two do not say the same, that is a *break*, and somebody must find out
why before money moves.

The simulator plays both systems. Half of its trades are clean. The others carry a planted problem,
and it writes down which breaks must be found. It also plants near misses: small differences and
short delays that are allowed.

**Exercise:** In `SCENARIOS`, say for each name whether it should give a break, and which kind.

**Q: Why plant near misses?**
A detector that calls everything a break would find every planted one. Near misses prove that it
also knows when to stay quiet.

## 10. Kafka in one page
**Read:** `src/lakehouse/live/broker.py`: `TRADE_TOPIC`, `create_topics` and `Sender`

Kafka is a log: senders add messages at the end, and readers read on from any place. A *topic* is
one log, here one for each system. It is cut into *partitions*, here three. The *offset* is a
message's number in its partition. Topic, partition and offset together name one message for ever.

**Exercise:** Start Kafka and run `lakehouse live watch`. In a second window, run
`lakehouse live send`. About 80 seconds after it started, run `lakehouse live compare`. Which kinds
of break were found?

**Q: Why Kafka and not a table that both systems write to?**
The systems do not have to know the detector or wait for it. If it is off, the messages stay in the
log and it reads them later. A log can also be read again from the start, for example to test a new
rule.

**Q: Why use Kafka's time and not the senders' time?**
Two computers never have exactly the same clock. If one runs 20 seconds behind, its trades would
look late. Kafka stamps every message when it stores it, so there is only one clock.

**Q: Are messages always in order?**
Only within one partition. That is why the matching must not depend on which system is read first.

## 11. The matching rules
**Read:** `src/lakehouse/live/matcher.py`: `find_breaks`

There are five kinds of break: missing, late, mismatched, duplicate and conflicting duplicate. For
each new message, the breaks of that trade are worked out again from all its copies. Nothing is
patched. So the same messages always give the same breaks, in whatever order the two systems are
read.

Prices may differ by 0.01% and amounts by 0.01, because systems round differently.

**Exercise:** Set `price_tolerance` to `Decimal("0")` and run
`.venv\Scripts\python -m pytest tests/test_matcher.py`. Which tests fail, and why? Undo the change.

**Q: Why is `Decimal` used and not `float`?**
A `float` cannot store 0.1 exactly. Near the limit of a tolerance, that tiny error can decide
whether something is a break.

**Q: A system sends a trade twice, with different prices. Which one is right?**
The program cannot know. It keeps the first, shows both and leaves the break open for a person.

## 12. When is a trade missing?
**Read:** `src/lakehouse/live/consumer.py`: all 23 lines

This is the hardest question in the project. If we have not seen a trade, it may be missing, or we
may only be slow. So each round works in this order: take Kafka's time, look where the topics end
now, read up to there, and only then decide. Everything that arrived before that time has been read,
so slow reading can never look like a missing trade.

**Exercise:** While Kafka runs, stop `live watch` with Ctrl+C. Run `lakehouse live send`, wait 80
seconds, and start `live watch` again. Then run `lakehouse live compare`. Were any trades wrongly
called missing?

**Q: Why take the time before looking for the ends, and not after?**
A trade could arrive between the two steps. With the time taken last, that trade would be older than
our time but not read, and we could call it missing.

**Q: What happens to "missing" when the trade arrives after all?**
It becomes "late" and is resolved. It stays one break, with the moment it opened.

## 13. Surviving a crash
**Read:** `src/lakehouse/live/storage.py`: `transaction`, `_advance` and `add_copy`

The detector must remember three things: the trades, the breaks, and how far it has read. If it
saved the position first and then died, trades would be lost. If it saved the trades first, they
would be read again. So all three go into one SQLite *transaction*: saved together, or not at all.

**Exercise:** While trades are being sent, close the `live watch` window with the X. Start it again,
and compare at the end.

**Q: Why is the position in SQLite and not in Kafka, where it is usually kept?**
Two separate places cannot be saved in one step. A crash between them would leave them different.

**Q: Is this "exactly once"?**
The result is. A message can still be read twice, if we die before saving. But nothing from the
first time was kept, and the same offset replaces itself, so it is counted once.

**Q: Why SQLite here and DuckDB for the daily part?**
Here the dashboard must read while the detector writes, many small times a minute. SQLite does that.
DuckDB is made for large sums over many rows, by one program at a time.

## 14. Proving it
**Read:** `tests/test_storage.py`, then `test_killing_the_consumer_many_times_changes_nothing` in
`tests/test_kafka.py`

It is easy to say that a program survives crashes. The test kills it by force while messages flow,
often in the middle of a save, and compares the breaks with those from a run without crashes. In our
measurement it was killed 37 times, 21 of them while saving. Nothing was lost or counted twice, and
it was typically back in 1.4 seconds.

**Exercise:** In `SqliteStore.transaction`, change `ROLLBACK` to `COMMIT`. Run
`.venv\Scripts\python -m pytest tests/test_storage.py`. Which test catches it? Undo the change.

**Q: What is not proven?**
A power cut, because the test stops the program and not the computer. Also Kafka being away for more
than two minutes while trades are sent, and more than one detector at the same time.

## 15. Showing it online without Kafka
**Read:** `src/lakehouse/live/recording.py`, `dashboard/views/live_breaks.py`

The free online host cannot run Kafka. So a short real run was recorded, with Kafka's time stamps,
in `dashboard/recording.json`. The page sends those messages through the same matching rules, and
says that it is a recording. On a computer where the detector has run, the page shows its real
results.

**Exercise:** Open the Live breaks page online. Pick one mismatched trade and say aloud what each
system reported and who would need to look at it.

**Q: Is the online page fake?**
The breaks are worked out by the real rules from real Kafka messages. The trades are synthetic, and
the moment is recorded. The page says both.

**Q: What would you change for a real bank?**
Several detectors that share the partitions, three Kafka brokers so that one can fail, alerts, a
login, and a person's name and comment on every resolved break.

# The two-minute demo

Open the [live app](https://sumanth-trade-lakehouse.streamlit.app) before you start.

| Time | Show | Say |
|---|---|---|
| 0:00 | Overview, the timeline | "Trade reports change after they are sent. I keep every version, so I can say what we knew on any day." |
| 0:20 | Overview, the steps from "Reported then" to "Known now" | "The total for 5 January fell. This shows how much came from mistakes and how much from trades that ended." |
| 0:40 | Time travel, move the day | "I move back to 8 January, and every figure is what we knew that evening. A test rebuilds the database without the later files, and the answers are the same." |
| 1:00 | Data quality | "Every row is accepted, set aside with a reason, or a duplicate. If one goes missing, the build fails. On real public files this check found 128 lost rows." |
| 1:20 | Live breaks, one mismatched trade | "The second part compares two systems as trades arrive, through Kafka. Here they disagree about one trade." |
| 1:40 | How it works, the recovery card | "I killed the detector 37 times, 21 of them while it was saving. Nothing was lost, because trades and position are saved together." |
| 1:55 | Stop | "It runs on one laptop with free tools. For more data I would start with incremental models." |
