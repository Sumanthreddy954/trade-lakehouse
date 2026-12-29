"""Command line: lakehouse demo | sample | ingest | transform | run | as-of | benchmark | live"""

import argparse
import logging
import subprocess
import sys
from datetime import date

from lakehouse import benchmark, ingest, report, sample, transform
from lakehouse.config import SOURCES, Paths


def _print_summary(paths: Paths) -> None:
    print("\nReconciliation")
    for name, value in report.summary(paths).items():
        print(f"  {name:<12}{value:>12,}")


def _run(paths: Paths) -> None:
    ingest.ingest_all(paths)
    transform.run_dbt(paths)
    _print_summary(paths)


def _add_live(commands) -> None:
    live = commands.add_parser("live", help="find breaks between two systems as trades arrive")
    actions = live.add_subparsers(dest="action", required=True)
    watch = actions.add_parser("watch", help="read both systems from Kafka and find breaks")
    send = actions.add_parser("send", help="send made-up trades with planted breaks")
    actions.add_parser("compare", help="check the breaks found against the planted ones")
    record = actions.add_parser("record", help="make the recording for the online page")
    for command in (watch, send, record):
        command.add_argument("--server", default="127.0.0.1:9092")
    for command in (watch, send):
        command.add_argument("--time-limit", type=float, default=30, help="seconds")
    send.add_argument("--trades", type=int, default=200)
    send.add_argument("--gap-ms", type=int, default=100, help="time between two trades")
    send.add_argument("--only", choices=("front_office", "back_office"),
                      help="act as if the other system is down")


def _run_live(args: argparse.Namespace) -> None:
    from lakehouse.live import commands  # here, because the rest must work without Kafka

    if args.action == "watch":
        commands.run_watch(args.server, round(args.time_limit * 1000))
    elif args.action == "send":
        commands.run_send(args.server, args.trades, args.gap_ms, round(args.time_limit * 1000),
                          args.only)
    elif args.action == "record":
        commands.run_record(args.server)
    else:
        commands.run_compare()


def main() -> None:
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, text in {
        "demo": "make sample data, then run everything",
        "sample": "write synthetic files to the sample landing folder",
        "ingest": "load new landing files into Bronze",
        "transform": "build and test Silver and Gold with dbt",
        "run": "ingest, then transform",
        "as-of": "show the trades as we knew them on a date",
        "benchmark": "time three ways of asking an as-of question",
    }.items():
        command = commands.add_parser(name, help=text)
        if name not in ("demo", "sample"):
            command.add_argument("--source", choices=SOURCES, default="sample")
        if name in ("demo", "sample"):
            command.add_argument("--days", type=int, default=10)
            command.add_argument("--trades-per-day", type=int, default=400)
        if name == "as-of":
            command.add_argument("date", type=date.fromisoformat, help="YYYY-MM-DD")
    _add_live(commands)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if args.command == "live":
        _run_live(args)
        return
    paths = Paths.for_source(getattr(args, "source", "sample"))

    try:
        if args.command in ("demo", "sample"):
            truth = sample.generate(paths, args.days, args.trades_per_day)
            print(f"Wrote {truth['rows']:,} synthetic rows to {paths.landing}")
        if args.command == "ingest":
            ingest.ingest_all(paths)
        elif args.command == "transform":
            transform.run_dbt(paths)
        elif args.command in ("demo", "run"):
            _run(paths)
        elif args.command == "as-of":
            print(f"Active trades as known at the end of {args.date}")
            for asset, currency, trades, notional, unknown in report.as_of(paths, args.date):
                print(f"  {asset:<12}{currency or '-':<5}{trades:>8,}{notional:>24,.0f}"
                      + (f"  ({unknown:,} with an unknown amount left out)" if unknown else ""))
        elif args.command == "benchmark":
            rows, timings = benchmark.benchmark(paths)
            print(f"{rows:,} trade versions, median of 15 runs")
            for name, ms in timings.items():
                print(f"  {name:<22}{ms:>9.1f} ms")
    except (ingest.IngestError, FileNotFoundError) as exc:
        sys.exit(f"ERROR {exc}")
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.returncode)
