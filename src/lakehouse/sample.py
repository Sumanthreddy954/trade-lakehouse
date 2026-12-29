"""Synthetic trades in the public file layout, with defects planted on purpose.

Every number here is random. The planted defects are written to truth.json so the tests
can check that the pipeline finds exactly those, no more and no fewer.
"""

import csv
import io
import json
import random
import zipfile
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

from lakehouse import ingest
from lakehouse.config import OPTIONAL_COLUMNS, REQUIRED_COLUMNS, Paths

COLUMNS = REQUIRED_COLUMNS + OPTIONAL_COLUMNS
START = date(2026, 1, 5)
BAD_ROW_REASONS = (
    "missing_dissemination_id", "unknown_action_type", "invalid_event_timestamp",
    "missing_original_id", "invalid_notional", "missing_currency",
    "expiration_before_effective", "execution_after_report_date",
)
UNKNOWN_AMOUNT = "99,999,999,999,999,999,999.99999"  # the official code for "not available"
PRODUCTS = {
    "RATES": ("IR", ["InterestRate:IRSwap:FixedFloat", "InterestRate:IRSwap:OIS",
                     "InterestRate:FRA"], ["USD", "EUR", "GBP", "INR"]),
    "FOREX": ("FX", ["ForeignExchange:Forward", "ForeignExchange:NDF",
                     "ForeignExchange:VanillaOption"], ["USD", "EUR", "INR", "JPY"]),
    "COMMODITIES": ("CO", ["Commodity:Energy:Oil:Swap", "Commodity:Metals:Precious:Forward"],
                    ["USD", "EUR"]),
}


def business_days(count: int) -> list[date]:
    days, day = [], START
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


class Generator:
    def __init__(self, seed: int):
        self.rng = random.Random(seed)
        self.next_id = 7_000_000_000_000_000_000
        self.truth: Counter = Counter()
        self.cases: Counter = Counter()
        # Trades whose story goes on the next day: asset -> kind -> last message.
        self.unfinished: dict[str, dict[str, dict]] = {}

    def _id(self) -> str:
        self.next_id += self.rng.randint(1, 900)
        return str(self.next_id)

    def _stamp(self, day: date) -> str:
        moment = datetime(day.year, day.month, day.day) + timedelta(
            seconds=self.rng.randint(0, 86_399)
        )
        return moment.strftime("%Y-%m-%dT%H:%M:%SZ")

    def _notional(self) -> str:
        millions = self.rng.choice([1, 5, 10, 25, 50, 100])
        value = millions * 1_000_000 + 1000 * self.rng.randint(0, 999)
        # Very large trades are published capped, shown with a trailing plus sign.
        return f"{value:,}+" if value > 100_500_000 else f"{value:,}"

    def new_trade(self, asset: str, day: date) -> dict:
        code, products, currencies = PRODUCTS[asset]
        product = self.rng.choice(products)
        stamp = self._stamp(day)
        effective = day + timedelta(days=2)
        row = dict.fromkeys(COLUMNS, "")
        row.update({
            "Dissemination Identifier": self._id(),
            "Action type": "NEWT", "Event type": "TRAD",
            "Event timestamp": stamp, "Execution Timestamp": stamp,
            "Asset Class": code, "Product name": product,
            "Cleared": self.rng.choice(["Y", "N"]),
            "Effective Date": effective.isoformat(),
            "Expiration Date": (
                effective + timedelta(days=self.rng.choice([30, 90, 365, 1825, 3650]))
            ).isoformat(),
            "Notional amount-Leg 1": self._notional(),
            "Notional currency-Leg 1": self.rng.choice(currencies),
            "UPI FISN": "SYNTHETIC",
        })
        return row

    def follow_up(self, previous: dict, day: date) -> dict:
        action = self.rng.choices(["CORR", "MODI", "TERM", "EROR"], [4, 3, 2, 1])[0]
        row = self._update(previous, day, action)
        if action in ("CORR", "MODI"):
            row["Notional amount-Leg 1"] = self._notional()
        return row

    def _update(self, previous: dict, day: date, action: str) -> dict:
        row = dict(previous)
        row.update({
            "Dissemination Identifier": self._id(),
            "Original Dissemination Identifier": previous["Dissemination Identifier"],
            "Action type": action,
            "Event type": {"MODI": "TRAD", "TERM": "ETRM"}.get(action, ""),
            "Event timestamp": self._stamp(day),
        })
        return row

    def real_world_cases(self, asset: str, day: date) -> list[dict]:
        """Valid but surprising rows, copied in shape from the public files."""
        # An update that names itself as its original, then a correction of that update.
        itself = self.new_trade(asset, day)
        itself.update({
            "Original Dissemination Identifier": itself["Dissemination Identifier"],
            "Action type": "MODI",
        })
        # A trade revived and then closed on one day. The closing message carries an event
        # time from years ago, and a notional of zero because nothing is left.
        opened = self.new_trade(asset, day)
        revived = self._update(opened, day, "REVI")
        closed = self._update(opened, day, "TERM")
        closed.update({"Event timestamp": "2024-03-01T08:00:00Z", "Notional amount-Leg 1": "0"})
        # A trade that ended, and a change that arrives after it. The trade stays ended.
        ended = self.new_trade(asset, day)
        end = self._update(ended, day, "TERM")
        # A currency corrected on the first day. The first amount was never in that currency.
        mistyped = self.new_trade(asset, day)
        self.cases.update(names_itself=1, closed_with_old_event_time=1, changed_after_ending=1,
                          currency_corrected_same_day=1)
        return [itself, self._update(itself, day, "CORR"), opened, revived, closed,
                ended, end, self._update(ended, day, "MODI"),
                mistyped, self._other_currency(asset, mistyped, day),
                *self._stories_over_days(asset, day)]

    def _other_currency(self, asset: str, previous: dict, day: date) -> dict:
        row = self._update(previous, day, "CORR")
        others = [c for c in PRODUCTS[asset][2] if c != previous["Notional currency-Leg 1"]]
        row.update({"Notional currency-Leg 1": self.rng.choice(others),
                    "Notional amount-Leg 1": self._notional()})
        return row

    def _stories_over_days(self, asset: str, day: date) -> list[dict]:
        """What happens on a later day: a currency is corrected, an unknown amount becomes known, a
        trade ends with an unknown amount, and a trade ends by mistake and is brought back."""
        before = self.unfinished.get(asset, {})
        now = {kind: self.new_trade(asset, day) for kind in ("moves", "ends", "unknown", "closes")}
        now["unknown"].update({"Notional amount-Leg 1": UNKNOWN_AMOUNT,
                               "Notional currency-Leg 1": "USD"})
        rows = list(now.values())
        if "moves" in before:
            rows.append(self._other_currency(asset, before["moves"], day))
            self.cases["currency_corrected_later"] += 1
            now["revives"] = self._update(before["ends"], day, "TERM")
            known = self._update(before["unknown"], day, "MODI")
            known["Notional amount-Leg 1"] = self._notional()
            closed = self._update(before["closes"], day, "TERM")
            closed.update({"Notional amount-Leg 1": UNKNOWN_AMOUNT, "Notional currency-Leg 1": ""})
            rows += [now["revives"], known, closed]
            self.cases.update(unknown_amount_became_known=1, ended_with_unknown_amount=1)
        if "revives" in before:
            rows.append(self._update(before["revives"], day, "REVI"))
            self.cases["ended_then_brought_back"] += 1
        self.unfinished[asset] = now
        return rows

    def broken(self, asset: str, day: date) -> dict:
        row = self.new_trade(asset, day)
        # Take the reasons in turn, so every sample contains every kind of bad row.
        reason = BAD_ROW_REASONS[self.truth.total() % len(BAD_ROW_REASONS)]
        row.update({
            "missing_dissemination_id": {"Dissemination Identifier": ""},
            "unknown_action_type": {"Action type": "XXXX"},
            "invalid_event_timestamp": {"Event timestamp": "not-a-time"},
            "missing_original_id": {"Action type": "CORR"},
            "invalid_notional": {"Notional amount-Leg 1": "-5,000,000"},
            "missing_currency": {"Notional currency-Leg 1": ""},
            "expiration_before_effective": {"Expiration Date": "2020-01-01"},
            "execution_after_report_date": {"Execution Timestamp": "2030-01-01T00:00:00Z"},
        }[reason])
        self.truth[reason] += 1
        return row


def _remove_older_samples(paths: Paths, written: list[Path]) -> None:
    """Keep only files made just now, and their Bronze copies. Comparing the content catches every
    change of the code. A version number did not: somebody has to remember to raise it."""
    for path in set(paths.landing.glob("*.zip")) - set(written):
        path.unlink()
    current = {ingest.bronze_name(path) for path in written}
    for path in paths.bronze.glob("*/*/*.parquet"):
        if path.name not in current:
            path.unlink()


def generate(paths: Paths, days: int = 10, trades_per_day: int = 400, seed: int = 42) -> dict:
    """Write one zip per asset class per business day. Same arguments, same bytes."""
    if paths.base.name == "real":
        raise ValueError("the real data folder must never be replaced by a sample")
    written = []
    paths.landing.mkdir(parents=True, exist_ok=True)
    gen = Generator(seed)
    rng = gen.rng
    open_trades: dict[str, list[dict]] = {asset: [] for asset in PRODUCTS}
    total = duplicates = 0

    for day in business_days(days):
        for asset, live in open_trades.items():
            rows = []
            # 12% of live trades get an update from an earlier day, some of them repeatedly.
            for index in sorted(rng.sample(range(len(live)), len(live) * 12 // 100), reverse=True):
                update = gen.follow_up(live[index], day)
                rows.append(update)
                if update["Action type"] in ("TERM", "EROR"):
                    live.pop(index)
                else:
                    live[index] = update
            volume = round(trades_per_day * rng.uniform(0.7, 1.3))
            new = [gen.new_trade(asset, day) for _ in range(volume)]
            rows += new
            live += new
            rows += [gen.broken(asset, day) for _ in range(max(1, trades_per_day // 50))]
            rows += gen.real_world_cases(asset, day)
            copies = rng.sample(new, max(1, trades_per_day // 100))
            rows += [dict(c) for c in copies]
            duplicates += len(copies)
            rng.shuffle(rows)
            total += len(rows)

            text = io.StringIO(newline="")
            writer = csv.DictWriter(text, COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
            stem = f"CFTC_CUMULATIVE_{asset}_{day:%Y_%m_%d}"
            # Fixed timestamp: otherwise the zip's hash would change on every run.
            info = zipfile.ZipInfo(f"{stem}.csv", date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3  # Otherwise Windows and Linux write different bytes.
            with zipfile.ZipFile(paths.landing / f"{stem}.zip", "w") as archive:
                archive.writestr(info, text.getvalue())
            written.append(paths.landing / f"{stem}.zip")
    _remove_older_samples(paths, written)

    truth = {
        "settings": {"days": days, "trades_per_day": trades_per_day, "seed": seed},
        "rows": total,
        "duplicates": duplicates,
        "quarantined": dict(sorted(gen.truth.items())),
        "real_world_cases": dict(gen.cases),
    }
    (paths.base / "truth.json").write_text(json.dumps(truth, indent=2))
    return truth
