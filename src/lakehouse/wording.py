"""Numbers and sentences for the dashboard. No Streamlit here, so every case can be tested."""

from decimal import Decimal

from lakehouse.live import matcher
from lakehouse.live.matcher import Break, Copy

MINUS = "\u2212"
SYSTEM = {"front_office": "Front office", "back_office": "Back office"}


def short(number) -> str:
    """Three digits and a unit: 3200498000 is 3.20B. The exact value belongs next to it."""
    number = Decimal(number)
    size, unit = abs(number), ""
    for next_unit in ("K", "M", "B", "T"):
        if size < Decimal("999.5"):  # 999.5 would be shown as 1000
            break
        size, unit = size / 1000, next_unit
    digits = 0 if not unit or size >= Decimal("99.95") else 1 if size >= Decimal("9.995") else 2
    return f"{MINUS if number < 0 else ''}{size:,.{digits}f}{unit}"


def signed(number) -> str:
    return ("+" if number > 0 else "") + short(number)


def exact(number, currency: str = "") -> str:
    number = Decimal(number)
    digits = 0 if number == number.to_integral_value() else 2
    return f"{MINUS if number < 0 else ''}{abs(number):,.{digits}f} {currency}".strip()


def _moved(amount) -> str:
    return f"{'raised' if amount > 0 else 'lowered'} the total by"


def explain(corrections, errors, ended, lifecycle) -> str:
    """Why the total moved. Corrections and errors can pull in opposite directions, so together
    they are a net figure, not the size of all mistakes."""
    parts = []
    if corrections:
        parts.append(f"corrections {'added' if corrections > 0 else 'took away'} "
                     f"{short(abs(corrections))}")
    if errors:
        parts.append(f"trades reported in error {'added' if errors > 0 else 'took away'} "
                     f"{short(abs(errors))}")
    mistakes = corrections + errors
    if len(parts) == 2 and mistakes:
        first = f"**Mistakes {_moved(mistakes)} a net {short(abs(mistakes))}**: {parts[0]} and " \
                f"{parts[1]}."
    elif len(parts) == 2:
        first = f"**Mistakes cancelled each other out**: {parts[0]} and {parts[1]}."
    elif parts:
        cause = "Corrections" if corrections else "Trades reported in error"
        first = f"**{cause} {_moved(mistakes)} {short(abs(mistakes))}.**"
    else:
        first = "**Corrections and errors did not change the total.**"
    normal = [f"{cause} {_moved(change)} {short(abs(change))}." for cause, change in (
        ("Trades that ended", ended), ("Real changes to the trades", lifecycle)) if change]
    normal.append(("Ended trades and real changes did not move it.", "That is normal and not a "
                   "mistake.", "Both are normal and not mistakes.")[len(normal)])
    return " ".join([first, *normal])


def brief(corrections, errors, ended, lifecycle) -> str:
    """The same as explain, in one short sentence."""
    def moved(amount):
        return f"{'raised' if amount > 0 else 'lowered'} it by"

    mistakes = corrections + errors
    if not (corrections or errors or ended or lifecycle):
        return "The total has not changed since."
    if corrections and errors:
        first = (f"Mistakes {moved(mistakes)} a net {short(abs(mistakes))}" if mistakes
                 else "Mistakes cancelled each other out")
    elif mistakes:
        cause = "Corrections" if corrections else "Trades reported in error"
        first = f"{cause} {moved(mistakes)} {short(abs(mistakes))}"
    else:
        first = "Mistakes did not change it"
    if not ended and mistakes and lifecycle and (mistakes > 0) == (lifecycle > 0):
        return f"{first}; the rest really changed."
    return "; ".join([first] + [f"{cause} {moved(change)} {short(abs(change))}" for cause, change in
                                (("ended trades", ended), ("real changes", lifecycle)) if change]
                     ) + "."


def left_out(then: int, now: int, now_label: str) -> str:
    """A total must say how many trades it does not contain."""
    parts = [f"{count:,} trade{'' if count == 1 else 's'} in {name}"
             for count, name in ((then, "Reported then"), (now, now_label)) if count]
    return f"Left out because the amount is unknown: {', '.join(parts)}." if parts else ""


def duration(milliseconds: int) -> str:
    seconds = max(0, milliseconds) // 1000
    if seconds < 60:
        return f"{seconds} s"
    if seconds < 3600:
        return f"{seconds // 60} min {seconds % 60} s"
    return f"{seconds // 3600} h {seconds % 3600 // 60} min"


def amount(text: str) -> str:
    """An amount from a message, written out in full. A system may send 1E+6."""
    return f"{Decimal(text):,f}"


def _value(field: str, value: str) -> str:
    if field == "notional":
        return amount(value)
    return value.capitalize() if field == "direction" else value


def two_sides(found: Break, copies: list[Copy]) -> list[tuple[str, str, str, str]]:
    """What an open break looks like: label and value on the left, label and value on the right."""
    if found.kind == matcher.MISSING:
        sent = min(copies, key=lambda c: c.arrived_at)
        sides = {
            sent.system: (f"{SYSTEM[sent.system]}: notional",
                          f"{_value('notional', str(sent.trade.notional))} {sent.trade.currency}"),
            found.system: (SYSTEM[found.system], "Nothing received"),
        }
        return [(*sides["front_office"], *sides["back_office"])]
    rows = []
    for field, values in found.details.items():
        name = field.replace("_", " ")
        if found.kind == matcher.CONFLICTING_DUPLICATE:
            who = SYSTEM[found.system]
            later = ", ".join(_value(field, v) for v in values["later"])
            rows.append((f"{who}: first {name}", _value(field, values["first"]),
                         f"{who}: later {name}", later))
        else:
            rows.append((f"Front office: {name}", _value(field, values["front_office"]),
                         f"Back office: {name}", _value(field, values["back_office"])))
    return rows


def resolution(found: Break) -> str:
    who = SYSTEM[found.system]
    if found.kind == matcher.LATE:
        return f"{who} sent it {duration(found.details['late_by_ms'])} after the limit"
    extra = found.details["extra_copies"]
    return f"{extra} extra {'copy' if extra == 1 else 'copies'} from the {who.lower()} ignored"
