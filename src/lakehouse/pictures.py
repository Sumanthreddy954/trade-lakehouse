"""Pictures for the dashboard, drawn as SVG text. No Streamlit here, so they can be tested.

Colours are only names, such as var(--acc). dashboard/style.css gives each name a light and a dark
value, so every picture changes with the theme. Pictures with text come twice: "wide" for a laptop
and "narrow" for a phone, and the style sheet shows one of them.
"""

from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from html import escape

from lakehouse.report import ThenAndNow, Version
from lakehouse.wording import exact, short, signed

ACTIONS = {
    "NEWT": "First reported", "MODI": "Changed", "TERM": "Ended early", "CORR": "Corrected",
    "EROR": "Reported in error", "REVI": "Brought back", "PRTO": "Moved here",
}
MISTAKES = ("CORR", "EROR")
# Messages about a trade that is already over. They change nothing in any total.
LATE = {"MODI": "Late change", "CORR": "Late correction"}


class Html(str):
    """Text that is already HTML. Everything else is escaped."""


def event(version: Version) -> str:
    name = ACTIONS.get(version.action, version.action)
    return name if version.status == "ACTIVE" else LATE.get(version.action, name)


def _unknown(version: Version) -> bool:
    """An ended trade counts as zero, whatever its last message says."""
    return version.unknown and version.status == "ACTIVE"


def _amount(version: Version) -> str:
    return "Unknown" if _unknown(version) else short(version.amount)


def amount_in_full(version: Version) -> str:
    return "Unknown" if _unknown(version) else exact(version.amount, version.currency or "")


def _day(value: date) -> str:
    return f"{value.day} {value:%B}"


def _text(x, y, size, fill, content, bold=False, anchor="") -> str:
    weight = ' font-weight="700"' if bold else ""
    end = f' text-anchor="{anchor}"' if anchor else ""
    return (f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}"{weight}{end}>'
            f"{escape(str(content))}</text>")


def _svg(kind: str, width: float, height: float, label: str, parts: list[str]) -> str:
    return (f'<svg class="{kind}" viewBox="0 0 {width:g} {height:g}" role="img" '
            f'aria-label="{escape(label)}">{"".join(parts)}</svg>')


def _shown(versions: list[Version], last: date) -> list[tuple[Version, date]]:
    """Each version with the last day it was in force. One replaced on the day it arrived was never
    the answer at the end of any day, so it is left out."""
    ends = [v.known_from - timedelta(days=1) for v in versions[1:]] + [last]
    return [(v, end) for v, end in zip(versions, ends, strict=True) if end >= v.known_from]


def timeline(versions: list[Version], last: date, asked: date, width: int = 620) -> str:
    """One trade over time: a block for each version, and a marker on the day you ask about.
    width is the space it gets on a laptop. More space means longer blocks, not larger text."""
    shown = _shown(versions, last)
    answer = next(v for v, end in shown if v.known_from <= asked <= end)
    question = f"You ask: what did we know on {_day(asked)}?"
    label = (f"One trade, {len(shown)} version{'' if len(shown) == 1 else 's'}. "
             f"On {_day(asked)} the answer was "
             f"{'unknown' if _unknown(answer) else _amount(answer)}.")

    def look(version):
        kind, fill, ink = "version", "var(--seg)", "var(--segi)"
        if version is answer:
            kind, fill, ink = "asked", "var(--hot)", "var(--hink)"
        elif version.action in MISTAKES:
            fill, ink = "var(--fix)", "var(--hink)"
        text = "First reported" if version is versions[0] else event(version)
        return kind, fill, ink, _amount(version), text

    def tip(version):
        *_, amount, text = look(version)
        return f"<title>{escape(f'{text}, from {_day(version.known_from)}: {amount}')}</title>"

    # Laptop: left to right, each day equally wide.
    first = versions[0].known_from
    unit = (width - 40) / ((last - first).days + 1)

    def across(day):
        return 20 + unit * (day - first).days

    wide = [_text(20, 24, 14, "var(--hm)", question),
            _text(20, 62, 32, "var(--hi)", _amount(answer), bold=True),
            _text(20 + 19 * len(_amount(answer)) + 16, 62, 15, "var(--hm)",
                  "for this one trade")]
    marker = across(asked) + unit / 2
    clear = True  # may the marker's line cross the block without touching its text?
    ticks_end = 0.0
    end_label = f"{last.day} {last:%b}"
    ticks_limit = width - 24 - 7.5 * len(end_label) - 8 if last > first else width
    for version, end in shown:
        kind, fill, ink, amount, text = look(version)
        x = across(version.known_from)
        length = across(end) + unit - x - 4
        wide.append(f'<g>{tip(version)}<rect class="{kind}" x="{x:.1f}" y="112" '
                    f'width="{max(length, 2):.1f}" height="74" rx="8" fill="{fill}"/>')
        amount_size, text_size = 11 * len(amount) + 14, 5.7 * len(text) + 10
        room = [size for size in (amount_size, text_size) if max(size, amount_size) <= length]
        if amount_size in room:
            wide.append(_text(x + 9, 144, 19, ink, amount, bold=True))
        if text_size in room:
            wide.append(_text(x + 9, 167, 12.5, ink, text))
        wide.append("</g>")
        if kind == "asked" and room:
            clear = marker > x + max(room)
        days = str(version.known_from.day)
        if version is shown[0][0] or version.known_from.day == 1:
            days = f"{version.known_from.day} {version.known_from:%b}"
        if x >= ticks_end and x + 7.5 * len(days) <= ticks_limit:
            wide.append(_text(x, 208, 13, "var(--hm)", days))
            ticks_end = x + 7.5 * len(days) + 8
    if last > first:
        wide.append(_text(width - 24, 208, 13, "var(--hm)", end_label, anchor="end"))
    wide += [f'<path d="M{marker:.1f} 78V{194 if clear else 112}" stroke="var(--mark)" '
             'stroke-width="2"/>',
             f'<circle cx="{marker:.1f}" cy="78" r="6" fill="var(--mark)"/>']

    # Phone: top to bottom, one row for each version, so the text can be large.
    narrow = [_text(0, 16, 14.5, "var(--hm)", question),
              _text(0, 54, 32, "var(--hi)", _amount(answer), bold=True),
              _text(19 * len(_amount(answer)) + 12, 54, 14.5, "var(--hm)",
                    "for this one trade")]
    y = 74.0
    for version, end in shown:
        kind, fill, ink, amount, text = look(version)
        days = (end - version.known_from).days + 1
        height = 44 + 5 * min(days - 1, 8)
        narrow += [f'<g>{tip(version)}<rect class="{kind}" x="62" y="{y:.1f}" width="245" '
                   f'height="{height}" rx="8" fill="{fill}"/>',
                   _text(74, y + 28, 18, ink, amount, bold=True),
                   _text(296, y + 28, 14.5, ink, text, anchor="end"), "</g>",
                   _text(0, y + 28, 14.5, "var(--hm)",
                         f"{version.known_from.day} {version.known_from:%b}")]
        if kind == "asked":
            at = y + height * ((asked - version.known_from).days + 0.5) / days
            narrow += [f'<path d="M56 {at:.1f}H66" stroke="var(--mark)" stroke-width="2"/>',
                       f'<circle cx="55" cy="{at:.1f}" r="5" fill="var(--mark)"/>']
        y += height + 4
    return (_svg("wide", width, 214, label, wide) + _svg("narrow", 307, y, label, narrow))


def bridge(figures: ThenAndNow, currency: str, now_label: str) -> str:
    """From the reported figure to the known one. Each step starts where the one before ended."""
    after_corrections = figures.original + figures.corrections
    after_errors = after_corrections + figures.errors
    after_ended = after_errors + figures.ended
    steps = [
        ("Reported then", "grey", Decimal(0), figures.original, short(figures.original)),
        ("Corrections", "amb", figures.original, figures.corrections, signed(figures.corrections)),
        ("Errors", "amb", after_corrections, figures.errors, signed(figures.errors)),
        ("Ended", "grey", after_errors, figures.ended, signed(figures.ended)),
        ("Real changes", "grey", after_ended, figures.lifecycle, signed(figures.lifecycle)),
        (now_label, "acc", Decimal(0), figures.current, short(figures.current)),
    ]
    edges = [edge for _, _, start, size, _ in steps for edge in (start, start + size)]
    lowest = min(edges)  # zero, unless errors took away more than was first reported
    span = max(edges) - lowest or 1
    rows = []
    for name, color, start, size, text in steps:
        left = float((min(start, start + size) - lowest) / span * 100)
        width = float(abs(size) / span * 100)
        if size:
            width = max(width, 0.4)  # a tiny change must still be seen
        rows.append(
            f'<div class="step" title="Exactly {escape(exact(size, currency))}">'
            f"<span>{escape(name)}</span>"
            f'<svg height="22" aria-hidden="true"><rect x="{left:.3f}%" width="{width:.3f}%" '
            f'height="22" rx="4" fill="var(--{color})"/></svg><b>{text}</b></div>')
    label = "; ".join(f"{step[0]} {step[4]} {currency}" for step in steps)
    return f'<div class="bridge" role="img" aria-label="{escape(label)}">{"".join(rows)}</div>'


def blocks(total: int, marked: int, label: str, columns: int = 13) -> str:
    step = 100 / columns
    parts = [f'<rect x="{i % columns * step:.2f}%" y="{i // columns * 26}" width="{step - 1:.2f}%" '
             f'height="20" rx="4" fill="var(--{"acc" if i < marked else "grey"})"/>'
             for i in range(total)]
    height = -(-total // columns) * 26 - 6
    return (f'<svg class="blocks" height="{height}" role="img" aria-label="{escape(label)}">'
            f'{"".join(parts)}</svg>')


def split_bar(parts: list[tuple[str, int, str]]) -> str:
    """One bar cut into its parts. Each part is as wide as its share of the total."""
    parts = [part for part in parts if part[1]]
    total = sum(count for _, count, _ in parts) or 1
    x, drawn = 0.0, []
    for name, count, color in parts:
        width = count / total * 100
        drawn.append(f'<rect x="{x:.4f}%" width="{width:.4f}%" height="36" fill="var(--{color})">'
                     f"<title>{count:,} {escape(name.lower())}</title></rect>")
        x += width
    label = ", ".join(f"{count:,} {name.lower()}" for name, count, _ in parts)
    return (f'<svg class="split" height="36" role="img" aria-label="{escape(label)}">'
            f'{"".join(drawn)}</svg>')


def key(parts: list[tuple[str, str]]) -> str:
    return '<p class="key">' + "".join(
        f'<span><i style="background:var(--{color})"></i>{escape(text)}</span>'
        for text, color in parts) + "</p>"


def tag(text: str, tone: str) -> Html:
    """tone is amb, red or calm. The words say it too, so it never depends on colour."""
    return Html(f'<span class="tag {tone}">{escape(text)}</span>')


def two_answers(sides: list[tuple[str, str, str, str]], tag_html: str) -> str:
    """What each system says about one trade, next to each other."""
    return "".join(
        f'<div class="answers"><div><span>{escape(left)}</span><b>{escape(left_value)}</b></div>'
        f"{tag_html}"
        f"<div><span>{escape(right)}</span><b>{escape(right_value)}</b></div></div>"
        for left, left_value, right, right_value in sides)


def table(headers: list[str], rows: list, numeric: set[str], label: str, whole=False) -> str:
    """Numbers stand on the right, with their headers. A long table scrolls in its own box, unless
    the reader asked for the whole of it."""
    def align(name):
        return ' class="num"' if name in numeric else ""

    def cell(name, value):
        text = value if isinstance(value, Html) else escape(str(value))
        return f"<td{align(name)}>{text}</td>"

    head = "".join(f'<th scope="col"{align(h)}>{escape(h)}</th>' for h in headers)
    body = "".join("<tr>" + "".join(map(cell, headers, row)) + "</tr>" for row in rows)
    long = " long" if len(rows) > 12 and not whole else ""
    return (f'<div class="scroll{long}" role="region" tabindex="0" aria-label="{escape(label)}">'
            f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>")


@dataclass(frozen=True)
class Node:
    title: str
    detail: str  # a line break starts a new line
    tool: str
    wide: tuple[float, float]  # column and row on a laptop
    narrow: tuple[float, float]  # column (0 or 1, or 0.5 for the middle) and row on a phone


def flow(nodes: list[Node], edges: list[tuple[int, int]], label: str, band: str = "") -> str:
    """Boxes and arrows. band is a line above them, for what starts every step."""

    def draw(kind, place, width, box, gap):
        top = 58 if band else 0
        (w, h), (gx, gy) = box, gap
        at = [(place(n)[0] * (w + gx), top + place(n)[1] * (h + gy)) for n in nodes]
        height = max(y for _, y in at) + h + 1
        parts = []
        if band:
            parts += [f'<rect x="1" y="1" width="{width - 2}" height="34" rx="8" fill="none" '
                      'stroke="var(--mut)" stroke-dasharray="5 4"/>',
                      _text(width / 2, 23, 14, "var(--ink)", band, anchor="middle"),
                      _arrow(at[0][0] + w / 2, 35, at[0][0] + w / 2, top, True)]
        for a, b in edges:
            (ax, ay), (bx, by) = at[a], at[b]
            if ay == by or (kind == "wide flow" and ax != bx):
                parts.append(_arrow(ax + w, ay + h / 2, bx, by + h / 2, False))
            else:
                parts.append(_arrow(ax + w / 2, ay + h, bx + w / 2, by, True))
        for node, (x, y) in zip(nodes, at, strict=True):
            lines = node.detail.split("\n")
            parts += [f'<rect class="node" x="{x + 1:.1f}" y="{y:.1f}" width="{w - 2:.1f}" '
                      f'height="{h}" rx="10" fill="var(--soft)" stroke="var(--line)"/>',
                      _text(x + 12, y + 26, 15.5, "var(--ink)", node.title, bold=True)]
            parts += [_text(x + 12, y + 47 + 18 * i, 13.5, "var(--mut)", line)
                      for i, line in enumerate(lines)]
            parts.append(_text(x + 12, y + h - 13, 13.5, "var(--acc)", node.tool, bold=True))
        return _svg(kind, width, height, label, parts)

    columns = max(n.wide[0] for n in nodes) + 1
    box = (1088 - (columns - 1) * 44) / columns
    return (draw("wide flow", lambda n: n.wide, 1088, (box, 112), (44, 24))
            + draw("narrow flow", lambda n: n.narrow, 320, (152, 112), (16, 34)))


def _arrow(x1, y1, x2, y2, down: bool) -> str:
    if down:
        middle = y2 - 17
        path = f"M{x1:.1f} {y1:.1f}V{middle:.1f}H{x2:.1f}V{y2 - 6:.1f}"
        head = f"M{x2 - 5:.1f} {y2 - 8:.1f}h10l-5 7z"
    else:
        middle = (x1 + x2) / 2
        path = f"M{x1:.1f} {y1:.1f}H{middle:.1f}V{y2:.1f}H{x2 - 6:.1f}"
        head = f"M{x2 - 8:.1f} {y2 - 5:.1f}v10l7 -5z"
    return (f'<path d="{path}" fill="none" stroke="var(--mut)" stroke-width="1.5"/>'
            f'<path d="{head}" fill="var(--mut)"/>')
