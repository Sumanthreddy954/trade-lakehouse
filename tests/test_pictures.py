"""The pictures are text, so what they say can be checked without a browser."""

import itertools
import re
from datetime import date
from decimal import Decimal

import pytest

from lakehouse import pictures
from lakehouse.pictures import Node, Version
from lakehouse.report import ThenAndNow
from lakehouse.wording import MINUS, brief

DAY = date(2026, 1, 5)
LAST = date(2026, 1, 16)
TRADE = [
    Version(DAY, "NEWT", Decimal(5_858_000)),
    Version(date(2026, 1, 7), "MODI", Decimal(10_065_000)),
    Version(date(2026, 1, 9), "MODI", Decimal(100_386_000)),
    Version(date(2026, 1, 13), "MODI", Decimal(1_792_000)),
    Version(date(2026, 1, 14), "CORR", Decimal(5_587_000)),
]


def words(html):
    return " ".join(re.sub(r"<title>.*?</title>|<[^>]+>", " ", html).split())


def font_sizes(svg):
    return [float(n) for n in re.findall(r'font-size="([\d.]+)"', svg)]


def split(html):
    """The laptop drawing and the phone drawing."""
    return re.findall(r"<svg.*?</svg>", html, re.S)


@pytest.mark.parametrize("asked, amount", [
    (DAY, "5.86M"), (date(2026, 1, 8), "10.1M"), (date(2026, 1, 11), "100M"),
    (date(2026, 1, 13), "1.79M"), (LAST, "5.59M"),
])
def test_timeline_answers_with_the_version_of_that_day(asked, amount):
    html = pictures.timeline(TRADE, LAST, asked)
    for svg in split(html):
        text = words(svg)
        assert f"what did we know on {asked.day} January? {amount} for this one trade" in text
        assert svg.count('class="asked"') == 1
        assert "One trade, 5 versions." in svg
        assert f"On {asked.day} January the answer was {amount}." in svg


def test_timeline_for_phones_shows_every_version_in_large_text():
    wide, narrow = split(pictures.timeline(TRADE, LAST, LAST))
    for amount in ("5.86M", "10.1M", "100M", "1.79M", "5.59M"):
        assert amount in words(narrow)
    assert "Corrected" in words(narrow)
    width = float(re.search(r'viewBox="0 0 (\S+)', narrow)[1])
    assert min(font_sizes(narrow)) * 307 / width >= 12  # 307 px is what a 375 px phone leaves


def test_timeline_uses_a_wider_space_for_more_words_and_not_for_larger_ones():
    small, _ = split(pictures.timeline(TRADE, LAST, LAST))
    large, _ = split(pictures.timeline(TRADE, LAST, LAST, width=1088))
    assert "First reported" in small  # as in the approved picture
    assert 'viewBox="0 0 1088 ' in large
    assert font_sizes(large) and max(font_sizes(large)) == max(font_sizes(small))
    assert large.count("Changed</text>") == 3 and "1.79M</text>" in large


@pytest.mark.parametrize("width", range(500, 1100, 20))
def test_timeline_never_shows_a_label_without_its_amount(width):
    wide, _ = split(pictures.timeline(TRADE, LAST, LAST, width=width))
    for block in re.findall("<g>.*?</g>", wide):
        assert len(re.findall("<text", block)) != 1 or 'font-size="19"' in block


def test_timeline_dates_never_touch_each_other():
    for width, day in itertools.product(range(500, 1100, 20), range(13, 17)):
        versions = [TRADE[0], Version(date(2026, 1, day), "CORR", Decimal(5))]
        wide, _ = split(pictures.timeline(versions, LAST, LAST, width=width))
        ends = 0.0
        for x, anchor, label in re.findall(
                r'<text x="([\d.]+)" y="208.0"[^>]*?( text-anchor="end")?>([^<]+)<', wide):
            start = float(x) - (7.5 * len(label) if anchor else 0)
            assert start >= ends, (width, day)
            ends = start + 7.5 * len(label)
        assert ends > 0


def test_timeline_marker_on_a_phone_does_not_touch_the_date():
    _, narrow = split(pictures.timeline(TRADE, LAST, LAST))
    x, radius = re.search(r'<circle cx="([\d.]+)" cy="[\d.]+" r="([\d.]+)"', narrow).groups()
    assert float(x) - float(radius) >= 7.7 * len("16 Jan")


def test_timeline_leaves_out_a_version_replaced_on_the_same_day():
    versions = [TRADE[0], Version(DAY, "CORR", Decimal(7_000_000)), TRADE[1]]
    html = pictures.timeline(versions, LAST, DAY)
    assert "5.86M" not in words(html)
    assert "7.00M" in words(html)


def test_an_ended_trade_is_shown_as_zero_and_a_late_message_does_not_look_like_a_new_start():
    versions = [TRADE[0], Version(date(2026, 1, 7), "TERM", Decimal(0), "USD", "TERMINATED"),
                Version(date(2026, 1, 9), "MODI", Decimal(0), "USD", "TERMINATED")]
    html = pictures.timeline(versions, LAST, LAST)
    assert "On 16 January the answer was 0" in html
    assert "Ended early" in words(html) and "Late change" in words(html)
    assert pictures.event(versions[2]) == "Late change"
    assert pictures.event(Version(DAY, "CORR", Decimal(0), "USD", "TERMINATED")) == (
        "Late correction")
    assert pictures.event(Version(DAY, "CORR", Decimal(5))) == "Corrected"


def test_an_unknown_amount_is_never_drawn_as_a_number():
    versions = [Version(DAY, "NEWT", Decimal(0), "USD", unknown=True), TRADE[1]]
    html = pictures.timeline(versions, LAST, DAY)
    for svg in split(html):
        assert "what did we know on 5 January? Unknown for this one trade" in words(svg)
        assert "On 5 January the answer was unknown." in svg
        assert "First reported, from 5 January: Unknown" in svg
    assert "10.1M" in words(html)


def test_an_ended_trade_counts_as_zero_even_if_its_last_amount_is_unknown():
    versions = [TRADE[0], Version(LAST, "TERM", Decimal(0), None, "TERMINATED", unknown=True)]
    html = pictures.timeline(versions, LAST, LAST)
    assert "On 16 January the answer was 0." in html
    assert "nknown" not in html
    assert pictures.amount_in_full(versions[1]) == "0"
    assert pictures.amount_in_full(Version(DAY, "NEWT", Decimal(0), "USD", unknown=True)) == (
        "Unknown")
    assert pictures.amount_in_full(TRADE[0]) == "5,858,000"


def test_timeline_of_one_version_on_the_last_day():
    html = pictures.timeline([Version(LAST, "NEWT", Decimal(0))], LAST, LAST)
    assert "On 16 January the answer was 0" in html


FIGURES = ThenAndNow(97, *(Decimal(n) for n in (
    3_200_498_000, 70_663_000, -286_701_000, -461_934_000, 51_198_000, 2_573_724_000)))


def test_bridge_shows_each_step_where_the_one_before_ended():
    html = pictures.bridge(FIGURES, "USD", "Known now")
    assert words(html) == (f"Reported then 3.20B Corrections +70.7M Errors {MINUS}287M "
                           f"Ended {MINUS}462M Real changes +51.2M Known now 2.57B")
    bars = [(float(x), float(w)) for x, w in
            re.findall(r'<rect x="([\d.]+)%" width="([\d.]+)%"', html)]
    then, corrections, errors, ended, changes, now = bars
    assert then[0] == now[0] == 0
    assert corrections[0] == pytest.approx(then[1], abs=0.02)
    assert errors[0] + errors[1] == pytest.approx(corrections[0] + corrections[1], abs=0.02)
    assert ended[0] + ended[1] == pytest.approx(errors[0], abs=0.02)
    assert changes[0] == pytest.approx(ended[0], abs=0.02)
    assert changes[0] + changes[1] == pytest.approx(now[1], abs=0.02)
    assert "Exactly 3,200,498,000 USD" in html
    assert 'role="img"' in html


def test_bridge_with_nothing_in_it():
    assert "0" in words(pictures.bridge(ThenAndNow(0, *[Decimal(0)] * 6), "USD", "Known now"))


def test_bridge_stays_in_its_box_when_a_total_goes_below_zero():
    figures = ThenAndNow(1, *map(Decimal, (10, 0, -110, 0, 100, 0)))
    for x, width in re.findall(r'x="([-\d.]+)%" width="([\d.]+)%"',
                               pictures.bridge(figures, "USD", "Known now")):
        assert float(x) >= 0 and float(x) + float(width) <= 100.5


def test_blocks_show_one_block_for_each_stop():
    html = pictures.blocks(37, 21, "37 forced stops, 21 of them while saving")
    assert html.count("<rect") == 37
    assert html.count("var(--acc)") == 21


def test_split_bar_is_in_proportion_and_leaves_out_nothing():
    html = pictures.split_bar([("Accepted", 60, "acc"), ("Set aside", 30, "amb"),
                               ("Exact duplicates", 10, "grey"), ("Unexplained", 0, "red")])
    widths = [float(w) for w in re.findall(r'width="([\d.]+)%" height', html)]
    assert widths == [60, 30, 10]
    assert 'aria-label="60 accepted, 30 set aside, 10 exact duplicates"' in html


def test_table_right_aligns_numbers_and_their_headers():
    html = pictures.table(["Name", "Rows"], [["<b>x</b>", "1,234"]], numeric={"Rows"}, label="T")
    assert '<th scope="col" class="num">Rows</th>' in html
    assert '<td class="num">1,234</td>' in html
    assert '<th scope="col">Name</th>' in html
    assert "&lt;b&gt;x&lt;/b&gt;" in html  # text from the data is never read as HTML


def test_a_table_can_be_shown_whole():
    rows = [[str(n)] for n in range(30)]
    assert 'class="scroll long"' in pictures.table(["Row"], rows, set(), "T")
    assert "long" not in pictures.table(["Row"], rows, set(), "T", whole=True)


def test_flow_runs_left_to_right_on_a_laptop_and_down_on_a_phone():
    nodes = [Node("Files", "daily", "Python", (0, 0), (0, 0)),
             Node("Gold", "every version", "DuckDB", (1, 0), (0, 1))]
    wide, narrow = split(pictures.flow(nodes, [(0, 1)], "Files go to Gold"))
    place = r'<rect class="node" x="([\d.]+)" y="([\d.]+)"'
    (x1, y1), (x2, y2) = [tuple(map(float, p)) for p in re.findall(place, wide)]
    assert x1 < x2 and y1 == y2
    (x1, y1), (x2, y2) = [tuple(map(float, p)) for p in re.findall(place, narrow)]
    assert x1 == x2 and y1 < y2
    assert min(font_sizes(narrow)) * 307 / 320 >= 12
    for svg in (wide, narrow):
        assert 'aria-label="Files go to Gold"' in svg
        assert "DuckDB" in words(svg)


def test_brief_never_calls_mistakes_a_share_of_the_difference():
    assert brief(71, -287, 0, -411) == "Mistakes lowered it by a net 216; the rest really changed."
    assert brief(71, -287, -9, -411) == ("Mistakes lowered it by a net 216; ended trades lowered "
                                         "it by 9; real changes lowered it by 411.")
    assert brief(0, 0, -9, 0) == "Mistakes did not change it; ended trades lowered it by 9."
    assert brief(300, -100, 0, -50) == ("Mistakes raised it by a net 200; "
                                     "real changes lowered it by 50.")
    assert brief(-50, 0, 0, 0) == "Corrections lowered it by 50."
    assert brief(0, -50, 0, 20) == ("Trades reported in error lowered it by 50; "
                                 "real changes raised it by 20.")
    assert brief(5, -5, 0, -9) == "Mistakes cancelled each other out; real changes lowered it by 9."
    assert brief(0, 0, 0, -9) == "Mistakes did not change it; real changes lowered it by 9."
    assert brief(0, 0, 0, 0) == "The total has not changed since."
