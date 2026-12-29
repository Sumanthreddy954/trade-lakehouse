from decimal import Decimal

import pytest

from lakehouse.live.recording import replay
from lakehouse.wording import (
    MINUS,
    amount,
    duration,
    exact,
    explain,
    left_out,
    short,
    signed,
    two_sides,
)


@pytest.mark.parametrize("number, text", [
    (0, "0"), (950, "950"), (Decimal("999.5"), "1.00K"), (1000, "1.00K"), (9_996, "10.0K"),
    (70_663_000, "70.7M"), (99_960_000, "100M"), (999_600_000, "1.00B"),
    (3_200_498_000, "3.20B"), (-626_774_000, f"{MINUS}627M"),
])
def test_short_numbers_keep_three_digits(number, text):
    assert short(number) == text


def test_signs_and_exact_values():
    assert (signed(5000), signed(-5000), signed(0)) == ("+5.00K", f"{MINUS}5.00K", "0")
    assert exact(Decimal("-1234567.50"), "USD") == f"{MINUS}1,234,567.50 USD"


@pytest.mark.parametrize("corrections, errors, start", [
    (71, -287, "**Mistakes lowered the total by a net 216**: corrections added 71 and trades "
               "reported in error took away 287."),
    (300, -100, "**Mistakes raised the total by a net 200**: corrections added 300"),
    (-50, -100, "**Mistakes lowered the total by a net 150**: corrections took away 50"),
    (100, -100, "**Mistakes cancelled each other out**: corrections added 100"),
    (-50, 0, "**Corrections lowered the total by 50.**"),
    (0, -100, "**Trades reported in error lowered the total by 100.**"),
    (0, 0, "**Corrections and errors did not change the total.**"),
])
def test_mistakes_are_a_net_figure_and_never_a_share_of_the_difference(corrections, errors, start):
    # Ended trades and real changes must never be counted as mistakes.
    for ended, lifecycle in ((0, 0), (0, 411), (-90, 0), (-90, -411)):
        assert explain(corrections, errors, ended, lifecycle).startswith(start)
    assert " of the " not in explain(corrections, errors, -90, -411)


def test_real_changes_are_not_called_mistakes():
    assert "raised the total by 411. That is normal" in explain(0, 0, 0, 411)
    assert "lowered the total by 411. That is normal" in explain(0, 0, 0, -411)
    assert explain(5, 0, 0, 0).endswith("Ended trades and real changes did not move it.")


def test_ended_trades_are_named_apart_from_real_changes():
    assert explain(0, 0, -90, 0).endswith(
        "Trades that ended lowered the total by 90. That is normal and not a mistake.")
    assert explain(0, 0, -90, 411).endswith(
        "Trades that ended lowered the total by 90. Real changes to the trades raised the total by "
        "411. Both are normal and not mistakes.")


def test_a_total_says_how_many_trades_it_leaves_out():
    assert left_out(0, 0, "Known now") == ""
    assert left_out(1, 0, "Known now") == (
        "Left out because the amount is unknown: 1 trade in Reported then.")
    assert left_out(2, 1, "Known 7 Jan") == (
        "Left out because the amount is unknown: 2 trades in Reported then, "
        "1 trade in Known 7 Jan.")


def test_durations():
    assert [duration(ms) for ms in (-5, 6_999, 69_000, 3_720_000)] == [
        "0 s", "6 s", "1 min 9 s", "1 h 2 min"]


def test_every_open_break_shows_two_different_sides():
    store, _ = replay()
    waiting = [b for b in store.breaks() if b.resolved_at is None]
    assert waiting
    for found in waiting:
        sides = two_sides(found, store.copies(found.trade_id))
        assert sides
        assert all(left != right for _, left, _, right in sides)


def test_amounts_from_messages_are_written_out_in_full():
    assert amount("1814405.69") == "1,814,405.69"
    assert amount("1E+6") == "1,000,000"
    assert amount("0.0000001") == "0.0000001"
