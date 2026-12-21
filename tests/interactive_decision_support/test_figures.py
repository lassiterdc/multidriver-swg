"""The statistic pair figure: the data it records beside the SVG it returns."""

from __future__ import annotations

from multidriver_swg.interactive_decision_support.figures import statistic_pair

POSITIONS = ({"a": 0.2, "b": 0.5, "c": 0.8, "d": 0.9}, {"a": 0.3, "b": 0.6, "d": 0.1, "e": 0.7})
VALUES = ({"a": 10.0, "b": 20.0, "c": 30.0, "d": 40.0}, {"a": 1.0, "b": 2.0, "d": 4.0, "e": 5.0})
COEFFICIENTS = {"legacy": 0.25, "kendall": None}


def _draw(record=None) -> str:
    return statistic_pair(
        "first",
        "second",
        convention="cunnane",
        ties="scipy",
        positions=POSITIONS,
        values=VALUES,
        coefficients=COEFFICIENTS,
        record=record,
    )


def test_the_record_holds_the_events_both_statistics_have_in_each_panel():
    record: dict = {}
    _draw(record)
    positions, values = record["panels"]
    assert positions["scatter"] == [0.2, 0.3, 0.5, 0.6, 0.9, 0.1]
    assert values["scatter"] == [10.0, 1.0, 20.0, 2.0, 40.0, 4.0]
    assert (positions["xlabel"], positions["ylabel"]) == ("first: cunnane position", "second: cunnane position")
    assert (values["xlabel"], values["ylabel"]) == ("first: value", "second: value")


def test_the_record_holds_the_axes_limits_the_title_and_the_caption():
    record: dict = {}
    _draw(record)
    positions = record["panels"][0]
    assert positions["xlim"][0] < 0.2 and positions["xlim"][1] > 0.9
    assert positions["ylim"][0] < 0.1 and positions["ylim"][1] > 0.6
    assert record["suptitle"] == "first against second: cunnane plotting positions"
    assert record["caption"] == "legacy 0.250; kendall undefined"
    assert record["size"] == [9.0, 4.6, 100.0]


def test_the_svg_is_the_same_with_and_without_a_record():
    assert _draw({}) == _draw()
