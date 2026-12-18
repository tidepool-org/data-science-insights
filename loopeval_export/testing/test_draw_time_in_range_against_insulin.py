"""Offline checks for the figure of time in range against the day's insulin (invented people only).

pytest-free (run_all_tests.py convention): assertions run from __main__. Pins: the percentile of
a day's insulin within the person's recorded days; the eligible days placed by the day table's
insulin, recorded lines only; the scored days placed by the trace's insulin for the recorded
and the replayed day alike, against the person's scored recorded days; the fit of all three
lines returning known differences, with the error equal to the predicted effect minus the
recorded effect; and the fit of recorded days alone reading the eligible days.

Run locally:
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \
        loopeval_export/testing/test_draw_time_in_range_against_insulin.py
"""
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.abspath(os.path.join(HERE, ".."))
sys.path.insert(0, PROJECT)

import draw_time_in_range_against_insulin as figure   # noqa: E402
import score_meal_announcement as scorer              # noqa: E402

NUMBER_OF_BINS = 2
# The invented effects, in points of time in range.
RECORDED_EFFECT = -3.0
SAME_DAY_EFFECT_OF_REPLAY = -8.0


def _scored_days_of_invented_people(number_of_people=30, days_of_each_kind=40, seed=0):
    """Invented scored days: every person has the same spread of insulin on both kinds of day, and the replay delivers the recorded insulin."""
    generator = np.random.default_rng(seed)
    rows = []
    for person in range(number_of_people):
        level = generator.normal(70.0, 10.0)
        for kind, effect in [(scorer.NO_ANNOUNCEMENT, RECORDED_EFFECT), (scorer.CARB_ENTRY, 0.0)]:
            for day in range(days_of_each_kind):
                insulin = 20.0 + day
                recorded = level + effect - 0.2 * day + generator.normal(0.0, 1.0)
                rows.append({"alias": f"person_{person}", "kind": kind,
                             f"{scorer.RECORDED}_{figure.INSULIN}": insulin, f"{scorer.RECORDED}_{figure.TIME_IN_RANGE}": recorded,
                             f"{scorer.replay.UNANNOUNCED}_{figure.INSULIN}": insulin,
                             f"{scorer.replay.UNANNOUNCED}_{figure.TIME_IN_RANGE}": recorded + SAME_DAY_EFFECT_OF_REPLAY})
    return pd.DataFrame(rows)


def test_percentile_is_the_share_of_recorded_days_at_or_below_the_value():
    assert list(figure.percentile_within_recorded_days([10.0, 25.0, 40.0], [10.0, 20.0, 30.0, 40.0])) == [25.0, 50.0, 100.0]


def test_eligible_days_are_placed_by_the_day_table_insulin_and_only_recorded_lines_are_made():
    eligible = pd.DataFrame({"alias": "person", "kind": [scorer.NO_ANNOUNCEMENT, scorer.CARB_ENTRY, scorer.CARB_ENTRY, scorer.OTHER_DAY],
                             "insulin": [10.0, 20.0, 30.0, 40.0], "time_in_range": [80.0, 70.0, 60.0, 50.0]})
    placed = figure.place_eligible_days(eligible, NUMBER_OF_BINS)
    assert set(placed["line"]) == {figure.RECORDED_NO_ANNOUNCEMENT, figure.RECORDED_CARB_ENTRY}
    # The day of the other kind is in the reference the percentiles are read against and in no line.
    assert list(placed[placed["line"] == figure.RECORDED_NO_ANNOUNCEMENT]["insulin_percentile"]) == [25.0]
    assert list(placed[placed["line"] == figure.RECORDED_CARB_ENTRY]["insulin_percentile"]) == [50.0, 75.0]
    assert list(placed[placed["line"] == figure.RECORDED_CARB_ENTRY]["bin"]) == [0, 1]


def test_scored_days_are_placed_by_the_insulin_of_the_trace_on_both_sides():
    scored = pd.DataFrame({"alias": "person", "kind": [scorer.NO_ANNOUNCEMENT, scorer.CARB_ENTRY, scorer.CARB_ENTRY, scorer.OTHER_DAY],
                           f"{scorer.RECORDED}_{figure.INSULIN}": [10.0, 20.0, 30.0, 40.0], f"{scorer.RECORDED}_{figure.TIME_IN_RANGE}": [80.0, 70.0, 60.0, 50.0],
                           f"{scorer.replay.UNANNOUNCED}_{figure.INSULIN}": [10.0, 15.0, 25.0, 40.0], f"{scorer.replay.UNANNOUNCED}_{figure.TIME_IN_RANGE}": [79.0, 55.0, 45.0, 49.0]})
    placed = figure.place_scored_days(scored, NUMBER_OF_BINS)
    replayed = placed[placed["line"] == figure.SIMULATED_UNANNOUNCED]
    # The replayed carb-entry days: their own insulin (15 and 25 units) read against the person's recorded insulin of every scored day.
    assert list(replayed["insulin_percentile"]) == [25.0, 50.0]
    assert list(replayed["time_in_range"]) == [55.0, 45.0]
    assert list(placed[placed["line"] == figure.RECORDED_CARB_ENTRY]["insulin_percentile"]) == [50.0, 75.0]
    assert list(placed[placed["line"] == figure.RECORDED_NO_ANNOUNCEMENT]["time_in_range"]) == [80.0]


def test_fit_of_all_three_lines_returns_the_invented_effects_and_the_error_is_their_difference():
    placed = figure.place_scored_days(_scored_days_of_invented_people(), NUMBER_OF_BINS)
    days_read, lines, differences = figure.FITS["all three lines"]
    assert days_read == figure.SCORED_DAYS_OF_REPLAYS
    table, cell_means = figure.fit_lines(placed, lines, differences, NUMBER_OF_BINS)
    over_all_bins = table[table["bin"] == figure.ALL_BINS].set_index("difference_name")["difference"]
    assert abs(over_all_bins[figure.RECORDED_EFFECT] - RECORDED_EFFECT) < 0.3
    assert abs(over_all_bins[figure.PREDICTED_EFFECT] - SAME_DAY_EFFECT_OF_REPLAY) < 0.3
    assert np.isclose(over_all_bins[figure.ERROR_OF_PREDICTION], over_all_bins[figure.PREDICTED_EFFECT] - over_all_bins[figure.RECORDED_EFFECT])
    by_bin = table[table["bin"] != figure.ALL_BINS].pivot(index="bin", columns="difference_name", values="difference")
    assert np.allclose(by_bin[figure.ERROR_OF_PREDICTION], by_bin[figure.PREDICTED_EFFECT] - by_bin[figure.RECORDED_EFFECT])
    assert len(cell_means) == len(lines) * NUMBER_OF_BINS


def test_fit_of_recorded_days_alone_reads_the_eligible_days_and_no_replayed_line():
    days_read, lines, differences = figure.FITS["recorded days alone"]
    assert days_read == figure.ELIGIBLE_DAYS_OF_BUNDLE
    assert figure.SIMULATED_UNANNOUNCED not in lines
    scored = _scored_days_of_invented_people()
    eligible = pd.DataFrame({"alias": scored["alias"], "kind": scored["kind"], "insulin": scored[f"{scorer.RECORDED}_{figure.INSULIN}"],
                             "time_in_range": scored[f"{scorer.RECORDED}_{figure.TIME_IN_RANGE}"]})
    table, _cell_means = figure.fit_lines(figure.place_eligible_days(eligible, NUMBER_OF_BINS), lines, differences, NUMBER_OF_BINS)
    over_all_bins = table[table["bin"] == figure.ALL_BINS].set_index("difference_name")
    assert list(over_all_bins.index) == [figure.RECORDED_ALONE]
    assert abs(over_all_bins.loc[figure.RECORDED_ALONE, "difference"] - RECORDED_EFFECT) < 0.3
    assert over_all_bins.loc[figure.RECORDED_ALONE, "interval_upper"] < 0


if __name__ == "__main__":
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_") and callable(value)]
    for test in tests:
        test()
        print(f"passed: {test.__name__}")
    print(f"All {len(tests)} checks passed.")
