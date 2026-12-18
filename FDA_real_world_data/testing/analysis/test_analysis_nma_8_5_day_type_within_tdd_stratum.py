"""
Local test of analysis/analysis_nma_8-5_day_type_within_tdd_stratum.py: days without
carbohydrate entries against days with carbohydrate entries, within the same person and within a
stratum of that person's total daily insulin (TDD). Pure pandas, numpy, and scipy; no Spark.

Every frame is invented and small, and every expectation is computed by hand in the comments.
Checked:
  - a person with both kinds of day in a stratum is paired there, with the mean and the number
    of days of each kind
  - a person with one kind of day in a stratum is left out of that stratum and keeps the others
  - the minimum number of days is asked of each kind, inside the stratum
  - the difference is days without carbohydrate entries minus days with them
  - a subgroup with fewer people than the minimum keeps its counts and means, and its intervals
    and tests are withheld
  - a day's stratum comes from the rank over all of the person's eligible days, and a person
    under the reference-day minimum has no stratum
  - the across-people columns are the rank table's own means, each day type on its own people,
    and can differ from the within-person difference of the same stratum
  - the decile of a day is cut on the within-user rank, a day at a cut point in the lower band
  - the main-effect model's day-type coefficient changes sign when the TDD band is added, in a
    design where the days without carbohydrate entries sit in the low bands, and comes back to
    the difference built into every band
  - in a balanced design the interaction model's day-type difference inside a stratum is the
    difference of that stratum's two day-level means, and a constant outcome is not fitted
  - the model whose day-type difference varies by person (statsmodels; skipped when it is not
    installed) recovers the mean difference and its spread over people, and its standard error
    is larger than the random-intercept model's on the same days
  - a run through the loader, from a CSV file, writes the five tables and the figure, drops a
    day outside the analysis cohort, writes no user id, and writes nothing for an age group with
    no user
  - the figure carries no title and no text, and draws the values of the table
  - the curves table takes each of its three sets of people as described: every day once on each
    line's own people, the people with enough days of both kinds, and the same people in a
    decile with each person counted once
  - the curves figure leaves out a point with fewer people than the minimum
  - each person paired in a tercile is one line, a sample of them is drawn, and the bold line is
    the mean of all of them
  - only the people paired in every tercile are joined across the terciles, two lines per person
  - the paired difference of a decile is the mean, over the people paired there, of each person's
    own difference; a person paired in one decile only is counted as such; and with every decile
    together a person counts once, their deciles weighted by their days without carbohydrate entries
  - the paired figure draws the table's differences and intervals, an open marker for a point
    with too few people, and the people of each decile as a bar in two parts
"""

import importlib.util
import os
import sys
import tempfile

import numpy as np
import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import require_statsmodels, run_tests  # noqa: E402

from utils import statistics  # type: ignore # noqa: E402
from utils.data_loading import CLASSIFICATIONS, COMPARATOR_LABEL, NMA_ENDPOINTS  # type: ignore # noqa: E402
from utils.strata import table_rank_across_user  # type: ignore # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "day_type_within_stratum", os.path.join(_ANALYSIS, "analysis_nma_8-5_day_type_within_tdd_stratum.py"))
within_stratum = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(within_stratum)

TIME_IN_RANGE = [("tir", "Time 70-180 mg/dL (%)")]
STRICT = CLASSIFICATIONS[0][1]          # CE=0/BE=0


def labeled_days(rows):
    """Days already labeled with a stratum: rows of (user, stratum, time in range)."""
    return pd.DataFrame(rows, columns=["_userId", "tdd_stratum", "tir"])


def labeled_by_day_type(no_carb_entry_rows, carb_entry_rows):
    """The frames label_strata would give, built by hand: the same days without carbohydrate
    entries under each of the three classifications, and the comparator's days."""
    labeled = {classification: labeled_days(no_carb_entry_rows) for _, classification in CLASSIFICATIONS}
    labeled[COMPARATOR_LABEL] = labeled_days(carb_entry_rows)
    return labeled


def rows_of(table, **values):
    """The rows of a table whose columns equal the values given."""
    keep = pd.Series(True, index=table.index)
    for column, value in values.items():
        keep &= table[column] == value
    return table[keep]


def one_row(table, **values):
    found = rows_of(table, **values)
    assert len(found) == 1, (values, len(found))
    return found.iloc[0]


# ---------------------------------------------------------------------------
# The pairing
# ---------------------------------------------------------------------------

def test_a_person_with_both_kinds_of_day_in_a_stratum_is_paired():
    # person a, Low stratum: two days without entries (80, 70: mean 75) and three with (60, 62, 64: mean 62)
    without_entries = labeled_days([("a", "Low", 80.0), ("a", "Low", 70.0)])
    with_entries = labeled_days([("a", "Low", 60.0), ("a", "Low", 62.0), ("a", "Low", 64.0)])
    pairs = within_stratum.pair_day_types(without_entries, with_entries, TIME_IN_RANGE)
    assert list(pairs.index) == [("a", "Low")], list(pairs.index)
    row = pairs.loc[("a", "Low")]
    assert row["tir__no_carb_entry_mean"] == 75.0 and row["tir__carb_entry_mean"] == 62.0, row.to_dict()
    assert row["tir__no_carb_entry_days"] == 2 and row["tir__carb_entry_days"] == 3, row.to_dict()


def test_a_person_with_one_kind_of_day_in_a_stratum_is_left_out_of_that_stratum():
    # b: days without entries in Low only, days with entries in High only: paired nowhere
    # c: both kinds in Low, only days with entries in High: paired in Low, left out of High
    without_entries = labeled_days([("b", "Low", 80.0), ("c", "Low", 75.0)])
    with_entries = labeled_days([("b", "High", 50.0), ("c", "Low", 70.0), ("c", "High", 55.0)])
    pairs = within_stratum.pair_day_types(without_entries, with_entries, TIME_IN_RANGE)
    assert list(pairs.index) == [("c", "Low")], list(pairs.index)


# Eight people in the Low stratum. Time in range is 70 on every day with entries and 70 + d on
# every day without, so a person's paired difference is d whatever their number of days.
#   person   d    days without   days with
#   p1..p5   1..5      5             5
#   p6       10        1             5
#   p7       -4        3             3
#   p8       20        5             2
MINIMUM_DAYS_PEOPLE = [("p1", 1.0, 5, 5), ("p2", 2.0, 5, 5), ("p3", 3.0, 5, 5), ("p4", 4.0, 5, 5), ("p5", 5.0, 5, 5),
                       ("p6", 10.0, 1, 5), ("p7", -4.0, 3, 3), ("p8", 20.0, 5, 2)]


def minimum_days_table():
    without_entries = [(person, "Low", 70.0 + difference) for person, difference, days, _ in MINIMUM_DAYS_PEOPLE
                       for _ in range(days)]
    with_entries = [(person, "Low", 70.0) for person, _, _, days in MINIMUM_DAYS_PEOPLE for _ in range(days)]
    return within_stratum.within_person_rows(labeled_by_day_type(without_entries, with_entries), "binary",
                                             TIME_IN_RANGE, statistics)


def test_the_minimum_days_rule_is_asked_of_each_kind_inside_the_stratum():
    table = minimum_days_table()
    # one day of each kind: all eight; mean difference (1+2+3+4+5 + 10 - 4 + 20) / 8 = 5.125;
    # days without 25 + 1 + 3 + 5 = 34, days with 25 + 5 + 3 + 2 = 35
    # three: p6 (one day without) and p8 (two days with) leave; (15 - 4) / 6; days 28 and 28
    # five: p7 (three of each) leaves too; 15 / 5 = 3; days 25 and 25
    expected = {1: (8, 5.125, 34, 35), 3: (6, 11.0 / 6.0, 28, 28), 5: (5, 3.0, 25, 25)}
    assert tuple(sorted(expected)) == within_stratum.MINIMUM_DAYS_OF_EACH_KIND
    for minimum_days, (people, difference, days_without, days_with) in expected.items():
        row = one_row(table, classification=STRICT, stratum="Low", minimum_days_of_each_kind=minimum_days)
        assert row["n_users_paired"] == people, (minimum_days, row["n_users_paired"])
        assert abs(row["within_person_difference"] - difference) < 1e-9, (minimum_days, row["within_person_difference"])
        assert row["n_days_no_carb_entry"] == days_without and row["n_days_carb_entry"] == days_with, minimum_days
    # nobody has a day in the High stratum: the row is there with no person and no statistic
    empty = one_row(table, classification=STRICT, stratum="High", minimum_days_of_each_kind=1)
    assert empty["n_users_paired"] == 0 and pd.isna(empty["within_person_difference"]) and empty["small_subgroup"]


def test_the_difference_is_days_without_minus_days_with_carbohydrate_entries():
    # five people, one day of each kind: 60 + k without entries, 70 with: differences -9, -8, -7, -6, -5 (mean -7)
    without_entries = [(f"q{k}", "Low", 60.0 + k) for k in range(1, 6)]
    with_entries = [(f"q{k}", "Low", 70.0) for k in range(1, 6)]
    table = within_stratum.within_person_rows(labeled_by_day_type(without_entries, with_entries), "binary",
                                              TIME_IN_RANGE, statistics)
    row = one_row(table, classification=STRICT, stratum="Low", minimum_days_of_each_kind=1)
    assert abs(row["no_carb_entry_mean_paired_users"] - 63.0) < 1e-9 and abs(row["carb_entry_mean_paired_users"] - 70.0) < 1e-9
    assert abs(row["within_person_difference"] + 7.0) < 1e-9, row["within_person_difference"]
    assert abs(row["median_difference"] + 7.0) < 1e-9 and abs(row["hl_median"] + 7.0) < 1e-9, row.to_dict()
    assert row["within_person_ci_lo"] <= -7.0 <= row["within_person_ci_hi"] < 0.0, "the bootstrap interval is below zero"
    assert row["within_person_t_ci_lo"] < -7.0 < row["within_person_t_ci_hi"] < 0.0, "the t interval is below zero"
    # the pipeline's statistic, called the same way round, gives the same numbers
    people = [f"q{k}" for k in range(1, 6)]
    bundle = statistics.paired_within_user(pd.Series([61.0, 62.0, 63.0, 64.0, 65.0], index=people),
                                           pd.Series([70.0] * 5, index=people))
    assert abs(bundle["mean_diff"] - row["within_person_difference"]) < 1e-12
    assert abs(bundle["t_p"] - row["t_p"]) < 1e-12 and abs(bundle["mean_diff_ci_lo"] - row["within_person_ci_lo"]) < 1e-12


def test_a_small_subgroup_keeps_its_counts_and_means_and_its_statistics_are_withheld():
    # four people, fewer than the five a result needs: differences 1, 2, 3, 4 (mean 2.5)
    without_entries = [(f"s{k}", "Low", 70.0 + k) for k in range(1, 5)]
    with_entries = [(f"s{k}", "Low", 70.0) for k in range(1, 5)]
    table = within_stratum.within_person_rows(labeled_by_day_type(without_entries, with_entries), "binary",
                                              TIME_IN_RANGE, statistics)
    row = one_row(table, classification=STRICT, stratum="Low", minimum_days_of_each_kind=1)
    assert within_stratum.MIN_USERS_PER_SERIES == 5
    assert row["small_subgroup"] and row["n_users_paired"] == 4 and row["n_days_no_carb_entry"] == 4
    assert abs(row["within_person_difference"] - 2.5) < 1e-9
    for withheld in ("within_person_ci_lo", "within_person_ci_hi", "within_person_t_ci_lo", "median_difference",
                     "hl_median", "t_p", "wilcoxon_p"):
        assert pd.isna(row[withheld]), withheld


# ---------------------------------------------------------------------------
# The strata and the across-people columns
# ---------------------------------------------------------------------------

def day_level_frame(rows):
    """Day-level rows as the loader hands them over: (user, day number, TDD, whether the day has
    no carbohydrate entry, time in range, reference days of the user). A day without entries is
    in all three classifications; a day with entries is a comparator day (and a day of the high
    meal-announcement group, which the rank table also reads)."""
    frame = pd.DataFrame(rows, columns=["_userId", "day_number", "tdd_units", "no_carb_entry", "tir",
                                        "n_eligible_days_for_tdd"])
    frame["local_day"] = [f"2026-01-{number:02d}" for number in frame.pop("day_number")]
    no_carb_entry = frame.pop("no_carb_entry").astype(bool)
    for flag, _ in CLASSIFICATIONS:
        frame[flag] = no_carb_entry
    frame["in_ce_gt0"] = ~no_carb_entry
    frame["in_ce_ge3_be_ge3"] = ~no_carb_entry
    for endpoint, _ in NMA_ENDPOINTS:
        if endpoint != "tir":
            frame[endpoint] = 10.0          # constant: only time in range carries a design
    return frame


def test_a_days_stratum_is_its_rank_over_all_of_the_persons_eligible_days():
    # r: six days, TDD 10..60, the days at 10 and 40 without entries. Thirds of the rank over all
    # six days: 10, 20 Low; 30, 40 Mid; 50, 60 High. Ranked among the two days without entries
    # alone, 40 would be High; here it is Mid.
    # t: under the 30 reference days, so no stratum at all.
    rows = [("r", number, 10.0 * number, number in (1, 4), 70.0, 30) for number in range(1, 7)]
    rows += [("t", number, 10.0 * number, number in (1, 4), 70.0, 29) for number in range(1, 7)]
    labeled = within_stratum.label_strata(day_level_frame(rows), "tercile")
    assert set(labeled) == {classification for _, classification in CLASSIFICATIONS} | {COMPARATOR_LABEL}
    for _, classification in CLASSIFICATIONS:
        frame = labeled[classification]
        assert set(frame["_userId"]) == {"r"}, "a person under the reference-day minimum has no stratum"
        assert dict(zip(frame["tdd_units"], frame["tdd_stratum"])) == {10.0: "Low", 40.0: "Mid"}
    comparator = labeled[COMPARATOR_LABEL]
    assert dict(zip(comparator["tdd_units"], comparator["tdd_stratum"])) == {20.0: "Low", 30.0: "Mid", 50.0: "High", 60.0: "High"}
    # the rank as a percent, for Table 8.5e: the day at TDD 40 is the fourth of six
    of_forty = labeled[STRICT][labeled[STRICT]["tdd_units"] == 40.0].iloc[0]
    assert abs(of_forty[within_stratum.TDD_RANK_PERCENT_COLUMN] - 100.0 * 4 / 6) < 1e-9


def test_the_across_people_columns_are_the_rank_tables_and_can_differ_from_the_within_person_difference():
    # Halves of the rank (binary split), four days a person: the two lowest TDD are Low.
    #   v1: Low  80 without entries, 70 with;  High 60 without, 50 with
    #   v2: days with entries only: Low 90, 90; High 40, 40
    # Across people, each day type on its own people (v1 alone for the days without entries; v1
    # and v2 for the days with): Low 80 - (70 + 90) / 2 = 0; High 60 - (50 + 40) / 2 = +15.
    # Within person (v1 alone has both kinds): Low 80 - 70 = +10; High 60 - 50 = +10.
    rows = [("v1", 1, 1.0, True, 80.0, 30), ("v1", 2, 2.0, False, 70.0, 30),
            ("v1", 3, 3.0, True, 60.0, 30), ("v1", 4, 4.0, False, 50.0, 30),
            ("v2", 1, 1.0, False, 90.0, 30), ("v2", 2, 2.0, False, 90.0, 30),
            ("v2", 3, 3.0, False, 40.0, 30), ("v2", 4, 4.0, False, 40.0, 30)]
    days = day_level_frame(rows)
    across = within_stratum.across_people_rows(days, "binary")
    low = one_row(across, classification=STRICT, stratum="Low", endpoint="tir")
    high = one_row(across, classification=STRICT, stratum="High", endpoint="tir")
    assert abs(low["across_people_difference"]) < 1e-9 and abs(high["across_people_difference"] - 15.0) < 1e-9
    assert low["across_no_carb_entry_n_users"] == 1 and low["across_carb_entry_n_users"] == 2
    assert high["across_no_carb_entry_n_days"] == 1 and high["across_carb_entry_n_days"] == 3
    # value for value the pipeline's rank table
    rank_table = table_rank_across_user(days, "overall", "binary")
    for stratum, row in (("Low", low), ("High", high)):
        of_classification = one_row(rank_table, classification=STRICT, stratum=stratum, endpoint="tir")
        of_comparator = one_row(rank_table, classification=COMPARATOR_LABEL, stratum=stratum, endpoint="tir")
        assert row["across_no_carb_entry_mean"] == of_classification["mean"]
        assert row["across_carb_entry_mean"] == of_comparator["mean"]
        assert row["across_carb_entry_n_days"] == of_comparator["n_days"]
    # side by side with the within-person rows
    within = within_stratum.within_person_rows(within_stratum.label_strata(days, "binary"), "binary",
                                               TIME_IN_RANGE, statistics)
    table = within_stratum.set_side_by_side(within, across)
    for stratum, across_difference in (("Low", 0.0), ("High", 15.0)):
        row = one_row(table, classification=STRICT, stratum=stratum, minimum_days_of_each_kind=1)
        assert row["n_users_paired"] == 1 and abs(row["within_person_difference"] - 10.0) < 1e-9
        assert abs(row["across_people_difference"] - across_difference) < 1e-9
    share = one_row(table, classification=STRICT, stratum="High", minimum_days_of_each_kind=1)
    assert abs(share["within_person_share_of_across_people_difference"] - 10.0 / 15.0) < 1e-9
    no_share = one_row(table, classification=STRICT, stratum="Low", minimum_days_of_each_kind=1)
    assert pd.isna(no_share["within_person_share_of_across_people_difference"]), "no share of a difference of zero"


# ---------------------------------------------------------------------------
# The mixed models
# ---------------------------------------------------------------------------

def test_the_decile_is_cut_on_the_within_user_rank_with_a_cut_point_in_the_lower_band():
    # twenty days ranked 1 to 20: ranks 0.05 and 0.10 are D01, 0.15 and 0.20 D02, ..., 0.95 and 1.00 D10
    ranks = pd.Series(range(1, 21)) / 20
    expected = [f"D{1 + (number - 1) // 2:02d}" for number in range(1, 21)]
    assert within_stratum.tdd_decile(ranks) == expected
    # thirty days: the ninth day, at a rank of exactly three tenths, is the last of D03
    assert within_stratum.tdd_decile(pd.Series([9, 10]) / 30) == ["D03", "D04"]


def with_constant_other_endpoints(labeled):
    """The other endpoints at a constant, so that only time in range is modeled."""
    for frame in labeled.values():
        for endpoint, _ in NMA_ENDPOINTS:
            if endpoint != "tir":
                frame[endpoint] = 10.0
    return labeled


def labeled_with_bands(no_carb_entry_rows, carb_entry_rows):
    """labeled_by_day_type with a decile for each stratum, as the main-effect models read it."""
    labeled = labeled_by_day_type(no_carb_entry_rows, carb_entry_rows)
    for frame in labeled.values():
        frame[within_stratum.TDD_DECILE_COLUMN] = frame["tdd_stratum"].map({"Low": "D02", "Mid": "D05", "High": "D09"})
    return with_constant_other_endpoints(labeled)


def test_the_main_effect_model_adjusts_the_day_type_difference_for_the_tdd_band():
    # Eight people. Time in range is 80, 70, and 55 in the Low, Mid, and High bands, plus twice the
    # person's number, minus 2 on a day without carbohydrate entries, plus or minus 0.3 by turns.
    # A person's days without entries sit in the low bands (6, 2, and 1 days) and their days with
    # entries in the high ones (2, 4, and 6 days). Without the band, the days without entries
    # look better: their mean band level is (6 x 80 + 2 x 70 + 55) / 9 = 75 against
    # (2 x 80 + 4 x 70 + 6 x 55) / 12 = 64.2, so the difference is near 75 - 64.2 - 2 = +8.8.
    # With the band, the difference is the -2 built into every band.
    level = {"Low": 80.0, "Mid": 70.0, "High": 55.0}
    days_without = {"Low": 6, "Mid": 2, "High": 1}
    days_with = {"Low": 2, "Mid": 4, "High": 6}
    without_entries, with_entries = [], []
    for person_number in range(1, 9):
        for stratum in level:
            for day in range(days_without[stratum]):
                without_entries.append((f"n{person_number}", stratum,
                                        level[stratum] + 2.0 * person_number - 2.0 + (0.3 if day % 2 else -0.3)))
            for day in range(days_with[stratum]):
                with_entries.append((f"n{person_number}", stratum,
                                     level[stratum] + 2.0 * person_number + (0.3 if day % 2 else -0.3)))
    table = within_stratum.main_effect_model_rows(labeled_with_bands(without_entries, with_entries), statistics)
    assert len(table) == len(CLASSIFICATIONS) * len(NMA_ENDPOINTS) * 3, len(table)
    assert list(within_stratum.TDD_ADJUSTMENTS) == ["none", "tercile", "decile"]
    assert not rows_of(table, endpoint="cv")["converged"].any(), "a constant outcome is not fitted"
    unadjusted = one_row(table, classification=STRICT, endpoint="tir", tdd_adjustment="none")
    assert unadjusted["converged"] and 8.0 < unadjusted["coef_no_carb_entry_minus_carb_entry"] < 9.6, unadjusted.to_dict()
    for adjustment in ("tercile", "decile"):
        row = one_row(table, classification=STRICT, endpoint="tir", tdd_adjustment=adjustment)
        assert row["converged"] and abs(row["coef_no_carb_entry_minus_carb_entry"] + 2.0) < 0.25, row.to_dict()
        assert row["ci_lo"] < row["coef_no_carb_entry_minus_carb_entry"] < row["ci_hi"] < 0.0
        # the same days whatever the adjustment: 8 people, 9 days without entries and 12 with, each
        assert row["n_users_model"] == 8 and row["n_days_no_carb_entry"] == 72 and row["n_days_carb_entry"] == 96
        assert row["n_days_model"] == unadjusted["n_days_model"] == 168


def test_the_interaction_models_difference_inside_a_stratum_is_that_of_the_day_level_means_in_a_balanced_design():
    # Six people, two days of each kind in each of the three strata. Every person has the same
    # number of days of every kind and stratum, so the person's level cancels out of every
    # difference and the model's day-type difference inside a stratum is the difference of the
    # two day-level means of that stratum.
    effect = {"Low": 6.0, "Mid": 2.0, "High": -3.0}
    level = {"Low": 75.0, "Mid": 68.0, "High": 58.0}
    without_entries, with_entries = [], []
    for person_number in range(1, 7):
        for stratum in ("Low", "Mid", "High"):
            for day in range(2):
                wobble = 0.5 * ((person_number + day) % 3) - 0.5
                with_entries.append((f"m{person_number}", stratum, level[stratum] + 2.0 * person_number + wobble))
                without_entries.append((f"m{person_number}", stratum,
                                        level[stratum] + 2.0 * person_number + effect[stratum] - wobble))
    labeled = with_constant_other_endpoints(labeled_by_day_type(without_entries, with_entries))
    table = within_stratum.interaction_model_rows(labeled, "tercile", statistics)
    assert len(table) == len(CLASSIFICATIONS) * len(NMA_ENDPOINTS) * 3, len(table)
    assert not rows_of(table, endpoint="cv")["converged"].any(), "a constant outcome is not fitted"
    without_frame, with_frame = labeled[STRICT], labeled[COMPARATOR_LABEL]
    differences = {}
    for stratum in ("Low", "Mid", "High"):
        row = one_row(table, classification=STRICT, endpoint="tir", stratum=stratum)
        differences[stratum] = (without_frame.loc[without_frame["tdd_stratum"] == stratum, "tir"].mean()
                                - with_frame.loc[with_frame["tdd_stratum"] == stratum, "tir"].mean())
        assert row["converged"] and abs(row["coef_no_carb_entry_minus_carb_entry"] - differences[stratum]) < 1e-6, stratum
        assert row["ci_lo"] < row["coef_no_carb_entry_minus_carb_entry"] < row["ci_hi"]
        assert row["n_users_no_carb_entry_in_stratum"] == 6 and row["n_days_carb_entry_in_stratum"] == 12
        assert row["n_users_model"] == 6 and row["n_days_model"] == 72
    # the interaction is a stratum's difference minus the first stratum's, and the first has none
    assert pd.isna(one_row(table, classification=STRICT, endpoint="tir", stratum="Low")["interaction_with_first_stratum_coef"])
    for stratum in ("Mid", "High"):
        row = one_row(table, classification=STRICT, endpoint="tir", stratum=stratum)
        assert abs(row["interaction_with_first_stratum_coef"] - (differences[stratum] - differences["Low"])) < 1e-6, stratum


def test_the_model_with_a_difference_by_person_recovers_its_mean_and_its_spread():
    require_statsmodels()
    # Forty people, five days of each kind in each of the three strata. The day-type difference is
    # -6 for the first twenty people and +2 for the other twenty: mean -2, standard deviation 4.
    # A person's level is drawn with a standard deviation of 5 and a day's noise with 3.
    random = np.random.default_rng(20261217)
    level = {"Low": 78.0, "Mid": 70.0, "High": 58.0}
    without_entries, with_entries = [], []
    for person_number in range(40):
        person_level = random.normal(0.0, 5.0)
        difference = -6.0 if person_number < 20 else 2.0
        for stratum in level:
            for _ in range(5):
                with_entries.append((f"w{person_number:02d}", stratum, level[stratum] + person_level + random.normal(0.0, 3.0)))
                without_entries.append((f"w{person_number:02d}", stratum,
                                        level[stratum] + person_level + difference + random.normal(0.0, 3.0)))
    labeled = labeled_with_bands(without_entries, with_entries)
    by_person = within_stratum.random_slope_model_rows(labeled)
    assert len(by_person) == len(CLASSIFICATIONS) * len(within_stratum.RANDOM_SLOPE_ENDPOINTS) * 2, len(by_person)
    constant = one_row(by_person, classification=STRICT, endpoint="tbr", tdd_adjustment="tercile")
    assert not constant["fitted"] and constant["fit_warnings"].startswith("not attempted"), constant.to_dict()
    intercept_only = one_row(within_stratum.main_effect_model_rows(labeled, statistics),
                             classification=STRICT, endpoint="tir", tdd_adjustment="tercile")
    for band in ("tercile", "decile"):
        row = one_row(by_person, classification=STRICT, endpoint="tir", tdd_adjustment=band)
        assert row["fitted"] and row["converged"], row.to_dict()
        assert abs(row["coef_no_carb_entry_minus_carb_entry"] + 2.0) < 0.6, row["coef_no_carb_entry_minus_carb_entry"]
        assert 3.0 < row["sd_of_the_difference_by_person"] < 5.0, row["sd_of_the_difference_by_person"]
        assert row["n_users_model"] == 40 and row["n_days_model"] == 1200
        # a difference that varies by person is known less precisely than the random-intercept model says
        assert row["standard_error"] > 2.0 * intercept_only["standard_error"], (row["standard_error"], intercept_only["standard_error"])
        assert row["ci_lo"] < -2.0 < row["ci_hi"]


# ---------------------------------------------------------------------------
# A run through the loader
# ---------------------------------------------------------------------------

RUN_USERS = [f"adult_person_{number}" for number in range(1, 7)]
RUN_EFFECT = {"Low": 6.0, "Mid": 2.0, "High": -3.0}


def cohort_table_rows():
    """The cohort table of six adults with type 1 diabetes, thirty eligible days each, TDD rising
    by the day, so the thirds of the rank are days 1 to 10, 11 to 20, and 21 to 30. In each third
    the four days of lowest TDD have no carbohydrate entry and no bolus entry, and the other six
    have entries. Time in range for person k: 60 + k on a day with entries, and 60 + k + the
    third's effect (+6, +2, -3) + 0.1 k on a day without. A person's paired difference in a third
    is the effect + 0.1 k, whose mean over k = 1..6 is the effect + 0.35.

    One more row a person is outside the analysis cohort (the day is not eligible), with a TDD
    below every other and a time in range of zero: the loader must drop it, or the ranks and the
    means move."""
    rows = []
    for number, user in enumerate(RUN_USERS, 1):
        for day in range(1, 31):
            third = ("Low", "Mid", "High")[(day - 1) // 10]
            no_carb_entry = (day - 1) % 10 < 4
            row = {"_userId": user, "local_day": f"2026-{1 + (day - 1) // 28:02d}-{1 + (day - 1) % 28:02d}",
                   "diagnosis_group": "type1", "is_pediatric": False, "delivery_strategy": "autobolus_on",
                   "gender": "F",   # a column the analysis does not read
                   "tdd_units": 20.0 + day + number / 100.0, "n_eligible_days_for_tdd": 30,
                   "passes_loop_version_gate": True, "day_eligible": True, "user_eligible": True, "passes_age_gate": True,
                   "in_analysis_cohort": True, "in_strategy_contrast": True,
                   "in_ce0_be0": no_carb_entry, "in_ce0_be_le1": no_carb_entry, "in_ce0_be_inf": no_carb_entry,
                   "in_ce_gt0": not no_carb_entry, "in_ce_ge3_be_ge3": not no_carb_entry}
            for position, (endpoint, _) in enumerate(NMA_ENDPOINTS):
                row[endpoint] = 5.0 + position + 0.3 * number + 0.01 * day + (0.2 if no_carb_entry else 0.0)
            row["tir"] = 60.0 + number + ((RUN_EFFECT[third] + 0.1 * number) if no_carb_entry else 0.0)
            rows.append(row)
        outside = dict(rows[-1], local_day="2026-03-15", tdd_units=0.5, tir=0.0, day_eligible=False,
                       in_analysis_cohort=False, in_strategy_contrast=False)
        rows.append(outside)
    return pd.DataFrame(rows)


_RUN = {}


def run_from_a_csv_file():
    """One run of the adult and the pediatric age groups from a CSV file in a temporary folder.
    Kept: the files written, the tables read back, every written table as text, and what the
    figure holds, read from the figure the run made."""
    if _RUN:
        return _RUN
    make_figure = within_stratum.make_time_in_range_figure
    described = {}

    def make_and_describe(table):
        fig = make_figure(table)
        panels = []
        for ax in fig.axes:
            with_interval = {}
            for container in ax.containers:
                marker_line, _, interval_lines = container.lines
                (low_end, high_end), = interval_lines[0].get_segments()
                with_interval[round(float(marker_line.get_xdata()[0]), 6)] = (
                    float(marker_line.get_ydata()[0]), float(low_end[1]), float(high_end[1]))
            diamonds = {round(float(line.get_xdata()[0]), 6): float(line.get_ydata()[0])
                        for line in ax.lines if line.get_marker() == within_stratum.ACROSS_PEOPLE_MARKER}
            panels.append({"with_interval": with_interval, "diamonds": diamonds, "name": ax.get_title(),
                           "texts": [text.get_text() for text in ax.texts], "legend": ax.get_legend(),
                           "x_tick_labels": [tick.get_text() for tick in ax.get_xticklabels()]})
        described.update({"panels": panels, "suptitle": fig._suptitle, "figure_texts": [text.get_text() for text in fig.texts],
                          "legend_entries": [entry.get_text() for legend in fig.legends for entry in legend.get_texts()]})
        return fig

    within_stratum.make_time_in_range_figure = make_and_describe
    try:
        with tempfile.TemporaryDirectory() as folder:
            csv_path = os.path.join(folder, "cohort_table.csv")
            cohort_table_rows().to_csv(csv_path, index=False)
            adult_folder = os.path.join(folder, "adult")
            pediatric_folder = os.path.join(folder, "pediatric")
            returned = within_stratum.run(csv_path=csv_path, output_dir=adult_folder, cohort="adult")
            _RUN["pediatric_returned"] = within_stratum.run(csv_path=csv_path, output_dir=pediatric_folder, cohort="pediatric")
            _RUN["pediatric_folder_exists"] = os.path.exists(pediatric_folder)
            _RUN["files"] = sorted(os.listdir(adult_folder))
            _RUN["empty_files"] = [name for name in _RUN["files"] if os.path.getsize(os.path.join(adult_folder, name)) == 0]
            _RUN["tables"] = {name: pd.read_csv(os.path.join(adult_folder, name)) for name in _RUN["files"] if name.endswith(".csv")}
            _RUN["text"] = {name: open(os.path.join(adult_folder, name)).read() for name in _RUN["files"] if name.endswith(".csv")}
            _RUN["returned_rows"] = len(returned)
            _RUN["figure"] = dict(described)
    finally:
        within_stratum.make_time_in_range_figure = make_figure
    return _RUN


def test_a_run_writes_the_tables_and_the_figure_and_no_user_id():
    run = run_from_a_csv_file()
    assert run["files"] == sorted([within_stratum.WITHIN_AND_ACROSS_TABLE, within_stratum.MAIN_EFFECT_MODEL_TABLE,
                                   within_stratum.INTERACTION_MODEL_TABLE, within_stratum.RANDOM_SLOPE_MODEL_TABLE,
                                   within_stratum.TDD_OF_PAIRED_DAYS_TABLE, within_stratum.TIME_IN_RANGE_FIGURE,
                                   within_stratum.CURVES_TABLE, within_stratum.CURVES_FIGURE, within_stratum.CONNECTED_FIGURE,
                                   within_stratum.PEOPLE_ACROSS_TERCILES_FIGURE, within_stratum.PAIRED_BY_DECILE_TABLE,
                                   within_stratum.PAIRED_BY_DECILE_FIGURE]), run["files"]
    assert run["empty_files"] == []
    for name, table in run["tables"].items():
        assert "_userId" not in table.columns, name
        assert "adult_person" not in run["text"][name], f"{name} holds a user id"
    # three strata and two, three minimum numbers of days, three classifications, eight endpoints
    assert len(run["tables"][within_stratum.WITHIN_AND_ACROSS_TABLE]) == (3 + 2) * 3 * 3 * len(NMA_ENDPOINTS) == run["returned_rows"]
    assert len(run["tables"][within_stratum.INTERACTION_MODEL_TABLE]) == (3 + 2) * 3 * len(NMA_ENDPOINTS)
    # three adjustments (none, tercile, decile); then four endpoints and two bands
    assert len(run["tables"][within_stratum.MAIN_EFFECT_MODEL_TABLE]) == 3 * 3 * len(NMA_ENDPOINTS)
    assert len(run["tables"][within_stratum.RANDOM_SLOPE_MODEL_TABLE]) == 3 * len(within_stratum.RANDOM_SLOPE_ENDPOINTS) * 2
    # the main-effect models are fitted on the thirty days of each of the six people
    fitted = run["tables"][within_stratum.MAIN_EFFECT_MODEL_TABLE]
    assert fitted["converged"].all() and (fitted["n_users_model"] == 6).all() and (fitted["n_days_model"] == 180).all()
    assert (fitted["n_days_no_carb_entry"] == 72).all() and (fitted["n_days_carb_entry"] == 108).all()
    assert len(run["tables"][within_stratum.TDD_OF_PAIRED_DAYS_TABLE]) == (3 + 2) * 3 * 3 * 2
    # an age group with no user writes nothing
    assert run["pediatric_returned"] is None and not run["pediatric_folder_exists"]


def test_a_runs_values_are_those_computed_by_hand():
    table = run_from_a_csv_file()["tables"][within_stratum.WITHIN_AND_ACROSS_TABLE]
    time_in_range = rows_of(table, endpoint="tir", classification=STRICT)
    # thirds: four days without entries and six with, in each third of each person
    for stratum, effect in RUN_EFFECT.items():
        for minimum_days in (1, 3):
            row = one_row(time_in_range, split="tercile", stratum=stratum, minimum_days_of_each_kind=minimum_days)
            assert row["n_users_paired"] == 6 and row["n_days_no_carb_entry"] == 24 and row["n_days_carb_entry"] == 36
            assert abs(row["within_person_difference"] - (effect + 0.35)) < 1e-9, (stratum, row["within_person_difference"])
            # every person has both kinds of day in every third, so each day type's own people are
            # the same six and the across-people difference equals the within-person one
            assert row["across_no_carb_entry_n_users"] == 6 and row["across_carb_entry_n_users"] == 6
            assert abs(row["across_people_difference"] - (effect + 0.35)) < 1e-9
            assert abs(row["within_person_share_of_across_people_difference"] - 1.0) < 1e-9
        # five days of each kind: nobody has five days without entries in a third
        none = one_row(time_in_range, split="tercile", stratum=stratum, minimum_days_of_each_kind=5)
        assert none["n_users_paired"] == 0 and none["small_subgroup"] and pd.isna(none["within_person_difference"])
    # halves: Low is days 1 to 15, with eight days without entries (four at +6, four at +2: +4)
    # and seven with; High is days 16 to 30, with four days without entries (at -3) and eleven with
    low = one_row(time_in_range, split="binary", stratum="Low", minimum_days_of_each_kind=5)
    assert low["n_users_paired"] == 6 and low["n_days_no_carb_entry"] == 48 and low["n_days_carb_entry"] == 42
    assert abs(low["within_person_difference"] - 4.35) < 1e-9, low["within_person_difference"]
    high = one_row(time_in_range, split="binary", stratum="High", minimum_days_of_each_kind=3)
    assert high["n_users_paired"] == 6 and high["n_days_no_carb_entry"] == 24 and high["n_days_carb_entry"] == 66
    assert abs(high["within_person_difference"] + 2.65) < 1e-9, high["within_person_difference"]
    assert one_row(time_in_range, split="binary", stratum="High", minimum_days_of_each_kind=5)["n_users_paired"] == 0
    # Table 8.5e: in the Low third the days without entries are days 1 to 4 (mean TDD 22.5 + k / 100)
    # and the days with entries are days 5 to 10 (27.5 + k / 100): -5 U/day, and -5 of 30 ranks
    tdd = run_from_a_csv_file()["tables"][within_stratum.TDD_OF_PAIRED_DAYS_TABLE]
    units = one_row(tdd, split="tercile", stratum="Low", classification=STRICT, endpoint="tdd_units", minimum_days_of_each_kind=1)
    rank = one_row(tdd, split="tercile", stratum="Low", classification=STRICT,
                   endpoint=within_stratum.TDD_RANK_PERCENT_COLUMN, minimum_days_of_each_kind=1)
    assert abs(units["within_person_difference"] + 5.0) < 1e-9 and abs(rank["within_person_difference"] + 100.0 * 5 / 30) < 1e-9


def test_the_figure_carries_no_title_and_draws_the_values_of_the_table():
    run = run_from_a_csv_file()
    figure = run["figure"]
    table = run["tables"][within_stratum.WITHIN_AND_ACROSS_TABLE]
    assert figure["suptitle"] is None and figure["figure_texts"] == []
    assert figure["legend_entries"] == [within_stratum.WITHIN_PERSON_LABEL, within_stratum.ACROSS_PEOPLE_LABEL, "Zero"], figure["legend_entries"]
    assert [panel["name"] for panel in figure["panels"]] == [classification for _, classification in CLASSIFICATIONS]
    for panel in figure["panels"]:
        assert panel["texts"] == [] and panel["legend"] is None, "nothing is written inside a panel"
        assert panel["x_tick_labels"] == ["Low", "Mid", "High"]
        for position, stratum in enumerate(("Low", "Mid", "High")):
            row = one_row(table, endpoint="tir", split="tercile", minimum_days_of_each_kind=1,
                          classification=panel["name"], stratum=stratum)
            mean, low_end, high_end = panel["with_interval"][round(position - within_stratum.MARKER_OFFSET, 6)]
            assert np.isclose(mean, row["within_person_difference"]) and np.isclose(low_end, row["within_person_ci_lo"]) \
                and np.isclose(high_end, row["within_person_ci_hi"]), (panel["name"], stratum)
            assert np.isclose(panel["diamonds"][round(position + within_stratum.MARKER_OFFSET, 6)], row["across_people_difference"])


# ---------------------------------------------------------------------------
# The two curves on the same people, and each person's two means joined by a line
# ---------------------------------------------------------------------------

def decile_days(rows):
    """Days labeled with a decile and a stratum: rows of (user, decile, stratum, time in range)."""
    return pd.DataFrame(rows, columns=["_userId", within_stratum.TDD_DECILE_COLUMN, "tdd_stratum", "tir"])


def curves_labeled():
    """Three people in decile D01. A has two days without entries (60, 80) and one with (90); B has
    one day with entries only (50); C has one day without (40) and two with (70, 50). In D02 only A
    has days, of one kind."""
    without_entries = decile_days([("A", "D01", "Low", 60.0), ("A", "D01", "Low", 80.0), ("C", "D01", "Low", 40.0)])
    with_entries = decile_days([("A", "D01", "Low", 90.0), ("B", "D01", "Low", 50.0), ("C", "D01", "Low", 70.0),
                                ("C", "D01", "Low", 50.0), ("A", "D02", "Low", 30.0)])
    labeled = {classification: without_entries for _, classification in CLASSIFICATIONS}
    labeled[COMPARATOR_LABEL] = with_entries
    return labeled


def test_the_curves_table_takes_each_set_of_people_as_described():
    original = within_stratum.CURVES_MINIMUM_DAYS_OF_EACH_KIND
    within_stratum.CURVES_MINIMUM_DAYS_OF_EACH_KIND = 2
    try:
        table = within_stratum.time_in_range_by_decile(curves_labeled())
    finally:
        within_stratum.CURVES_MINIMUM_DAYS_OF_EACH_KIND = original
    assert "_userId" not in table.columns
    row = lambda name, kind, decile: one_row(table, set_of_people=name, day_type=kind, tdd_decile=decile)   # noqa: E731
    # each line on its own people: every day once. Without: (60 + 80 + 40) / 3; with: (90 + 50 + 70 + 50) / 4
    own = row(within_stratum.OWN_PEOPLE, within_stratum.NO_CARB_ENTRY, "D01")
    assert np.isclose(own["mean"], 60.0) and own["days"] == 3 and own["people"] == 2
    own = row(within_stratum.OWN_PEOPLE, within_stratum.CARB_ENTRY, "D01")
    assert np.isclose(own["mean"], 65.0) and own["days"] == 4 and own["people"] == 3
    # people with at least two days of each kind over all deciles: A alone (two without; two with, one of them in D02)
    both = row(within_stratum.PEOPLE_WITH_BOTH_KINDS, within_stratum.NO_CARB_ENTRY, "D01")
    assert np.isclose(both["mean"], 70.0) and both["people"] == 1
    both = row(within_stratum.PEOPLE_WITH_BOTH_KINDS, within_stratum.CARB_ENTRY, "D01")
    assert np.isclose(both["mean"], 90.0) and both["people"] == 1
    # the same people in the decile, each once: A and C. Without: (70 + 40) / 2; with: (90 + 60) / 2. B has one kind only.
    same = row(within_stratum.SAME_PEOPLE_IN_EACH_DECILE, within_stratum.NO_CARB_ENTRY, "D01")
    assert np.isclose(same["mean"], 55.0) and same["people"] == 2 and same["days"] == 3
    same = row(within_stratum.SAME_PEOPLE_IN_EACH_DECILE, within_stratum.CARB_ENTRY, "D01")
    assert np.isclose(same["mean"], 75.0) and same["people"] == 2 and same["days"] == 3
    # D02 holds days of one kind only, so it has no row for the same people
    assert rows_of(table, set_of_people=within_stratum.SAME_PEOPLE_IN_EACH_DECILE, tdd_decile="D02").empty


def test_the_curves_figure_leaves_out_a_point_with_too_few_people():
    people = within_stratum.MIN_USERS_PER_SERIES
    rows = []
    for name, _ in within_stratum.SETS_OF_PEOPLE:
        for kind, level in ((within_stratum.NO_CARB_ENTRY, 60.0), (within_stratum.CARB_ENTRY, 70.0)):
            rows.append({"set_of_people": name, "day_type": kind, "tdd_decile": "D01", "mean": level, "days": 50, "people": people})
            rows.append({"set_of_people": name, "day_type": kind, "tdd_decile": "D02", "mean": level - 5, "days": 50, "people": people - 1})
    figure = within_stratum.make_curves_figure(pd.DataFrame(rows))
    assert figure._suptitle is None and len(figure.axes) == len(within_stratum.SETS_OF_PEOPLE)
    for axis in figure.axes:
        assert [list(line.get_xdata()) for line in axis.get_lines()] == [[1], [1]]
        assert [list(line.get_ydata()) for line in axis.get_lines()] == [[60.0], [70.0]]
    within_stratum.plt.close(figure)


def test_each_person_paired_in_a_tercile_is_one_line_and_the_mean_is_of_all_of_them():
    without_entries, with_entries = [], []
    for person in range(6):            # six people in the Low tercile, three days of each kind each
        for _ in range(3):
            without_entries.append((f"P{person}", "Low", 50.0 + person))
            with_entries.append((f"P{person}", "Low", 70.0 + person))
    without_entries.append(("few_days", "Low", 10.0))     # one day without entries: under the minimum
    with_entries += [("few_days", "Low", 10.0)] * 3
    pairs = within_stratum.means_of_paired_people(labeled_by_day_type(without_entries, with_entries))
    assert "_userId" not in pairs.columns and len(pairs) == 6
    assert np.isclose(pairs[within_stratum.NO_CARB_ENTRY].mean(), 52.5) and np.isclose(pairs[within_stratum.CARB_ENTRY].mean(), 72.5)
    original = within_stratum.CONNECTED_PEOPLE_DRAWN
    within_stratum.CONNECTED_PEOPLE_DRAWN = 4
    try:
        figure = within_stratum.make_connected_people_figure(pairs)
    finally:
        within_stratum.CONNECTED_PEOPLE_DRAWN = original
    low, mid, high = figure.axes
    assert len(low.get_lines()) == 4 + 1, "four people sampled and the mean of all six"
    assert list(low.get_lines()[-1].get_ydata()) == [72.5, 52.5]
    assert len(mid.get_lines()) == 0 and len(high.get_lines()) == 0, "a tercile with no people paired is left empty"
    assert figure._suptitle is None
    within_stratum.plt.close(figure)


def test_only_people_paired_in_every_tercile_are_joined_across_terciles():
    without_entries, with_entries = [], []
    for person in range(6):            # six people with three days of each kind in every tercile
        for stratum, level in (("Low", 80.0), ("Mid", 70.0), ("High", 60.0)):
            without_entries += [(f"P{person}", stratum, level - 4.0 + person)] * 3
            with_entries += [(f"P{person}", stratum, level + person)] * 3
    without_entries += [("low_only", "Low", 20.0)] * 3     # paired in the Low tercile alone
    with_entries += [("low_only", "Low", 20.0)] * 3
    pairs = within_stratum.means_of_paired_people(labeled_by_day_type(without_entries, with_entries))
    people = within_stratum.people_paired_in_every_tercile(pairs)
    assert len(people) == 6, "the person paired in one tercile is not drawn"
    assert np.allclose(people[within_stratum.CARB_ENTRY].mean().to_numpy(), [82.5, 72.5, 62.5])
    assert np.allclose(people[within_stratum.NO_CARB_ENTRY].mean().to_numpy(), [78.5, 68.5, 58.5])
    figure = within_stratum.make_people_across_terciles_figure(pairs)
    own_color_axis, many_axis = figure.axes
    assert len(own_color_axis.get_lines()) == 6 * 2, "two lines per person"
    assert len(many_axis.get_lines()) == 6 * 2 + 2, "two lines per person and the two means"
    assert np.allclose(many_axis.get_lines()[-1].get_ydata(), [78.5, 68.5, 58.5])
    assert figure._suptitle is None
    within_stratum.plt.close(figure)


def paired_by_decile_labeled():
    """Decile D01: A has two days without entries (60, 80) and two with (90, 90); B has one day
    without (40) and two with (80, 60); C has one day with entries only. Decile D02: A has one day
    without (50) and two with (70, 90); D has one day without entries only."""
    without_entries = decile_days([("A", "D01", "Low", 60.0), ("A", "D01", "Low", 80.0), ("B", "D01", "Low", 40.0),
                                   ("A", "D02", "Low", 50.0), ("D", "D02", "Low", 30.0)])
    with_entries = decile_days([("A", "D01", "Low", 90.0), ("A", "D01", "Low", 90.0), ("B", "D01", "Low", 80.0),
                                ("B", "D01", "Low", 60.0), ("C", "D01", "Low", 50.0), ("A", "D02", "Low", 70.0),
                                ("A", "D02", "Low", 90.0)])
    labeled = {classification: without_entries for _, classification in CLASSIFICATIONS}
    labeled[COMPARATOR_LABEL] = with_entries
    return labeled


def test_the_paired_difference_of_a_decile_is_taken_within_each_person_paired_there():
    table = within_stratum.paired_difference_by_decile(paired_by_decile_labeled(), minimum_days_settings=(1, 2))
    assert "_userId" not in table.columns
    assert len(table) == 2 * (len(within_stratum.TDD_DECILES) + 1), "ten deciles and every decile together, for each minimum"
    row = lambda minimum, decile: one_row(table, minimum_days_of_each_kind=minimum, tdd_decile=decile)   # noqa: E731
    # D01, one day of each kind: A (70 against 90) and B (40 against 70) are paired; C has one kind only.
    # The difference is ((70 - 90) + (40 - 70)) / 2. B is paired in no other decile, A is paired in D02 as well.
    first = row(1, "D01")
    assert first["n_users_paired"] == 2 and first["n_users_paired_in_this_decile_only"] == 1
    assert first["n_days_no_carb_entry"] == 3 and first["n_days_carb_entry"] == 4
    assert np.isclose(first["no_carb_entry_mean_paired_users"], 55.0) and np.isclose(first["carb_entry_mean_paired_users"], 80.0)
    assert np.isclose(first["within_person_difference"], -25.0)
    assert first["small_subgroup"] and np.isnan(first["within_person_ci_lo"]), "two people: the interval is withheld"
    # D02: A alone (50 against 80); D has one kind only
    second = row(1, "D02")
    assert second["n_users_paired"] == 1 and second["n_users_paired_in_this_decile_only"] == 0
    assert np.isclose(second["within_person_difference"], -30.0)
    # a decile nobody is paired in keeps its row, with no people and no difference
    assert row(1, "D03")["n_users_paired"] == 0 and np.isnan(row(1, "D03")["within_person_difference"])
    # every decile together, each person once. A's deciles are weighted by A's days without entries (2 and 1):
    # (70 * 2 + 50) / 3 against (90 * 2 + 80) / 3, a difference of -70 / 3. B: 40 against 70. Mean: (-70 / 3 - 30) / 2.
    together = row(1, within_stratum.ALL_DECILES)
    assert together["n_users_paired"] == 2 and together["n_users_paired_in_this_decile_only"] == 1
    assert together["n_days_no_carb_entry"] == 4 and together["n_days_carb_entry"] == 6
    assert np.isclose(together["within_person_difference"], (-70.0 / 3 - 30.0) / 2)
    # two days of each kind: A in D01 alone (D02 holds one of A's days without entries), so A is now paired in one decile only
    first = row(2, "D01")
    assert first["n_users_paired"] == 1 and first["n_users_paired_in_this_decile_only"] == 1
    assert np.isclose(first["within_person_difference"], -20.0)
    assert row(2, "D02")["n_users_paired"] == 0
    assert np.isclose(row(2, within_stratum.ALL_DECILES)["within_person_difference"], -20.0)


def test_the_paired_figure_draws_the_tables_values_and_the_people_of_each_decile():
    enough = within_stratum.MIN_USERS_PER_SERIES
    rows = []
    for minimum_days, shift in zip(within_stratum.PAIRED_BY_DECILE_MINIMUM_DAYS, (0.0, 1.0)):
        for decile, difference, people, here_only in (("D01", -4.0, 40, 25), ("D02", -2.0, enough - 1, 1),
                                                      (within_stratum.ALL_DECILES, -3.0, 44, 26)):
            rows.append({"minimum_days_of_each_kind": minimum_days, "tdd_decile": decile, "n_users_paired": people,
                         "n_users_paired_in_this_decile_only": here_only, "small_subgroup": people < enough,
                         "within_person_difference": difference + shift, "within_person_ci_lo": difference + shift - 1.5,
                         "within_person_ci_hi": difference + shift + 0.5})
    table = pd.DataFrame(rows)
    figure = within_stratum.make_paired_by_decile_figure(table)
    difference_axis, people_axis = figure.axes
    assert figure._suptitle is None and len(difference_axis.texts) == 0 and len(people_axis.texts) == 0
    assert difference_axis.get_title() == "" and people_axis.get_title() == "", "the axis labels name the panels; save_figure letters them"
    # the points with enough people: D01 and every decile together, for each minimum, with the table's interval
    drawn = {}
    for container in difference_axis.containers:
        marker_line, _, interval_lines = container.lines
        (low_end, high_end), = interval_lines[0].get_segments()
        drawn[round(float(marker_line.get_xdata()[0]), 6)] = (float(marker_line.get_ydata()[0]), float(low_end[1]), float(high_end[1]))
    offsets = within_stratum.PAIRED_BY_DECILE_MARKER_OFFSETS
    first, second = within_stratum.PAIRED_BY_DECILE_MINIMUM_DAYS
    assert drawn == {round(1 + offsets[first], 6): (-4.0, -5.5, -3.5), round(1 + offsets[second], 6): (-3.0, -4.5, -2.5),
                     round(within_stratum.ALL_DECILES_POSITION + offsets[first], 6): (-3.0, -4.5, -2.5),
                     round(within_stratum.ALL_DECILES_POSITION + offsets[second], 6): (-2.0, -3.5, -1.5)}, drawn
    # the decile with too few people: an open marker for each minimum, and no interval
    open_markers = [line for line in difference_axis.get_lines() if line.get_markerfacecolor() == "none"]
    assert sorted(float(line.get_ydata()[0]) for line in open_markers) == [-2.0, -1.0]
    # the people of the first minimum, a bar in two parts: in that decile only, then the others on top
    lower, upper = people_axis.containers
    assert [bar.get_height() for bar in lower] == [25, 1, 26] and [bar.get_height() for bar in upper] == [15, enough - 2, 18]
    assert [bar.get_y() for bar in upper] == [25, 1, 26]
    legend_entries = [entry.get_text() for legend in figure.legends for entry in legend.get_texts()]
    assert within_stratum.ONE_DECILE_ONLY_LABEL in legend_entries and within_stratum.FEW_USERS_LABEL in legend_entries
    within_stratum.plt.close(figure)


if __name__ == "__main__":
    run_tests([
        test_a_person_with_both_kinds_of_day_in_a_stratum_is_paired,
        test_a_person_with_one_kind_of_day_in_a_stratum_is_left_out_of_that_stratum,
        test_the_minimum_days_rule_is_asked_of_each_kind_inside_the_stratum,
        test_the_difference_is_days_without_minus_days_with_carbohydrate_entries,
        test_a_small_subgroup_keeps_its_counts_and_means_and_its_statistics_are_withheld,
        test_a_days_stratum_is_its_rank_over_all_of_the_persons_eligible_days,
        test_the_across_people_columns_are_the_rank_tables_and_can_differ_from_the_within_person_difference,
        test_the_decile_is_cut_on_the_within_user_rank_with_a_cut_point_in_the_lower_band,
        test_the_main_effect_model_adjusts_the_day_type_difference_for_the_tdd_band,
        test_the_interaction_models_difference_inside_a_stratum_is_that_of_the_day_level_means_in_a_balanced_design,
        test_the_model_with_a_difference_by_person_recovers_its_mean_and_its_spread,
        test_a_run_writes_the_tables_and_the_figure_and_no_user_id,
        test_a_runs_values_are_those_computed_by_hand,
        test_the_figure_carries_no_title_and_draws_the_values_of_the_table,
        test_the_curves_table_takes_each_set_of_people_as_described,
        test_the_curves_figure_leaves_out_a_point_with_too_few_people,
        test_each_person_paired_in_a_tercile_is_one_line_and_the_mean_is_of_all_of_them,
        test_only_people_paired_in_every_tercile_are_joined_across_terciles,
        test_the_paired_difference_of_a_decile_is_taken_within_each_person_paired_there,
        test_the_paired_figure_draws_the_tables_values_and_the_people_of_each_decile,
    ], "test_analysis_nma_8_5_day_type_within_tdd_stratum")
