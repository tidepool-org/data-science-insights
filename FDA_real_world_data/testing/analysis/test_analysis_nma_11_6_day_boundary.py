"""
Local test of analysis/analysis_nma_11-6_day_boundary_sensitivity.py, the day boundary
sensitivity of the user-days with and without meal announcement (NMA decision D45). Pure
pandas and scipy, no Spark.

The cohort tables of the three builds are small designed frames. Checked:
  - the primary build's paired rows are analysis 8-1's own, value for value
  - a build's rows carry its shift and its label
  - the comparison table sets the builds side by side and each shift's change from the
    primary is that build's mean difference less the primary's, computed here by hand
  - the day counts are those of the frame
  - a missing snapshot of a shifted build is refused by name
  - a run writes the three tables and the two figures of every age group that has users, and
    nothing for an age group that has none
  - every marker and interval drawn is the value of the comparison table written beside the
    figure; a classification and build with fewer users than the minimum is an open marker
    with no interval
  - a figure carries no title and no text inside a panel, its panels are labelled with their
    endpoints, and its legend names each build, the zero line, and the open marker in plain words
"""

import importlib.util
import os
import sys
import tempfile

import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
_ANALYSIS = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _ANALYSIS)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import raises, run_tests  # noqa: E402

from utils import statistics  # type: ignore # noqa: E402
from utils.data_loading import CLASSIFICATIONS, NMA_ENDPOINTS  # type: ignore # noqa: E402
from utils.nma_plotting import GRIDS  # type: ignore # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "day_boundary", os.path.join(_ANALYSIS, "analysis_nma_11-6_day_boundary_sensitivity.py"))
day_boundary = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(day_boundary)

USERS = ["u1", "u2", "u3", "u4", "u5"]


def cohort_frame(time_in_range_without_entries):
    """Five adult users with type 1 diabetes, each with one day with no carbohydrate and no
    bolus entry and one day with a carbohydrate entry. Time in range on the day with an entry
    is 60 + the user's number; on the day without, the value given for that user. Every other
    endpoint is the same on both days, so only time in range differs between builds."""
    rows = []
    for number, user in enumerate(USERS, 1):
        for without_entries in (True, False):
            row = {"_userId": user, "is_pediatric": False, "diagnosis_group": "type1",
                   "in_ce0_be0": without_entries, "in_ce0_be_le1": without_entries, "in_ce0_be_inf": without_entries,
                   "in_ce_gt0": not without_entries}
            for endpoint, _ in NMA_ENDPOINTS:
                row[endpoint] = 10.0 + number + (0.5 if without_entries else 0.0) * number
            row["tir"] = time_in_range_without_entries[number - 1] if without_entries else 60.0 + number
            rows.append(row)
    return pd.DataFrame(rows)


# Time in range on the days without entries, by build: the paired differences from the days
# with an entry (61..65) are 4,5,6,7,8 (mean 6), then 5,6,7,8,10 (mean 7.2), then 2,5,6,7,8 (mean 5.6).
FRAMES = {
    0: cohort_frame([65.0, 67.0, 69.0, 71.0, 73.0]),
    3: cohort_frame([66.0, 68.0, 70.0, 72.0, 75.0]),
    6: cohort_frame([63.0, 67.0, 69.0, 71.0, 73.0]),
}
CONTRASTS = day_boundary.load_paired_analysis().contrasts_table

# The frames of the figure checks: the five adults, and two pediatric users (the first two adults'
# days under other names), fewer than the users an interval is drawn for.
PEDIATRIC_USERS = {"u1": "p1", "u2": "p2"}
TABLE_FILES = ["table_11_6_day_boundary_comparison.csv", "table_11_6_day_boundary_days.csv",
               "table_11_6_day_boundary_paired.csv"]
FIGURE_FILES = ["figure_11_6_day_boundary_paired_differences_grid1_target_safety.png",
                "figure_11_6_day_boundary_paired_differences_grid2_hyper_overall.png"]
BUILD_LEGEND_ENTRIES = ["Day begins 00:00 UTC (primary analysis)", "Day begins 03:00 UTC", "Day begins 06:00 UTC"]
DIFFERENCE_AXIS_LABEL = "Days without meal announcement\nminus comparator days\nMean (95% confidence interval)"


def _paired():
    return pd.concat([day_boundary.paired_rows(day_boundary.select_days(FRAMES[hours], "adult"), hours, CONTRASTS)
                      for hours in day_boundary.BUILDS], ignore_index=True)


def with_pediatric_users(frame):
    """The frame with two pediatric users added: the days of the first two adults under other names."""
    children = frame[frame["_userId"].isin(list(PEDIATRIC_USERS))].copy()
    children["_userId"] = children["_userId"].map(PEDIATRIC_USERS)
    children["is_pediatric"] = True
    return pd.concat([frame, children], ignore_index=True)


def describe_figure(figure):
    """What a figure holds, read from its artists while it is open: per panel, the markers with an
    interval and the open markers by x position, the horizontal lines, and every piece of text."""
    panels = []
    for ax in figure.axes:
        with_interval = {}
        for container in ax.containers:
            marker_line, _, interval_lines = container.lines
            (low_end, high_end), = interval_lines[0].get_segments()
            with_interval[round(float(marker_line.get_xdata()[0]), 6)] = {
                "mean": float(marker_line.get_ydata()[0]), "low": float(low_end[1]), "high": float(high_end[1]),
                "marker": marker_line.get_marker()}
        open_markers = {round(float(line.get_xdata()[0]), 6): {"mean": float(line.get_ydata()[0]), "marker": line.get_marker()}
                        for line in ax.lines if len(line.get_xdata()) == 1 and line.get_markerfacecolor() == "none"}
        panels.append({
            "with_interval": with_interval, "open": open_markers,
            "horizontal_lines": [float(line.get_ydata()[0]) for line in ax.lines if list(line.get_xdata()) == [0, 1]],
            "panel_label": ax.get_title(), "y_label": ax.get_ylabel(), "x_label": ax.get_xlabel(),
            "x_tick_labels": [tick.get_text() for tick in ax.get_xticklabels()],
            "panel_texts": [text.get_text() for text in ax.texts],
            "panel_legend": ax.get_legend(),
        })
    return {"panels": panels, "suptitle": figure._suptitle, "figure_texts": [text.get_text() for text in figure.texts],
            "legend_entries": [entry.get_text() for legend in figure.legends for entry in legend.get_texts()]}


_RUN = {}


def run_on_designed_frames():
    """One run of the analysis on the designed frames into a temporary folder, with the read of a
    build replaced. Returns, by age group, the files written, the comparison table read back from
    its file, and the description of each figure taken as it was drawn. Run once and kept."""
    if _RUN:
        return _RUN
    frames = {hours: with_pediatric_users(frame) for hours, frame in FRAMES.items()}
    read_build, write_figures = day_boundary.read_build, day_boundary.write_paired_difference_figures
    drawn = {}

    def write_and_describe(comparison, output_dir):
        make_figures = day_boundary.make_paired_difference_figures

        def make_and_describe(frame):
            figures = make_figures(frame)
            drawn[os.path.basename(output_dir)] = {name: describe_figure(figure) for name, figure in figures.items()}
            return figures

        day_boundary.make_paired_difference_figures = make_and_describe
        try:
            return write_figures(comparison, output_dir)
        finally:
            day_boundary.make_paired_difference_figures = make_figures

    day_boundary.read_build = lambda day_shift_hours, spark=None: frames[day_shift_hours]
    day_boundary.write_paired_difference_figures = write_and_describe
    try:
        with tempfile.TemporaryDirectory() as output_root:
            day_boundary.run(output_root=output_root)
            for cohort in sorted(os.listdir(output_root)):
                folder = os.path.join(output_root, cohort)
                _RUN[cohort] = {
                    "files": sorted(os.listdir(folder)),
                    "empty_files": [name for name in os.listdir(folder) if os.path.getsize(os.path.join(folder, name)) == 0],
                    "comparison": pd.read_csv(os.path.join(folder, "table_11_6_day_boundary_comparison.csv")),
                    "drawn": drawn[cohort],
                }
    finally:
        day_boundary.read_build, day_boundary.write_paired_difference_figures = read_build, write_figures
    return _RUN


def test_builds_are_the_primary_then_each_shift():
    assert day_boundary.BUILDS == (0, 3, 6), day_boundary.BUILDS
    assert day_boundary.cohort_table_name(0) == "nma_user_day_analysis_ready"
    assert day_boundary.cohort_table_name(3) == "nma_user_day_analysis_ready_dayshift3h"
    assert day_boundary.build_label(0).startswith("primary") and day_boundary.build_label(6) == "day begins 06:00 UTC"


def test_primary_rows_are_those_of_analysis_8_1():
    paired = _paired()
    primary = paired[paired["day_shift_hours"] == 0].drop(columns=["day_shift_hours", "build"]).reset_index(drop=True)
    expected = CONTRASTS(day_boundary.select_days(FRAMES[0], "adult"), statistics)
    pd.testing.assert_frame_equal(primary, expected)
    assert len(paired) == 3 * 3 * len(NMA_ENDPOINTS), len(paired)


def test_comparison_sets_the_builds_side_by_side():
    comparison = day_boundary.compare_builds(_paired())
    assert len(comparison) == 3 * len(NMA_ENDPOINTS), len(comparison)
    row = comparison[(comparison["classification"] == "CE=0/BE=0") & (comparison["endpoint"] == "tir")].iloc[0]
    assert abs(row["diff_mean_shift_0h"] - 6.0) < 1e-9 and abs(row["diff_mean_shift_3h"] - 7.2) < 1e-9 \
        and abs(row["diff_mean_shift_6h"] - 5.6) < 1e-9, row.to_dict()
    assert abs(row["diff_mean_change_shift_3h"] - 1.2) < 1e-9 and abs(row["diff_mean_change_shift_6h"] + 0.4) < 1e-9, row.to_dict()
    assert int(row["n_pairs_shift_0h"]) == int(row["n_pairs_shift_3h"]) == int(row["n_pairs_shift_6h"]) == 5
    assert row["diff_ci_low_shift_0h"] < 6.0 < row["diff_ci_hi_shift_0h"]
    other = comparison[(comparison["classification"] == "CE=0/BE=0") & (comparison["endpoint"] == "cv")].iloc[0]
    assert abs(other["diff_mean_change_shift_3h"]) < 1e-9, "an endpoint that is the same in every build does not move"


def test_day_counts():
    counts = day_boundary.day_counts(day_boundary.select_days(FRAMES[3], "adult"), 3).set_index("days_of")
    assert list(counts.index) == ["analyzed days", "CE=0/BE=0", "CE=0/BE<=1", "CE=0/BE<=inf", "CE>0"], list(counts.index)
    assert int(counts.loc["analyzed days", "n_days"]) == 10 and int(counts.loc["analyzed days", "n_users"]) == 5
    assert int(counts.loc["CE=0/BE=0", "n_days"]) == 5 and int(counts.loc["CE>0", "n_users"]) == 5
    assert set(counts["day_shift_hours"]) == {3}
    assert len(day_boundary.day_counts(day_boundary.select_days(FRAMES[3], "pediatric"), 3).query("n_days > 0")) == 0


def test_a_missing_shifted_snapshot_is_refused_by_name():
    original = day_boundary.nma_snapshot_csv
    day_boundary.nma_snapshot_csv = lambda table: os.path.join(_here, "no_such_folder", table + ".csv.gz")
    try:
        raises(FileNotFoundError, "nma_user_day_analysis_ready_dayshift3h", lambda: day_boundary.read_build(3))
    finally:
        day_boundary.nma_snapshot_csv = original


def test_a_run_writes_the_tables_and_figures_of_each_age_group_with_users():
    written = run_on_designed_frames()
    assert sorted(written) == ["adult", "all", "pediatric"], "no user of unknown age, so nothing is written for that group"
    for cohort, of_cohort in written.items():
        assert of_cohort["files"] == sorted(TABLE_FILES + FIGURE_FILES), (cohort, of_cohort["files"])
        assert of_cohort["empty_files"] == [], (cohort, of_cohort["empty_files"])
        assert list(of_cohort["drawn"]) == FIGURE_FILES, (cohort, list(of_cohort["drawn"]))


def test_the_values_drawn_are_those_of_the_comparison_table():
    for cohort, of_cohort in run_on_designed_frames().items():
        comparison = of_cohort["comparison"].set_index(["classification", "endpoint"])
        for (_, grid_endpoints), figure in zip(GRIDS, of_cohort["drawn"].values()):
            assert len(figure["panels"]) == len(grid_endpoints) == 4
            for (endpoint, _), panel in zip(grid_endpoints, figure["panels"]):
                expected_points = 0
                for classification_number, (_, classification) in enumerate(CLASSIFICATIONS):
                    row = comparison.loc[(classification, endpoint)]
                    for day_shift_hours, marker in zip(day_boundary.BUILDS, day_boundary.BUILD_MARKERS):
                        where = (cohort, endpoint, classification, day_shift_hours)
                        x = round(day_boundary.marker_position(classification_number, day_shift_hours), 6)
                        mean = row[f"diff_mean_shift_{day_shift_hours}h"]
                        if row[f"n_pairs_shift_{day_shift_hours}h"] >= day_boundary.MIN_USERS_PER_SERIES:
                            point = panel["with_interval"][x]
                            assert abs(point["low"] - row[f"diff_ci_low_shift_{day_shift_hours}h"]) < 1e-9, where
                            assert abs(point["high"] - row[f"diff_ci_hi_shift_{day_shift_hours}h"]) < 1e-9, where
                            assert point["low"] < point["mean"] < point["high"], where
                        else:
                            assert x not in panel["with_interval"], where
                            point = panel["open"][x]
                        assert abs(point["mean"] - mean) < 1e-9 and point["marker"] == marker, where
                        expected_points += 1
                assert len(panel["with_interval"]) + len(panel["open"]) == expected_points == 9, (cohort, endpoint)
    # the designed values, by hand: time in range, no carbohydrate and no bolus entry, the five adults
    adult = run_on_designed_frames()["adult"]["drawn"][FIGURE_FILES[0]]["panels"][0]["with_interval"]
    means = [adult[round(day_boundary.marker_position(0, hours), 6)]["mean"] for hours in day_boundary.BUILDS]
    assert all(abs(mean - expected) < 1e-9 for mean, expected in zip(means, (6.0, 7.2, 5.6))), means
    # the two pediatric users are open markers only; the adults and all ages have an interval everywhere
    for cohort, of_cohort in run_on_designed_frames().items():
        for figure in of_cohort["drawn"].values():
            for panel in figure["panels"]:
                assert (len(panel["open"]), len(panel["with_interval"])) == ((9, 0) if cohort == "pediatric" else (0, 9)), cohort


def test_a_figure_carries_no_title_and_no_statistic():
    classifications = [classification for _, classification in CLASSIFICATIONS]
    for cohort, of_cohort in run_on_designed_frames().items():
        expected_legend = BUILD_LEGEND_ENTRIES + ["Zero"] + (["Fewer than 5 users (no interval)"] if cohort == "pediatric" else [])
        for (_, grid_endpoints), figure in zip(GRIDS, of_cohort["drawn"].values()):
            assert figure["suptitle"] is None and figure["figure_texts"] == [], cohort
            assert figure["legend_entries"] == expected_legend, (cohort, figure["legend_entries"])
            # a panel is labelled with its endpoint and nothing else is written in it
            assert [panel["panel_label"] for panel in figure["panels"]] == [label for _, label in grid_endpoints]
            for number, panel in enumerate(figure["panels"]):
                assert panel["panel_texts"] == [] and panel["panel_legend"] is None, (cohort, panel["panel_label"])
                assert panel["horizontal_lines"] == [0.0], "the zero line is the one reference line"
                assert panel["x_tick_labels"] == classifications
                assert panel["y_label"] == (DIFFERENCE_AXIS_LABEL if number % 2 == 0 else "")
                assert panel["x_label"] == ("Classification of the days\nwithout meal announcement" if number >= 2 else "")


if __name__ == "__main__":
    run_tests([
        test_builds_are_the_primary_then_each_shift,
        test_primary_rows_are_those_of_analysis_8_1,
        test_comparison_sets_the_builds_side_by_side,
        test_day_counts,
        test_a_missing_shifted_snapshot_is_refused_by_name,
        test_a_run_writes_the_tables_and_figures_of_each_age_group_with_users,
        test_the_values_drawn_are_those_of_the_comparison_table,
        test_a_figure_carries_no_title_and_no_statistic,
    ], "test_analysis_nma_11_6_day_boundary")
