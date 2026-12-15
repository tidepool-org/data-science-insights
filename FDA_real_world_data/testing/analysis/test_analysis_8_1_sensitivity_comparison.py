"""
Offline test for the sensitivity comparison of analysis 8-1 (no Spark).

Stands in for the transition loader with one hand-built cohort per window build and rule, and
checks for each comparison (the pump settings criterion, the glucose coverage on each day of the
window, and the segment quality filter) that:
- the comparison asks the loader for one cohort per analysis, with the window build and the rule
  of that analysis, in the order the figures draw them;
- the table holds one row per analysis and endpoint, under the labels the report reads, and each
  row is the paired statistic of that cohort as Analysis 8-1's Table 8.1a prints it;
- the three figures are written with no title and no statistic in the image, the legend names the
  marker and each reference line in plain words, the non-inferiority margin is drawn in the
  panel of time in range only, and the label under each analysis takes two lines;
- the run writes to the folder of its comparison and owns it: a file left there by an earlier
  run is gone.

Then that a comparison on one build follows the build of the run, and that the comparison across
the window builds, whose analyses name their own builds, refuses a build of the run.

pytest-free (the run_all_tests.py convention): assertions run from __main__.

Run locally:
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        FDA_real_world_data/testing/analysis/test_analysis_8_1_sensitivity_comparison.py
"""
import importlib.util
import os
import re
import sys
import tempfile

import matplotlib
matplotlib.use("Agg")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, os.path.join(PROJECT, "analysis"))

from utils import data_loading  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "analysis_8_1_sensitivity_comparison", os.path.join(PROJECT, "analysis", "analysis_8-1_sensitivity_comparison.py"))
comparison = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(comparison)

# What an analysis asks the loader for: (window build suffix, coverage rule, settings rule).
PRIMARY = ("", data_loading.PERIOD_COVERAGE, data_loading.SETTINGS_WITHIN_GUARDRAILS)
NO_CRITERION = ("", data_loading.PERIOD_COVERAGE, data_loading.NO_SETTINGS_CRITERION)
RECORD_REQUIRED = ("", data_loading.PERIOD_COVERAGE, data_loading.SETTINGS_RECORD_REQUIRED)
EACH_DAY = ("", data_loading.DAILY_COVERAGE, data_loading.SETTINGS_WITHIN_GUARDRAILS)
FILTER_070 = ("_box070", data_loading.PERIOD_COVERAGE, data_loading.SETTINGS_WITHIN_GUARDRAILS)
FILTER_090 = ("_box090", data_loading.PERIOD_COVERAGE, data_loading.SETTINGS_WITHIN_GUARDRAILS)
# The users of the hand-built cohort the stand-in loader returns for each (invented).
USERS = {PRIMARY: 40, NO_CRITERION: 46, RECORD_REQUIRED: 21, EACH_DAY: 33, FILTER_070: 52, FILTER_090: 27}

# What each comparison is pinned to: its output folder, the loader calls in drawing order, and the
# table labels in the same order. The labels and the folders are written out here, not read from
# the registry, because a report section reads them.
EXPECTED = {
    comparison.PUMP_SETTINGS: {
        "folder": "outputs/analysis_8_1_pump_settings_comparison",
        "calls": [PRIMARY, NO_CRITERION, RECORD_REQUIRED],
        "table_labels": ["Primary analysis", "Without the pump settings criterion", "With a pump settings record required"],
    },
    comparison.DAILY_GLUCOSE_COVERAGE: {
        "folder": "outputs/analysis_8_1_daily_glucose_coverage_comparison",
        "calls": [PRIMARY, EACH_DAY],
        "table_labels": ["Each period (primary analysis)", "Each period and each day of the window"],
    },
    comparison.SEGMENT_QUALITY_FILTER: {
        "folder": "outputs/analysis_8_1_across_segment_quality_filters_comparison",
        "calls": [FILTER_070, PRIMARY, FILTER_090],
        "table_labels": ["0.70 filter", "0.80 filter (primary analysis)", "0.90 filter"],
    },
}
NUMBER = re.compile(r"\d")
MARGIN = 5.0


def cohort(endpoints, users, seed):
    """One row per user with every endpoint's two periods. The ranges are cut from one split of
    the day so the stacked bars add up; the other endpoints are a base and a shifted second period."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(users):
        row = {"_userId": f"user_{seed}_{i}", "diagnosis_group": "type1"}
        for period, shift in (("seg1", 0.0), ("seg2", 3.0)):
            below_54, below_70 = rng.uniform(0, 1), rng.uniform(1, 4)
            above_250 = rng.uniform(2, 8)
            above_180 = above_250 + rng.uniform(10, 20) - shift
            row.update({f"tbr_very_low_{period}": below_54, f"tbr_{period}": below_70, f"tar_very_high_{period}": above_250,
                        f"tar_{period}": above_180, f"tir_{period}": 100 - below_70 - above_180,
                        f"hypo_events_{period}": float(rng.integers(0, 8)), f"mean_glucose_{period}": rng.normal(150 - shift, 12),
                        f"cv_{period}": rng.normal(33, 3)})
        rows.append(row)
    frame = pd.DataFrame(rows)
    assert all(first in frame.columns and second in frame.columns for _, first, second, _ in endpoints)
    return frame


def run_with_stand_in_loader(name, run_folder, suffix=""):
    """Run one comparison from `run_folder` with the transition loader replaced, writing to the
    comparison's own folder under it. Returns the table, the loader calls, the cohorts by what was
    asked for, the record of each saved figure, and Analysis 8-1."""
    analysis_8_1 = comparison.load_analysis_8_1()
    cohorts = {asked: cohort(analysis_8_1.ENDPOINTS, users, seed) for seed, (asked, users) in enumerate(USERS.items())}
    calls, saved = [], []

    def load_transition_endpoints(spark, suffix="", coverage_rule=data_loading.PERIOD_COVERAGE,
                                  settings_rule=data_loading.SETTINGS_WITHIN_GUARDRAILS):
        calls.append((suffix, coverage_rule, settings_rule))
        # a rule comparison run on another build gets the primary cohort: the test of such a run reads the calls only
        return cohorts.get((suffix, coverage_rule, settings_rule), cohorts[PRIMARY])

    loader, save = comparison.load_transition_endpoints, comparison.plt.savefig

    def record_then_save(path, *args, **kwargs):
        figure = comparison.plt.gcf()
        saved.append({
            "file": os.path.basename(path),
            "figure_texts": [text.get_text() for text in figure.texts],
            "suptitle": figure._suptitle,
            "panel_labels": [ax.get_title() for ax in figure.axes],
            "legend_entries": [entry.get_text() for legend in figure.legends for entry in legend.get_texts()]
                              + [entry.get_text() for ax in figure.axes if ax.get_legend() is not None for entry in ax.get_legend().get_texts()],
            "horizontal_lines": [sorted({round(float(line.get_ydata()[0]), 6) for line in ax.get_lines()
                                         if len(set(line.get_ydata())) == 1 and list(line.get_xdata()) == [0, 1]})
                                 for ax in figure.axes],
            "panel_texts": [text.get_text() for ax in figure.axes for text in ax.texts],
            "analysis_labels": [[label.get_text() for label in ax.get_xticklabels()] for ax in figure.axes],
            "pair_labels": [[label.get_text() for label in ax.get_xticklabels(minor=True)] for ax in figure.axes],
        })
        return save(path, *args, **kwargs)

    comparison.load_transition_endpoints = load_transition_endpoints
    comparison.plt.savefig = record_then_save
    started_in = os.getcwd()
    os.chdir(run_folder)
    try:
        table = comparison.run_analysis(object(), comparison=name, suffix=suffix)
    finally:
        os.chdir(started_in)
        comparison.load_transition_endpoints, comparison.plt.savefig = loader, save
    return table, calls, cohorts, saved, analysis_8_1


def check_comparison(name):
    expected = EXPECTED[name]
    figure_labels = [figure_label for figure_label, _, _ in comparison.COMPARISONS[name]["analyses"]]
    part_files = [comparison.PAIRED_DIFFERENCES_FILE.replace(".png", "_i.png"), comparison.PAIRED_DIFFERENCES_FILE.replace(".png", "_ii.png")]
    with tempfile.TemporaryDirectory() as run_folder:
        output_dir = os.path.join(run_folder, expected["folder"])
        os.makedirs(output_dir)
        leftover = os.path.join(output_dir, "left_by_an_earlier_run.csv")
        open(leftover, "w").close()
        table, calls, cohorts, saved, analysis_8_1 = run_with_stand_in_loader(name, run_folder)

        # one loader call per analysis: its window build and its rule, in the order drawn
        assert calls == expected["calls"], calls
        assert os.listdir(os.path.join(run_folder, "outputs")) == [os.path.basename(expected["folder"])], "one folder, the comparison's"
        assert not os.path.exists(leftover), "the run owns its output folder"
        assert sorted(os.listdir(output_dir)) == sorted(
            [comparison.PAIRED_DIFFERENCES_TABLE_FILE, comparison.STACKED_BARS_FILE] + part_files), os.listdir(output_dir)
        written = pd.read_csv(os.path.join(output_dir, comparison.PAIRED_DIFFERENCES_TABLE_FILE))
        assert list(written.columns) == comparison.TABLE_COLUMNS
        assert list(written["analysis"].drop_duplicates()) == expected["table_labels"]

    # one row per analysis and endpoint, in the order drawn, each the value of that cohort's Table 8.1a
    analyses = [table_label for _, table_label, _ in comparison.COMPARISONS[name]["analyses"]]
    assert analyses == expected["table_labels"], analyses
    endpoints = [endpoint for endpoint, _, _, _ in analysis_8_1.ENDPOINTS]
    assert list(table["analysis"]) == [label for label in analyses for _ in endpoints]
    assert list(table["endpoint"]) == endpoints * len(analyses)
    for label, asked in zip(analyses, expected["calls"]):
        parametric, _ = analysis_8_1.create_table_8_1a(cohorts[asked])
        rows = table[table["analysis"] == label].set_index("endpoint")
        assert set(rows["users"]) == {USERS[asked]}
        for _, printed in parametric.iterrows():
            row = rows.loc[printed["Endpoint"]]
            assert printed["Paired Diff Mean ± SD"].startswith(f"{row['mean_paired_difference']:.2f} ± "), (label, printed["Endpoint"])
            assert printed["Paired Diff 95% CI"] == f"[{row['ci_low']:.2f}, {row['ci_high']:.2f}]", (label, printed["Endpoint"])

    # the figures: no title, no statistic, plain legend words, the margin on time in range only
    assert [record["file"] for record in saved] == [comparison.STACKED_BARS_FILE] + part_files
    for record in saved:
        assert record["suptitle"] is None and record["figure_texts"] == [], record["file"]
    bars, part_i, part_ii = saved
    assert bars["panel_labels"] == [""], "the stacked bars carry no title"
    assert len(bars["legend_entries"]) == len(comparison.COLORS_STACKED_BAR)
    # under each pair of bars: the analysis on its two lines, then its users
    assert bars["pair_labels"] == [[f"{figure_label}\n(n={USERS[asked]})" for figure_label, asked in zip(figure_labels, expected["calls"])]]
    assert all(figure_label.count("\n") == 1 for figure_label in figure_labels), "the label under an analysis takes two lines"
    for part, names in ((part_i, endpoints[:4]), (part_ii, endpoints[4:])):
        assert [label.split(" ", 1)[1] for label in part["panel_labels"]] == names
        assert part["panel_texts"] == [], "nothing is written inside a panel"
        assert part["analysis_labels"] == [figure_labels] * 4, "one marker per analysis in every panel, in the order drawn"
        assert all(not NUMBER.search(entry.replace("95% confidence interval", "")) for entry in part["legend_entries"])
    assert part_i["legend_entries"] == [comparison.INTERVAL_LABEL, comparison.ZERO_LABEL, comparison.MARGIN_LABEL]
    assert part_ii["legend_entries"] == [comparison.INTERVAL_LABEL, comparison.ZERO_LABEL]
    assert part_i["horizontal_lines"] == [[-MARGIN, 0.0], [0.0], [0.0], [0.0]], part_i["horizontal_lines"]
    assert part_ii["horizontal_lines"] == [[0.0]] * 4, part_ii["horizontal_lines"]
    print(f"PASS: {name}: one cohort per analysis, the values of each Table 8.1a, and figures with no title and no "
          f"statistic, the margin on time in range only")


def test_every_comparison_reads_its_cohorts_and_draws_its_table_and_figures():
    assert sorted(comparison.COMPARISONS) == sorted(EXPECTED), "every registered comparison is pinned here"
    for name in EXPECTED:
        check_comparison(name)


def test_a_comparison_on_one_build_follows_the_build_of_the_run():
    for name in (comparison.PUMP_SETTINGS, comparison.DAILY_GLUCOSE_COVERAGE):
        assert comparison.builds_named(comparison.COMPARISONS[name]["analyses"]) == []
        with tempfile.TemporaryDirectory() as run_folder:
            _, calls, _, _, _ = run_with_stand_in_loader(name, run_folder, suffix="_box070")
            assert calls == [("_box070", coverage_rule, settings_rule) for _, coverage_rule, settings_rule in EXPECTED[name]["calls"]], calls
            folder = EXPECTED[name]["folder"].replace("analysis_8_1", "analysis_8_1_box070")
            assert os.listdir(os.path.join(run_folder, "outputs")) == [os.path.basename(folder)], os.listdir(os.path.join(run_folder, "outputs"))
    print("PASS: a comparison on one build reads the build of the run and writes beside that build's Analysis 8-1")


def test_the_comparison_across_window_builds_names_its_builds_and_refuses_a_build_of_the_run():
    analyses = comparison.COMPARISONS[comparison.SEGMENT_QUALITY_FILTER]["analyses"]
    assert comparison.builds_named(analyses) == ["_box070", "", "_box090"], comparison.builds_named(analyses)
    with tempfile.TemporaryDirectory() as run_folder:
        try:
            run_with_stand_in_loader(comparison.SEGMENT_QUALITY_FILTER, run_folder, suffix="_box070")
        except ValueError as error:
            assert "no suffix" in str(error), error
        else:
            raise AssertionError("a build of the run must be refused: the comparison reads the three builds itself")
        assert os.listdir(run_folder) == [], "nothing is written by a refused run"
    print("PASS: the comparison across the window builds names its builds and refuses a build of the run")


if __name__ == "__main__":
    test_every_comparison_reads_its_cohorts_and_draws_its_table_and_figures()
    test_a_comparison_on_one_build_follows_the_build_of_the_run()
    test_the_comparison_across_window_builds_names_its_builds_and_refuses_a_build_of_the_run()
    print("test_analysis_8_1_sensitivity_comparison: all checks passed")
