"""
=============================================================================
Analysis 8.1, sensitivity comparison: the primary analysis and its repetitions in one figure
FDA 510(k) Submission: Loop Autobolus Feature
=============================================================================

Objective: draw the primary analysis of the transition from temp basal to autobolus dosing beside
the repetitions of one sensitivity analysis, so the reader sees in one picture what the changed
criterion does to the result. Each repetition has its own run of Analysis 8.1 with its own tables
and figures; this script adds only what sets them side by side (MC, 2026-12-10: the sensitivity
results "should also include figures").

Inputs: the cohorts of Analysis 8.1, read through the loader it reads them through
(utils.data_loading.load_transition_endpoints), one per analysis of the comparison.
- pump_settings: the primary cohort, the cohort with no pump settings criterion, and the cohort
  with a settings record in effect required.
- daily_glucose_coverage: the primary cohort and the cohort whose every day of the window holds
  the day coverage floor (Test Methods Section 11.7).
- segment_quality_filter: the cohort of each window build, the 0.70, 0.80 (the primary analysis),
  and 0.90 filters. Its analyses name their own builds, so it runs once and takes no build suffix.

Outputs, in outputs/analysis_8_1{suffix}<the comparison's folder ending>/ (beside the folder of
Analysis 8.1 on the same build; the comparison of the window builds belongs to no one build and
its folder is outputs/analysis_8_1_across_segment_quality_filters_comparison/):
- figure_8_1_comparison_stacked_bars.png          mean time in each glucose range, a temp basal bar
                                                   beside an autobolus bar for each analysis
- figure_8_1_comparison_paired_differences_i.png  mean paired difference (autobolus minus temp basal)
- figure_8_1_comparison_paired_differences_ii.png with its 95% confidence interval, one panel per
                                                   endpoint and one marker per analysis: target and
                                                   safety (i), then high glucose and overall (ii)
- table_8_1_comparison_paired_differences.csv     the values the second figure draws, one row per
                                                   analysis and endpoint

The statistics are those of Analysis 8.1 (utils.statistics.compute_paired_statistics), so a drawn
value is the value of that analysis's Table 8.1a. No statistic is written on a figure (STYLE.md §4).
=============================================================================
"""

import importlib.util
import inspect
import os
import shutil

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.lines import Line2D

import utils.constants
from utils.constants import COLORS_PRIMARY, COLORS_STACKED_BAR, FONT
from utils.data_loading import DAILY_COVERAGE, NO_SETTINGS_CRITERION, SETTINGS_RECORD_REQUIRED, load_transition_endpoints
from utils.figures import connect_band_boundaries, full_page_figsize, stacked_bar_with_callouts
from utils.statistics import compute_paired_statistics

# Analysis 8.1 itself: its endpoints, its band means, and its non-inferiority margin are read from it, never copied.
ANALYSIS_8_1_FILE = "analysis_8-1_comparative_clinical_performance_and_safety_of_autobolus_vs_temporary_basal_dosing_strategies.py"

# The window builds of the segment quality filter, by the suffix of their tables
# (production_runs/run_all_boxes.py, BOX_CONFIGS): the 0.80 filter is the primary build.
FILTER_070_BUILD = "_box070"
PRIMARY_BUILD = ""
FILTER_090_BUILD = "_box090"

# The comparisons. Each names the ending of its output folder and its analyses in the order drawn: the label under
# the analysis in a figure (two lines), the label in the table, and the arguments of the transition
# loader that select its cohort (the primary diagnosis groups in each). The primary analysis is drawn
# first, except where the analyses have an order of their own (the filters, lowest to highest).
#
# The build an analysis reads is the build of the run (`suffix` of run_analysis) unless its loader
# arguments carry `suffix`: then it reads that build, whatever the run. A comparison whose analyses
# name their builds spans builds, so every one of its analyses names its build, it runs with no
# suffix, and its folder ending says "across" so that the folder reads as belonging to no one build.
PUMP_SETTINGS = "pump_settings"
DAILY_GLUCOSE_COVERAGE = "daily_glucose_coverage"
SEGMENT_QUALITY_FILTER = "segment_quality_filter"
COMPARISONS = {
    PUMP_SETTINGS: {
        "folder_ending": "_pump_settings_comparison",
        "analyses": [
            ("Primary\nanalysis", "Primary analysis", {}),
            ("Without the\ncriterion", "Without the pump settings criterion", {"settings_rule": NO_SETTINGS_CRITERION}),
            ("With a record\nrequired", "With a pump settings record required", {"settings_rule": SETTINGS_RECORD_REQUIRED}),
        ],
    },
    # Test Methods Section 11.7, the report's Appendix A.7: the table labels are that appendix's row labels
    DAILY_GLUCOSE_COVERAGE: {
        "folder_ending": "_daily_glucose_coverage_comparison",
        "analyses": [
            ("Each period\n(primary analysis)", "Each period (primary analysis)", {}),
            ("Each period\nand each day", "Each period and each day of the window", {"coverage_rule": DAILY_COVERAGE}),
        ],
    },
    # The report's Appendix A.1: one analysis per window build, named as that appendix names the builds
    SEGMENT_QUALITY_FILTER: {
        "folder_ending": "_across_segment_quality_filters_comparison",
        "analyses": [
            ("0.70\nfilter", "0.70 filter", {"suffix": FILTER_070_BUILD}),
            ("0.80 filter\n(primary analysis)", "0.80 filter (primary analysis)", {"suffix": PRIMARY_BUILD}),
            ("0.90\nfilter", "0.90 filter", {"suffix": FILTER_090_BUILD}),
        ],
    },
}
# The folder of Analysis 8.1 on a build is this name and the build's suffix; a comparison adds its ending.
OUTPUT_DIR = "outputs/analysis_8_1"

STACKED_BARS_FILE = "figure_8_1_comparison_stacked_bars.png"
PAIRED_DIFFERENCES_FILE = "figure_8_1_comparison_paired_differences.png"
PAIRED_DIFFERENCES_TABLE_FILE = "table_8_1_comparison_paired_differences.csv"
TABLE_COLUMNS = ["analysis", "endpoint", "users", "mean_paired_difference", "ci_low", "ci_high"]

# The drawing width of both figures, in inches. The report scales a picture to the text width, so
# this sets how large the text reads on the page; the height follows the page (full_page_figsize).
DRAWING_WIDTH_INCHES = 10.0

# The colour of an endpoint's markers: the colour of the glucose range it measures, and the brand
# colour for an endpoint that measures no range (STYLE.md §4). Keyed by the endpoint's first column.
ENDPOINT_COLOURS = {
    "tir_seg1": COLORS_STACKED_BAR["70-180"],
    "tbr_seg1": COLORS_STACKED_BAR["54-70"],
    "tbr_very_low_seg1": COLORS_STACKED_BAR["<54"],
    "hypo_events_seg1": COLORS_PRIMARY,
    "tar_seg1": COLORS_STACKED_BAR["180-250"],
    "tar_very_high_seg1": COLORS_STACKED_BAR[">250"],
    "mean_glucose_seg1": COLORS_PRIMARY,
    "cv_seg1": COLORS_PRIMARY,
}
TIME_IN_RANGE_COLUMN = "tir_seg1"
REFERENCE_LINE_COLOUR = "#888888"
ZERO_LABEL = "Zero"
MARGIN_LABEL = "Non-inferiority margin"
INTERVAL_LABEL = "Mean paired difference and its 95% confidence interval"


def load_analysis_8_1():
    """Analysis 8.1 as a module (its file name carries hyphens)."""
    analysis_dir = os.path.dirname(os.path.dirname(os.path.abspath(utils.constants.__file__)))
    spec = importlib.util.spec_from_file_location("analysis_8_1_for_comparison", os.path.join(analysis_dir, ANALYSIS_8_1_FILE))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def builds_named(analyses):
    """The window builds the analyses of a comparison name themselves (`suffix` in their loader
    arguments), in the order drawn; none for a comparison whose analyses read the build of the run."""
    return [arguments["suffix"] for _, _, arguments in analyses if "suffix" in arguments]


def load_cohorts(spark, analyses, suffix: str = ""):
    """The primary-group cohort of each analysis of a comparison, in the order drawn:
    [(figure label, table label, frame)]. An analysis reads the build of the run (`suffix`) unless
    its loader arguments name its own. The loader is called here by name, as Analysis 8.1's
    load_data calls it, so a change to it is seen as a change to this analysis."""
    return [(figure_label, table_label, load_transition_endpoints(spark, **{"suffix": suffix, **arguments}))
            for figure_label, table_label, arguments in analyses]


def create_paired_differences_table(cohorts, endpoints) -> pd.DataFrame:
    """One row per analysis and endpoint: the users with both periods, the mean paired difference
    (autobolus minus temp basal), and the bounds of its 95% confidence interval, unrounded."""
    rows = []
    for _, table_label, frame in cohorts:
        for name, first_period, second_period, _ in endpoints:
            statistics = compute_paired_statistics(frame[first_period], frame[second_period])
            rows.append({"analysis": table_label, "endpoint": name, "users": statistics["n_pairs"],
                         "mean_paired_difference": statistics["diff_mean"],
                         "ci_low": statistics["diff_ci_low"], "ci_high": statistics["diff_ci_hi"]})
    return pd.DataFrame(rows, columns=TABLE_COLUMNS)


def create_figure_stacked_bars(cohorts, range_means, output_path: str):
    """Mean time in each glucose range: for each analysis a temp basal bar beside an autobolus bar,
    the dosing strategy under each bar and the analysis with its users under the pair, as the
    by-group Figure 8.1c of Analysis 8.1 lays its pairs out. `range_means` is Analysis 8.1's own
    function of a cohort and a period."""
    strategies = [("Temp\nBasal", "seg1_mean"), ("Auto-\nbolus", "seg2_mean")]
    gap, width = 2.5, 0.7
    fig, ax = plt.subplots(figsize=full_page_figsize(DRAWING_WIDTH_INCHES))
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ticks, tick_labels, pair_ticks, pair_labels = [], [], [], []
    for k, (figure_label, _, frame) in enumerate(cohorts):
        positions = [k * gap, k * gap + 1]
        ticks += positions
        tick_labels += [name for name, _ in strategies]
        pair_ticks.append(sum(positions) / 2)
        pair_labels.append(f"{figure_label}\n(n={len(frame)})")
        tops = [stacked_bar_with_callouts(ax, x, range_means(frame, which), width, legend=(k == 0 and which == "seg1_mean"))
                for x, (_, which) in zip(positions, strategies)]
        connect_band_boundaries(ax, positions[0], positions[1], tops[0], tops[1], width)
    # the strategy under each bar on two lines; the analysis and its users below that, centred
    # under the pair (minor ticks, no mark)
    ax.set_xticks(ticks)
    ax.set_xticklabels(tick_labels, fontsize=FONT["tick"])
    ax.set_xticks(pair_ticks, minor=True)
    ax.set_xticklabels(pair_labels, minor=True, fontsize=FONT["tick"])
    ax.tick_params(axis="x", which="minor", length=0, pad=3.4 * FONT["tick"])
    ax.tick_params(axis="y", labelsize=FONT["tick"])
    ax.set_ylim(0, 100)
    ax.grid(axis="y", alpha=0.3)
    ax.set_ylabel("Percent Time (%)", fontsize=FONT["axis_label"])
    # the legend under the axes in one row, in the order the bands stack, so it takes no width from the bars
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles[::-1], labels[::-1], loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=len(handles),
              fontsize=FONT["legend"], frameon=False)
    # no title in the image: the caption carries it (MC, 2026-12-08)
    fig.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Saved: {output_path}")


def create_figure_paired_differences(table: pd.DataFrame, cohorts, endpoints, margin: float, output_path: str):
    """The mean paired difference of each endpoint with its 95% confidence interval, one panel per
    endpoint and one marker per analysis, in two 2×2 grids: target and safety (i), then high glucose
    and overall (ii). A line marks zero in every panel, and the negative of the non-inferiority
    margin in the panel of time in range. The values are those of `table`."""
    panel_labels = [f"({chr(97 + i)})" for i in range(len(endpoints))]
    positions = list(range(len(cohorts)))
    for part, part_slice in (("i", slice(0, 4)), ("ii", slice(4, 8))):
        fig, axes = plt.subplots(2, 2, figsize=full_page_figsize(DRAWING_WIDTH_INCHES))
        # the legend's marker is black: a panel's colour is that of its endpoint and says nothing more
        legend_entries = {INTERVAL_LABEL: Line2D([], [], marker="o", color="black", ms=9, lw=2.2)}
        for ax, panel_label, (name, first_period, _, unit) in zip(axes.flatten(), panel_labels[part_slice], endpoints[part_slice]):
            rows = table[table["endpoint"] == name].set_index("analysis")
            rows = rows.loc[[table_label for _, table_label, _ in cohorts]]
            means = rows["mean_paired_difference"].to_numpy(dtype=float)
            below, above = means - rows["ci_low"].to_numpy(dtype=float), rows["ci_high"].to_numpy(dtype=float) - means
            legend_entries[ZERO_LABEL] = ax.axhline(0, color=REFERENCE_LINE_COLOUR, lw=1.2, ls="-", zorder=1)
            if first_period == TIME_IN_RANGE_COLUMN:
                legend_entries[MARGIN_LABEL] = ax.axhline(-margin, color=REFERENCE_LINE_COLOUR, lw=1.2, ls=":", zorder=1)
            ax.errorbar(positions, means, yerr=[below, above], fmt="o", color=ENDPOINT_COLOURS[first_period],
                        ecolor=ENDPOINT_COLOURS[first_period], ms=9, lw=2.2, capsize=7, capthick=2.2, zorder=3)
            ax.set_xlim(-0.6, len(cohorts) - 0.4)
            ax.set_xticks(positions)
            ax.set_xticklabels([figure_label for figure_label, _, _ in cohorts], fontsize=FONT["tick"])
            ax.tick_params(axis="y", labelsize=FONT["tick"])
            ax.set_ylabel(f"Autobolus minus temp basal ({unit})", fontsize=FONT["axis_label"])
            # the panel label names the endpoint; the values are in the tables
            ax.set_title(f"{panel_label} {name}", fontsize=FONT["title"], fontweight="bold")
            ax.grid(axis="y", alpha=0.3)
        # one legend for the figure, under the panels: what a marker and each line mean
        ordered = [label for label in (INTERVAL_LABEL, ZERO_LABEL, MARGIN_LABEL) if label in legend_entries]
        fig.tight_layout(rect=(0, 0.05, 1, 1))
        fig.legend([legend_entries[label] for label in ordered], ordered, loc="lower center", ncol=len(ordered),
                   fontsize=FONT["legend"], frameon=False)
        path = output_path.replace(".png", f"_{part}.png")
        plt.savefig(path, dpi=300, bbox_inches="tight")
        plt.close()
        print(f"Saved: {path}")


def write_outputs(cohorts, analysis_8_1, output_dir: str) -> pd.DataFrame:
    """The table and the three figures of one comparison into output_dir, from its loaded cohorts."""
    os.makedirs(output_dir, exist_ok=True)
    for _, table_label, frame in cohorts:
        print(f"   {table_label}: {len(frame)} users")
    table = create_paired_differences_table(cohorts, analysis_8_1.ENDPOINTS)
    table.to_csv(os.path.join(output_dir, PAIRED_DIFFERENCES_TABLE_FILE), index=False)
    print("\n" + table.to_string(index=False))
    margin = inspect.signature(analysis_8_1.compute_non_inferiority).parameters["margin"].default
    create_figure_stacked_bars(cohorts, analysis_8_1._range_means, os.path.join(output_dir, STACKED_BARS_FILE))
    create_figure_paired_differences(table, cohorts, analysis_8_1.ENDPOINTS, margin, os.path.join(output_dir, PAIRED_DIFFERENCES_FILE))
    return table


def run_analysis(spark, comparison: str = PUMP_SETTINGS, suffix: str = "", output_dir=None) -> pd.DataFrame:
    entry = COMPARISONS[comparison]
    # A comparison that spans builds: every analysis names its build, and the run names none.
    named = builds_named(entry["analyses"])
    if named and (len(named) != len(entry["analyses"]) or suffix != ""):
        raise ValueError(f"the {comparison} comparison reads the window builds {named} itself: every one of its "
                         f"analyses names its build and it runs with no suffix, not {suffix!r}")
    if output_dir is None:
        output_dir = OUTPUT_DIR + suffix + entry["folder_ending"]
    print("=" * 60)
    print(f"Analysis 8.1, sensitivity comparison: {comparison}")
    print("=" * 60)
    analysis_8_1 = load_analysis_8_1()
    print("\n1. Loading the cohort of each analysis...")
    cohorts = load_cohorts(spark, entry["analyses"], suffix=suffix)
    # The analysis owns its output folder (STYLE.md §5).
    shutil.rmtree(output_dir, ignore_errors=True)
    print("\n2. The table and the figures...")
    table = write_outputs(cohorts, analysis_8_1, output_dir)
    print("\n" + "=" * 60)
    print("Analysis 8.1 sensitivity comparison complete")
    print("=" * 60)
    return table


def run_in_databricks(spark, suffix: str = "", comparison: str = PUMP_SETTINGS) -> pd.DataFrame:
    return run_analysis(spark, comparison=comparison, suffix=suffix)


if __name__ == "__main__":
    import argparse

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--comparison", default=PUMP_SETTINGS, choices=sorted(COMPARISONS),
                         help="the sensitivity analysis whose repetitions are drawn beside the primary analysis")
    _parser.add_argument("--suffix", default="",
                         help="source-table suffix of a window build, e.g. _box070; none for a comparison that spans the builds")
    _args, _ = _parser.parse_known_args()
    run_in_databricks(spark, suffix=_args.suffix, comparison=_args.comparison)  # type: ignore[name-defined]  # noqa: F821
