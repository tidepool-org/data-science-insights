"""Day boundary sensitivity of the user-days with and without meal announcement
(Test Methods Section 11.6; NMA decision D45; MC, 2026-12-04).

A day is the UTC date (decision D29), so it begins at a different local hour
for users in different time zones. This analysis states whether the paired
comparison of days without meal announcement against days with carbohydrate
entries depends on the hour a day begins. It repeats that comparison on the
cohort tables staged with the day beginning 3 and 6 hours after midnight UTC
(cohort_constants.DAY_BOUNDARY_SHIFT_HOURS; production_runs/
run_production_staging.py, step nma_day_boundary) and sets the results beside
the primary ones.

Stages, for each age cohort (data_loading.NMA_AGE_COHORTS) and each build (the
primary, then each shift):
  1. Read the build's cohort table (the snapshot under outputs/nma/, or the
     table when a Spark session is given), keep the analysis cohort and the
     age cohort, and restrict the comparator days to users with a day without
     a carbohydrate entry, exactly as analysis 8-1 does.
  2. Compute the paired statistics of every classification and endpoint with
     analysis 8-1's own function, so the primary rows equal Table 8.1a
     (expanded) value for value.
  3. Count the analyzed days and users, and the days and users of each
     classification and of the comparator.
  4. Draw the mean paired difference of every classification and endpoint
     with its 95% confidence interval under each build, from the comparison
     table of the cohort, so a drawn value is a value of that table.

Outputs (analysis/outputs/nma/analysis_11_6/<cohort>/):
  table_11_6_day_boundary_paired.csv      one row per build, classification, and endpoint: the paired
                                          statistics of analysis 8-1's Table 8.1a (expanded)
  table_11_6_day_boundary_comparison.csv  one row per classification and endpoint: the mean paired
                                          difference, its confidence interval, and the number of pairs
                                          under each build side by side, and each shift's change from
                                          the primary
  table_11_6_day_boundary_days.csv        one row per build and group of days: days and users
  figure_11_6_day_boundary_paired_differences_grid1_target_safety.png
  figure_11_6_day_boundary_paired_differences_grid2_hyper_overall.png
                                          the mean paired difference (days without meal announcement minus
                                          comparator days) with its 95% confidence interval: one panel per
                                          endpoint, the three classifications along the x axis, and one
                                          marker per build side by side within each classification. Time in
                                          range and low glucose first, then high glucose and overall. No
                                          statistic is written on a figure (STYLE.md section 4).

Run locally (no Spark) once the three snapshots are on disk:
  python analysis/analysis_nma_11-6_day_boundary_sensitivity.py
"""

import argparse
import importlib.util
import os
import shutil
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

try:
    _ANALYSIS_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _ANALYSIS_DIR = (
        "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
        "FDA_real_world_data/analysis"
    )
if _ANALYSIS_DIR not in sys.path:
    sys.path.insert(0, _ANALYSIS_DIR)

from utils import statistics  # noqa: E402
from utils.data_loading import (  # noqa: E402
    CATALOG,
    CLASSIFICATIONS,
    COMPARATOR_FLAG,
    COMPARATOR_LABEL,
    DAY_BOUNDARY_SHIFT_HOURS,
    NMA_ANALYSIS_READY_TABLE,
    analysis_dir,
    day_shift_suffix,
    load_nma_day_level,
    nma_snapshot_csv,
    prepare_nma_day_level,
    restrict_nma_comparator,
    NMA_AGE_COHORTS,
    select_nma_cohort,
)
from utils.diagnosis_series import MIN_USERS_PER_SERIES  # noqa: E402
from utils.figures import full_page_figsize  # noqa: E402
from utils.nma_plotting import (  # noqa: E402
    GRIDS,
    LABEL_FS,
    LEGEND_FS,
    MEAN_WITH_INTERVAL_YLABEL,
    TICK_FS,
    TITLE_FS,
    day_type_colors,
    endpoint_color,
)

# The primary build (no shift) first, then each shift.
BUILDS = (0,) + tuple(DAY_BOUNDARY_SHIFT_HOURS)
PAIRED_ANALYSIS_FILE = "analysis_nma_8-1_glycemic_outcomes_vs_carb_entry.py"
# The columns of the paired table set side by side in the comparison table.
COMPARED_COLUMNS = ("n_pairs", "diff_mean", "diff_ci_low", "diff_ci_hi")

# The figures of the mean paired differences (MC, 2026-12-10: the sensitivity results "should also
# include figures"). One file per grid of utils.nma_plotting.GRIDS, the grid's key at the end of its name.
PAIRED_DIFFERENCES_FIGURE_STEM = "figure_11_6_day_boundary_paired_differences"
FIGURE_DPI = 300                 # saved at this resolution with a tight bounding box (STYLE.md section 4)
DRAWING_WIDTH_INCHES = 10.0      # the drawing width; the height follows from the page (utils.figures.full_page_figsize)
# A build is told apart by the shape of its marker and by its place within a classification (left to
# right, the day beginning later), never by colour: the colour is the classification's shade of the
# endpoint's glucose range (utils.nma_plotting.day_type_colors). One shape per build, in the order of BUILDS.
BUILD_MARKERS = ("o", "s", "^")
BUILD_SPACING = 0.24             # the distance between the markers of two builds, in classifications
MARKER_SIZE = 9
MARKER_EDGE_COLOUR = "#333333"   # a thin dark edge, so the lightest shade of a range still reads
INTERVAL_LINE_WIDTH = 2.0
INTERVAL_CAP_SIZE = 4.5
# Fewer users than this with both kinds of days: a small open marker and no interval (STYLE.md
# section 4, "Support and small n"; the number is utils.diagnosis_series.MIN_USERS_PER_SERIES).
OPEN_MARKER_SIZE = 5
REFERENCE_LINE_COLOUR = "#888888"   # the zero line (STYLE.md section 4, reference lines)
SEPARATOR_COLOUR = "#DDDDDD"        # the light line between two classifications
LEGEND_MARKER_COLOUR = "#333333"    # the legend's markers are neutral: a panel's colour is that of its endpoint
# The words drawn. The y axis names the difference and its direction, then the encoding of the
# marker and its whisker in the words every PLN-1008 figure uses for it.
DIFFERENCE_AXIS_LABEL = "Days without meal announcement\nminus comparator days\n" + MEAN_WITH_INTERVAL_YLABEL
CLASSIFICATION_AXIS_LABEL = "Classification of the days\nwithout meal announcement"
ZERO_LABEL = "Zero"
FEW_USERS_LABEL = f"Fewer than {MIN_USERS_PER_SERIES} users (no interval)"
# The legend under the panels, in two centred rows: the builds, then the zero line and the open
# marker. The share of the figure's height kept free for both rows, and the height of one row.
LEGEND_HEIGHT_FRACTION = 0.07
LEGEND_ROW_HEIGHT_FRACTION = 0.028


def load_paired_analysis():
    """Analysis 8-1 as a module (its file name carries hyphens): the paired statistics are its."""
    path = os.path.join(_ANALYSIS_DIR, PAIRED_ANALYSIS_FILE)
    spec = importlib.util.spec_from_file_location("nma_paired_analysis", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build_label(day_shift_hours):
    """How a build is named in the tables: the hour of UTC at which its day begins."""
    return "primary (day begins 00:00 UTC)" if day_shift_hours == 0 else f"day begins {day_shift_hours:02d}:00 UTC"


def cohort_table_name(day_shift_hours):
    """The cohort table of a build: the production name, with the shift's suffix for a shifted build."""
    return NMA_ANALYSIS_READY_TABLE + day_shift_suffix(day_shift_hours)


def read_build(day_shift_hours, spark=None):
    """Stage 1, the read: the analysis cohort's rows of one build's cohort table."""
    table = cohort_table_name(day_shift_hours)
    if spark is not None:
        return load_nma_day_level(spark, f"{CATALOG}.{table}")
    path = nma_snapshot_csv(table)
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"no snapshot of {table} at {path}. The shifted cohort tables are staged by "
            "production_runs/run_production_staging.py, step nma_day_boundary, which writes each snapshot "
            "beside the primary's.")
    return prepare_nma_day_level(pd.read_csv(path), label=table)


def select_days(day_level, cohort):
    """Stage 1, the selection: the age cohort and the comparator restriction of analysis 8-1."""
    return restrict_nma_comparator(select_nma_cohort(day_level, cohort=cohort))


def paired_rows(days, day_shift_hours, contrasts_table):
    """Stage 2: analysis 8-1's paired statistics for one build, labelled with the build."""
    rows = contrasts_table(days, statistics)
    rows.insert(0, "build", build_label(day_shift_hours))
    rows.insert(0, "day_shift_hours", day_shift_hours)
    return rows


def day_counts(days, day_shift_hours):
    """Stage 3: the days and users analyzed, and those of each classification and of the comparator."""
    groups = [("analyzed days", None)] + [(label, flag) for flag, label in CLASSIFICATIONS] + [(COMPARATOR_LABEL, COMPARATOR_FLAG)]
    rows = []
    for label, flag in groups:
        of_group = days if flag is None else days[days[flag] == True]  # noqa: E712
        rows.append({"day_shift_hours": day_shift_hours, "build": build_label(day_shift_hours), "days_of": label,
                     "n_days": len(of_group), "n_users": of_group["_userId"].nunique()})
    return pd.DataFrame(rows)


def compare_builds(paired):
    """The builds side by side: one row per classification and endpoint, the compared columns of
    each build suffixed with its shift, and each shift's mean difference less the primary's."""
    keys = ["classification", "endpoint", "label"]
    wide = None
    for day_shift_hours in BUILDS:
        of_build = paired[paired["day_shift_hours"] == day_shift_hours][keys + list(COMPARED_COLUMNS)]
        of_build = of_build.rename(columns={column: f"{column}_shift_{day_shift_hours}h" for column in COMPARED_COLUMNS})
        wide = of_build if wide is None else wide.merge(of_build, on=keys, how="outer", validate="one_to_one")
    for day_shift_hours in BUILDS[1:]:
        wide[f"diff_mean_change_shift_{day_shift_hours}h"] = (
            wide[f"diff_mean_shift_{day_shift_hours}h"] - wide["diff_mean_shift_0h"])
    return wide


def build_legend_label(day_shift_hours):
    """How a build is named in a figure's legend: the hour of UTC at which its day begins."""
    label = f"Day begins {day_shift_hours:02d}:00 UTC"
    return label + " (primary analysis)" if day_shift_hours == 0 else label


def marker_position(classification_number, day_shift_hours):
    """Where a build's marker sits on the x axis: the classification's place (0, 1, 2 in the order of
    CLASSIFICATIONS), with the builds side by side around it in the order of BUILDS."""
    return classification_number + (BUILDS.index(day_shift_hours) - (len(BUILDS) - 1) / 2) * BUILD_SPACING


def draw_paired_differences_panel(ax, comparison, endpoint, panel_label):
    """Stage 4, one endpoint: for each classification, the mean paired difference under each build as
    a marker with its 95% confidence interval as a whisker, read from the comparison table's own
    columns. A classification and build with fewer than MIN_USERS_PER_SERIES users with both kinds of
    days is a small open marker with no interval. Returns whether such a marker was drawn."""
    rows = comparison[comparison["endpoint"] == endpoint].set_index("classification")
    colours = day_type_colors(endpoint)
    drew_open_marker = False
    ax.axhline(0, color=REFERENCE_LINE_COLOUR, lw=1.2, zorder=1)
    for classification_number, (_, classification) in enumerate(CLASSIFICATIONS):
        row = rows.loc[classification]
        for day_shift_hours, marker in zip(BUILDS, BUILD_MARKERS):
            mean = row[f"diff_mean_shift_{day_shift_hours}h"]
            if pd.isna(mean):          # no user with both kinds of days under this build
                continue
            x = marker_position(classification_number, day_shift_hours)
            if row[f"n_pairs_shift_{day_shift_hours}h"] >= MIN_USERS_PER_SERIES:
                below = mean - row[f"diff_ci_low_shift_{day_shift_hours}h"]
                above = row[f"diff_ci_hi_shift_{day_shift_hours}h"] - mean
                ax.errorbar([x], [mean], yerr=[[below], [above]], fmt=marker, color=colours[classification],
                            ecolor=colours[classification], mec=MARKER_EDGE_COLOUR, mew=0.8, ms=MARKER_SIZE,
                            lw=INTERVAL_LINE_WIDTH, capsize=INTERVAL_CAP_SIZE, capthick=INTERVAL_LINE_WIDTH, zorder=3)
            else:
                ax.plot([x], [mean], marker, mfc="none", mec=colours[classification], mew=1.4, ms=OPEN_MARKER_SIZE, zorder=3)
                drew_open_marker = True
    for boundary in range(1, len(CLASSIFICATIONS)):
        ax.axvline(boundary - 0.5, color=SEPARATOR_COLOUR, lw=0.8, zorder=0)
    ax.set_xlim(-0.5, len(CLASSIFICATIONS) - 0.5)
    ax.set_xticks(range(len(CLASSIFICATIONS)))
    ax.set_xticklabels([classification for _, classification in CLASSIFICATIONS], fontsize=TICK_FS)
    ax.tick_params(axis="x", length=0)
    ax.grid(axis="y", alpha=0.3)
    # the panel label names the endpoint in the colour of its glucose range; the values are in the tables
    ax.set_title(panel_label, fontsize=TITLE_FS, color=endpoint_color(endpoint))
    return drew_open_marker


def make_paired_difference_figures(comparison):
    """Stage 4: the mean paired differences of one cohort's comparison table as two 2x2 grids of
    endpoints (time in range and low glucose; high glucose and overall). Returns {file name: figure}.

    The classifications run along the x axis and the builds sit side by side within each, so the
    markers next to one another differ only in the hour the day begins: that is the contrast this
    analysis makes. The legend under the panels names the shape of each build in its first row, and
    the zero line and the open marker (where one is drawn) in its second."""
    figures = {}
    for grid_key, grid_endpoints in GRIDS:
        fig, axes = plt.subplots(2, 2, figsize=full_page_figsize(DRAWING_WIDTH_INCHES))
        drew_open_marker = False
        for ax, (endpoint, panel_label) in zip(axes.ravel(), grid_endpoints):
            drew_open_marker |= draw_paired_differences_panel(ax, comparison, endpoint, panel_label)
        # the difference and its direction beside the left panels, the classifications under the bottom ones
        for ax in axes[:, 0]:
            ax.set_ylabel(DIFFERENCE_AXIS_LABEL, fontsize=LABEL_FS)
        for ax in axes[-1, :]:
            ax.set_xlabel(CLASSIFICATION_AXIS_LABEL, fontsize=LABEL_FS)
        build_entries = [Line2D([], [], marker=marker, ls="none", color=LEGEND_MARKER_COLOUR, ms=MARKER_SIZE,
                                label=build_legend_label(day_shift_hours))
                         for day_shift_hours, marker in zip(BUILDS, BUILD_MARKERS)]
        other_entries = [Line2D([], [], color=REFERENCE_LINE_COLOUR, lw=1.2, label=ZERO_LABEL)]
        if drew_open_marker:
            other_entries.append(Line2D([], [], marker="o", ls="none", mfc="none", mec=LEGEND_MARKER_COLOUR, mew=1.4,
                                        ms=OPEN_MARKER_SIZE, label=FEW_USERS_LABEL))
        # no title in the image: the caption carries it (MC, 2026-12-08). The legend sits under the panels.
        fig.tight_layout(rect=(0, LEGEND_HEIGHT_FRACTION, 1, 1))
        fig.legend(handles=build_entries, loc="lower center", bbox_to_anchor=(0.5, LEGEND_ROW_HEIGHT_FRACTION),
                   ncol=len(build_entries), fontsize=LEGEND_FS, frameon=False)
        fig.legend(handles=other_entries, loc="lower center", bbox_to_anchor=(0.5, 0.0),
                   ncol=len(other_entries), fontsize=LEGEND_FS, frameon=False)
        figures[f"{PAIRED_DIFFERENCES_FIGURE_STEM}_{grid_key}.png"] = fig
    return figures


def write_paired_difference_figures(comparison, output_dir):
    """Save the figures of one cohort's comparison table beside it and return their file names."""
    figures = make_paired_difference_figures(comparison)
    for file_name, fig in figures.items():
        fig.savefig(os.path.join(output_dir, file_name), dpi=FIGURE_DPI, bbox_inches="tight")
        plt.close(fig)
    return list(figures)


def run(spark=None, output_root=None):
    """Every cohort and build; the tables and figures under outputs/nma/analysis_11_6/<cohort>/."""
    if output_root is None:
        output_root = os.path.join(analysis_dir(), "outputs", "nma", "analysis_11_6")
    contrasts_table = load_paired_analysis().contrasts_table
    day_level = {day_shift_hours: read_build(day_shift_hours, spark) for day_shift_hours in BUILDS}
    for cohort in NMA_AGE_COHORTS:
        output_dir = os.path.join(output_root, cohort)
        shutil.rmtree(output_dir, ignore_errors=True)
        if select_nma_cohort(day_level[BUILDS[0]], cohort=cohort).empty:   # age unknown, in the synthetic data
            print(f"[day boundary sensitivity] {cohort}: no user-days in this age group, nothing written")
            continue
        os.makedirs(output_dir)
        paired, counts = [], []
        for day_shift_hours in BUILDS:
            days = select_days(day_level[day_shift_hours], cohort)
            paired.append(paired_rows(days, day_shift_hours, contrasts_table))
            counts.append(day_counts(days, day_shift_hours))
        paired = pd.concat(paired, ignore_index=True)
        paired.to_csv(os.path.join(output_dir, "table_11_6_day_boundary_paired.csv"), index=False)
        comparison = compare_builds(paired)
        comparison.to_csv(os.path.join(output_dir, "table_11_6_day_boundary_comparison.csv"), index=False)
        pd.concat(counts, ignore_index=True).to_csv(os.path.join(output_dir, "table_11_6_day_boundary_days.csv"), index=False)
        # the figures draw the frame the comparison table was just written from
        figure_files = write_paired_difference_figures(comparison, output_dir)
        print(f"[day boundary sensitivity] {cohort}: three tables and {len(figure_files)} figures written to {output_dir}")


def main(spark=None):
    """The entry point the analysis drivers call."""
    run(spark)


if __name__ == "__main__":
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--output_root", default=None)
    _args, _ = _parser.parse_known_args()
    try:
        _spark = spark  # type: ignore[name-defined]  # noqa: F821
    except NameError:
        _spark = None
    run(_spark, output_root=_args.output_root)
