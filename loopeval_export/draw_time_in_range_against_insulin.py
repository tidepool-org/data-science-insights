"""Time in range against the day's insulin, recorded and simulated, for a PLN-1008 export (local).

PLN-1008's Figure 8.3e places each day at the rank of its total daily insulin among the
person's own days and draws the mean time in range along that axis for each kind of day: time
in range falls as the day's insulin rises, and it falls further on days with no carb entry.
This script redraws that figure for the people of an export bundle and adds the simulator's
line: the person's carb-entry days replayed without the announcement.

The figure serves two goals that are kept apart. The first is the recorded within-person
effect of not announcing, which reads recorded days only and takes nothing from the replay.
The second is how well LoopEval predicts that effect. Each goal has its own days and its own
insulin axis, and two fits are made:

    recorded days alone   Within a person and at the same insulin, is time in range lower on
                          recorded no-announcement days than on recorded carb-entry days? The
                          days are every eligible day of every person of the bundle, whether
                          or not the person has been replayed, with the time in range and the
                          total daily insulin of PLN-1008's day table (each person's
                          `nma_days.csv`). A day's position is the percentile of its insulin
                          within the person's eligible days of the exported window. No replayed
                          day enters, and no day enters twice. This is the estimate of the
                          first goal.
    all three lines       The days are the scored days of the replayed people (the day table
                          of score_meal_announcement.py), and the insulin of every line is the
                          insulin of the replay's trace: the recorded delivery for a recorded
                          day and the replay's delivery for a replayed day. A day's position is
                          the percentile of its insulin within the person's scored recorded
                          days. The trace's account of a recorded day's insulin differs from the
                          day table's on some days, so a replayed day placed against the day
                          table's insulin would sit too far to the right and the replay would
                          look better than it is; the three lines are therefore all placed by
                          the trace's account. The fit gives
                          the recorded effect again, LoopEval's predicted effect (the person's
                          carb-entry days replayed unannounced against recorded carb-entry days
                          of the same insulin), and LoopEval's error (replayed unannounced days
                          against recorded no-announcement days of the same insulin). One fit
                          gives all three, so the error equals the predicted effect minus the
                          recorded effect in every bin; three separate fits would each weight
                          the people differently and would not add up. The replayed people's
                          carb-entry days enter this fit twice, once as recorded and once as
                          replayed, placed by different insulin; the model treats them as
                          separate days, which ignores that the two values of one day move
                          together and so makes the intervals wider, not narrower.

A person supplies many days, and people differ in their overall level far more than the lines
differ from each other. Each model is of the day's time in range with one fixed mean per line
and insulin bin and a random intercept per person (restricted maximum likelihood). The random
intercept takes each person's own level out, and a line drawn from only some of the people is
adjusted for which people those are. The interval of a single line still carries the
uncertainty of the overall level, which the lines share, so two lines can differ clearly while
their intervals overlap. The difference between two lines is therefore drawn in its own panel
with its own 95% interval, in each bin and over all bins (a model with one difference and the
insulin bin as a factor).

The top panel draws the three lines of the second fit, so its lines are those of the scored
days.

Difference from Figure 8.3e: the person's days are those of the exported window, where the
report ranks over every eligible day of the person's record.

Read:     the export bundle (each person's `nma_days.csv`) and outcomes_by_day.csv, written by
          score_meal_announcement.py.
Do:       place the days of each fit on the person's insulin percentile, make the two fits,
          and take their differences.
Produce:  in the output folder
            time_in_range_against_insulin_percentile.png
            time_in_range_against_insulin_percentile.csv    the plotted means, with each bin's
                                                            plain mean over days beside them
            differences_between_lines.csv                   the differences of each fit in each bin and
                                                            over all bins, with intervals

Run (house interpreter):
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        loopeval_export/draw_time_in_range_against_insulin.py <bundle folder> \\
        --day-table <outcomes_by_day.csv> --output-folder <folder> [--bins 10]
"""

import argparse
import os

# The mixed models work on many small matrices, one per person. Multi-threaded linear algebra
# on them is far slower than one thread when other programs are using the cores, so one thread
# is asked for before numpy is loaded (a setting already in the environment is kept).
for thread_setting in ["OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"]:
    os.environ.setdefault(thread_setting, "1")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt            # noqa: E402
import numpy as np                         # noqa: E402
import pandas as pd                        # noqa: E402
import statsmodels.formula.api as smf      # noqa: E402
from scipy import stats                    # noqa: E402

import replay_transition_strategies as transition_replay   # noqa: E402  (the folder listing)
import score_meal_announcement as scorer                    # noqa: E402  (the names of the day kinds, sources, and outcomes)

# =============================================================================
# Constants
# =============================================================================
TIME_IN_RANGE = "percent_time_in_range_70_180"
INSULIN = scorer.INSULIN_OUTCOME
DEFAULT_NUMBER_OF_BINS = 10

# The lines: name -> (kind of day, source of time in range and of the day's insulin, label, colour, line style).
RECORDED_NO_ANNOUNCEMENT = "recorded_no_announcement"
RECORDED_CARB_ENTRY = "recorded_carb_entry"
SIMULATED_UNANNOUNCED = "simulated_unannounced"
LINES = {
    RECORDED_NO_ANNOUNCEMENT: (scorer.NO_ANNOUNCEMENT, scorer.RECORDED, "Recorded days with no carb entry and no manual bolus", "#2E6F53", "-"),
    RECORDED_CARB_ENTRY: (scorer.CARB_ENTRY, scorer.RECORDED, "Recorded carb-entry days", "#8C8C8C", "-"),
    SIMULATED_UNANNOUNCED: (scorer.CARB_ENTRY, scorer.replay.UNANNOUNCED, "Carb-entry days replayed without the announcement (LoopEval)", "#627CFF", "--"),
}

# The two sets of days a fit can read.
#   eligible days of the bundle   every eligible day of every person, with the time in range and
#                                 insulin of PLN-1008's day table; nothing from a replay.
#   scored days of the replays    the days scored by score_meal_announcement.py, with the insulin
#                                 of the replay's trace for the recorded and the replayed day alike.
ELIGIBLE_DAYS_OF_BUNDLE = "eligible days of the bundle"
SCORED_DAYS_OF_REPLAYS = "scored days of the replays"

# The fits: name -> (the days read, the lines whose days are fitted together, {difference: (the line taken, the line it is taken from)}).
#   recorded days alone   the recorded effect of not announcing at equal insulin. Recorded days
#                         only: nothing from the replay enters this fit.
#   all three lines       the same recorded effect, LoopEval's predicted effect, and LoopEval's
#                         error, from one fit, so that the error is exactly the predicted
#                         effect minus the recorded effect in every bin. The replayed people's
#                         carb-entry days enter this fit twice, once as recorded and once as
#                         replayed, and the model treats them as separate days.
RECORDED_ALONE = "recorded_days_alone"
RECORDED_EFFECT = "recorded"
PREDICTED_EFFECT = "predicted"
ERROR_OF_PREDICTION = "error"
FITS = {
    "recorded days alone": (ELIGIBLE_DAYS_OF_BUNDLE, [RECORDED_NO_ANNOUNCEMENT, RECORDED_CARB_ENTRY],
                            {RECORDED_ALONE: (RECORDED_NO_ANNOUNCEMENT, RECORDED_CARB_ENTRY)}),
    "all three lines": (SCORED_DAYS_OF_REPLAYS, [RECORDED_NO_ANNOUNCEMENT, RECORDED_CARB_ENTRY, SIMULATED_UNANNOUNCED],
                        {RECORDED_EFFECT: (RECORDED_NO_ANNOUNCEMENT, RECORDED_CARB_ENTRY),
                         PREDICTED_EFFECT: (SIMULATED_UNANNOUNCED, RECORDED_CARB_ENTRY),
                         ERROR_OF_PREDICTION: (SIMULATED_UNANNOUNCED, RECORDED_NO_ANNOUNCEMENT)}),
}
# The fit whose means are drawn as the lines of the top panel.
FIT_OF_DRAWN_LINES = "all three lines"

# How each difference is drawn: name -> (label, colour).
DIFFERENCE_STYLES = {
    RECORDED_EFFECT: ("Recorded: no-announcement days minus carb-entry days", "#2E6F53"),
    PREDICTED_EFFECT: ("LoopEval: carb-entry days replayed unannounced minus recorded carb-entry days", "#627CFF"),
    ERROR_OF_PREDICTION: ("LoopEval's predicted effect minus the recorded effect", "#627CFF"),
}
# The panels below the lines: (axis label, the differences drawn in the panel).
DIFFERENCE_PANELS = [
    ("Effect of not announcing\nat equal insulin\n(percentage points)", [RECORDED_EFFECT, PREDICTED_EFFECT]),
    ("LoopEval's error\n(replayed unannounced minus\nrecorded no-announcement days,\npercentage points)", [ERROR_OF_PREDICTION]),
]
# Two differences in one panel are drawn this far either side of the bin centre, in percentile points.
OFFSET_WITHIN_BIN = 1.2
# The share of a difference panel's height added below the points for each entry of its legend.
ROOM_FOR_EACH_LEGEND_ENTRY = 0.28

# The columns of nma_days.csv read for the recorded lines.
ELIGIBLE_COLUMN = "is_eligible"
RECORDED_INSULIN_COLUMN = "tdd_units"
RECORDED_TIME_IN_RANGE_COLUMN = "tir"

# A bin's mean or difference is drawn when each line in it holds at least this many days.
MINIMUM_DAYS_PER_BIN = 10

# The half-width of a 95% interval in standard errors.
STANDARD_ERRORS_IN_INTERVAL = 1.96

ALL_BINS = "all bins"
TIME_IN_RANGE_GRID_STEP = 5
REFERENCE_LINE_COLOUR = "#555555"
FIGURE_DPI = 300
FONT_SIZE = 11


# =============================================================================
# Placing days on the person's insulin percentile
# =============================================================================
def percentile_within_recorded_days(values, recorded_insulin_of_person):
    """The share (0 to 100) of the person's recorded days whose insulin is at or below each value."""
    reference = np.sort(np.asarray(recorded_insulin_of_person, dtype=float))
    return 100.0 * np.searchsorted(reference, np.asarray(values, dtype=float), side="right") / len(reference)


def read_eligible_days_of_bundle(bundle_folder):
    """Every eligible day of every person of the bundle: the person, the kind of day, the insulin, and the time in range."""
    tables = []
    for person_folder in transition_replay.list_person_folders(bundle_folder):
        days = pd.read_csv(os.path.join(person_folder, "nma_days.csv"))
        as_boolean = lambda column: days[column].astype(str).str.lower() == "true"   # noqa: E731
        kind = np.where(as_boolean(scorer.NO_ANNOUNCEMENT_COLUMN), scorer.NO_ANNOUNCEMENT,
                        np.where(as_boolean(scorer.CARB_ENTRY_COLUMN), scorer.CARB_ENTRY, scorer.OTHER_DAY))
        table = pd.DataFrame({"alias": os.path.basename(person_folder), "kind": kind,
                              "insulin": days[RECORDED_INSULIN_COLUMN], "time_in_range": days[RECORDED_TIME_IN_RANGE_COLUMN]})
        tables.append(table[as_boolean(ELIGIBLE_COLUMN)].dropna(subset=["insulin", "time_in_range"]))
    return pd.concat(tables, ignore_index=True)


def with_insulin_bin(placed_days, number_of_bins):
    """The placed days with the bin of each day's insulin percentile."""
    bin_edges = np.linspace(0, 100, number_of_bins + 1)
    placed_days["bin"] = np.clip(np.digitize(placed_days["insulin_percentile"].values, bin_edges[1:-1], right=True), 0, number_of_bins - 1)
    return placed_days


def place_eligible_days(eligible_days, number_of_bins):
    """The recorded lines from every eligible day of the bundle: each day at the percentile of its insulin within the person's eligible days."""
    tables = []
    for alias, person_days in eligible_days.groupby("alias"):
        for name in [RECORDED_NO_ANNOUNCEMENT, RECORDED_CARB_ENTRY]:
            of_kind = person_days[person_days["kind"] == LINES[name][0]]
            tables.append(pd.DataFrame({"line": name, "alias": alias, "time_in_range": of_kind["time_in_range"].values,
                                        "insulin_percentile": percentile_within_recorded_days(of_kind["insulin"].values, person_days["insulin"].values)}))
    return with_insulin_bin(pd.concat(tables, ignore_index=True), number_of_bins)


def place_scored_days(scored_days, number_of_bins):
    """All three lines from the scored days of the replays: each day at the percentile of its insulin within the person's scored recorded days.

    Every insulin value is the trace's: the recorded delivery for a recorded day, the replay's
    delivery for a replayed day, and the person's recorded delivery on every scored day as the
    reference both are read against.
    """
    tables = []
    for alias, person_days in scored_days.groupby("alias"):
        recorded_insulin = person_days[f"{scorer.RECORDED}_{INSULIN}"].dropna().values
        for name, (kind, source, _label, _colour, _style) in LINES.items():
            of_kind = person_days[person_days["kind"] == kind].dropna(subset=[f"{source}_{INSULIN}", f"{source}_{TIME_IN_RANGE}"])
            tables.append(pd.DataFrame({"line": name, "alias": alias, "time_in_range": of_kind[f"{source}_{TIME_IN_RANGE}"].values,
                                        "insulin_percentile": percentile_within_recorded_days(of_kind[f"{source}_{INSULIN}"].values, recorded_insulin)}))
    return with_insulin_bin(pd.concat(tables, ignore_index=True), number_of_bins)


# =============================================================================
# The two models
# =============================================================================
def interval_of(estimate, standard_error):
    return estimate - STANDARD_ERRORS_IN_INTERVAL * standard_error, estimate + STANDARD_ERRORS_IN_INTERVAL * standard_error


def fit_lines(placed_days, lines, differences, number_of_bins):
    """Fit the days of the given lines together and return each difference (taken minus reference) in each bin and over all bins.

    Two models, each with a random intercept per person: one fixed mean per line and bin, for
    the differences in each bin; and one fixed level per line with the bin as a factor, for the
    differences over all bins. Returns the rows of the differences (one table for all of them)
    and the per-bin model's mean and standard error of each line and bin.
    """
    days = placed_days[placed_days["line"].isin(lines)].copy()
    days["cell"] = days["line"] + "__" + days["bin"].astype(str)
    bin_centres = (np.arange(number_of_bins) + 0.5) * 100 / number_of_bins
    days_in_cell = days.groupby("cell").size()
    days_of_line = days.groupby("line").size()

    by_bin = smf.mixedlm("time_in_range ~ 0 + C(cell)", days, groups=days["alias"]).fit(reml=True)
    over_all_bins = smf.mixedlm("time_in_range ~ 0 + C(line) + C(bin)", days, groups=days["alias"]).fit(reml=True)

    def difference_of(fit, taken, reference):
        """A difference of two fixed effects of a fit with its standard error."""
        covariance = fit.cov_params()
        difference = fit.params[taken] - fit.params[reference]
        return difference, np.sqrt(covariance.loc[taken, taken] + covariance.loc[reference, reference] - 2 * covariance.loc[taken, reference])

    rows = []
    for name, (taken_line, reference_line) in differences.items():
        for bin_position in range(number_of_bins):
            taken, reference = f"C(cell)[{taken_line}__{bin_position}]", f"C(cell)[{reference_line}__{bin_position}]"
            if taken not in by_bin.params or reference not in by_bin.params:
                continue
            difference, standard_error = difference_of(by_bin, taken, reference)
            lower, upper = interval_of(difference, standard_error)
            rows.append({"difference_name": name, "bin": bin_centres[bin_position], "difference": difference, "interval_lower": lower, "interval_upper": upper,
                         "p_value": np.nan,
                         "fewest_days_in_a_line": int(min(days_in_cell[f"{taken_line}__{bin_position}"], days_in_cell[f"{reference_line}__{bin_position}"]))})
        difference, standard_error = difference_of(over_all_bins, f"C(line)[{taken_line}]", f"C(line)[{reference_line}]")
        lower, upper = interval_of(difference, standard_error)
        rows.append({"difference_name": name, "bin": ALL_BINS, "difference": difference, "interval_lower": lower, "interval_upper": upper,
                     "p_value": 2 * stats.norm.sf(abs(difference / standard_error)),
                     "fewest_days_in_a_line": int(min(days_of_line[taken_line], days_of_line[reference_line]))})
    table = pd.DataFrame(rows)
    table["people"] = days["alias"].nunique()
    table["between_person_standard_deviation"] = float(np.sqrt(over_all_bins.cov_re.iloc[0, 0]))
    table["day_to_day_standard_deviation"] = float(np.sqrt(over_all_bins.scale))

    cell_means = {}
    for name in lines:
        for bin_position in range(number_of_bins):
            parameter = f"C(cell)[{name}__{bin_position}]"
            if parameter in by_bin.params:
                cell_means[(name, bin_position)] = (by_bin.params[parameter], by_bin.bse[parameter])
    return table, cell_means


def summarize_lines(placed_days, cell_means, number_of_bins):
    """One row per line and bin: the model's mean and 95% interval, the plain mean over days, and the days and people behind it."""
    bin_centres = (np.arange(number_of_bins) + 0.5) * 100 / number_of_bins
    rows = []
    for name in LINES:
        line_days = placed_days[placed_days["line"] == name]
        for bin_position in range(number_of_bins):
            in_bin = line_days[line_days["bin"] == bin_position]
            mean, standard_error = cell_means.get((name, bin_position), (np.nan, np.nan))
            lower, upper = interval_of(mean, standard_error)
            rows.append({"line": name, "insulin_percentile_bin_centre": bin_centres[bin_position], "mean_time_in_range": mean,
                         "interval_lower": lower, "interval_upper": upper, "plain_mean_over_days": in_bin["time_in_range"].mean(),
                         "days": len(in_bin), "people": in_bin["alias"].nunique(), "days_of_line": len(line_days)})
    return pd.DataFrame(rows)


# =============================================================================
# Figure
# =============================================================================
INSULIN_AXIS_LABEL = "Day's insulin as a percentile of the person's scored recorded days (%)"


def draw(summary, differences, placed_days, output_path, axis_label=INSULIN_AXIS_LABEL):
    """Top: the three lines. Below: one panel per entry of DIFFERENCE_PANELS, each difference in each bin with its interval and over all bins."""
    figure, axes = plt.subplots(1 + len(DIFFERENCE_PANELS), 1, figsize=(9.5, 6 + 2.8 * len(DIFFERENCE_PANELS)), sharex=True,
                                gridspec_kw={"height_ratios": [5] + [2.4] * len(DIFFERENCE_PANELS)})
    axis = axes[0]
    for level in range(0, 101, TIME_IN_RANGE_GRID_STEP):
        axis.axhline(level, color="#000000", linewidth=0.4, alpha=0.15 if level % 10 else 0.3, zorder=0)
    for name, (_kind, _source, label, colour, style) in LINES.items():
        line_days = placed_days[placed_days["line"] == name]
        axis.scatter(line_days["insulin_percentile"], line_days["time_in_range"], s=5, color=colour, linewidths=0, alpha=0.12, zorder=2)
        rows = summary[(summary["line"] == name) & (summary["days"] >= MINIMUM_DAYS_PER_BIN)]
        axis.plot(rows["insulin_percentile_bin_centre"], rows["mean_time_in_range"], style, marker="o", color=colour, linewidth=2, markersize=5, zorder=5,
                  label=f"{label} ({len(line_days):,} days of {line_days['alias'].nunique()} people)")
    axis.set_ylim(0, 100)
    axis.set_yticks(range(0, 101, 10))
    axis.set_ylabel("Time 70-180 mg/dL (%)", fontsize=FONT_SIZE)
    axis.legend(loc="lower left", fontsize=FONT_SIZE - 2, framealpha=0.9)

    for axis, (panel_label, names) in zip(axes[1:], DIFFERENCE_PANELS):
        axis.axhline(0, color=REFERENCE_LINE_COLOUR, linewidth=1.0, zorder=1)
        offsets = np.linspace(-OFFSET_WITHIN_BIN, OFFSET_WITHIN_BIN, len(names)) if len(names) > 1 else [0.0]
        for name, offset in zip(names, offsets):
            label, colour = DIFFERENCE_STYLES[name]
            of_name = differences[differences["difference_name"] == name]
            over_all_bins = of_name[of_name["bin"] == ALL_BINS].iloc[0]
            by_bin = of_name[(of_name["bin"] != ALL_BINS) & (of_name["fewest_days_in_a_line"] >= MINIMUM_DAYS_PER_BIN)]
            centres = by_bin["bin"].astype(float) + offset
            label += f"\nover all bins {over_all_bins['difference']:+.1f} ({over_all_bins['interval_lower']:+.1f} to {over_all_bins['interval_upper']:+.1f})"
            if name == RECORDED_EFFECT:
                alone = differences[(differences["difference_name"] == RECORDED_ALONE) & (differences["bin"] == ALL_BINS)].iloc[0]
                label += f"; every eligible day, recorded days alone {alone['difference']:+.1f} ({alone['interval_lower']:+.1f} to {alone['interval_upper']:+.1f})"
            axis.axhspan(over_all_bins["interval_lower"], over_all_bins["interval_upper"], color=colour, alpha=0.12, linewidth=0, zorder=0)
            axis.axhline(over_all_bins["difference"], color=colour, linewidth=1.2, linestyle=":", zorder=2)
            axis.errorbar(centres, by_bin["difference"], yerr=[by_bin["difference"] - by_bin["interval_lower"], by_bin["interval_upper"] - by_bin["difference"]],
                          fmt="o", color=colour, markersize=5, linewidth=1.5, capsize=3, zorder=3, label=label)
        # Room below the points for the legend, which names each difference and gives its value over all bins.
        lowest, highest = axis.get_ylim()
        axis.set_ylim(lowest - ROOM_FOR_EACH_LEGEND_ENTRY * len(names) * (highest - lowest), highest)
        axis.set_ylabel(panel_label, fontsize=FONT_SIZE - 2)
        axis.legend(loc="lower left", fontsize=FONT_SIZE - 3.5, framealpha=0.9, ncol=1)
        axis.grid(axis="y", color="#000000", alpha=0.12, linewidth=0.4)
    for axis in axes:
        axis.tick_params(labelsize=FONT_SIZE)
    axes[-1].set_xlim(0, 100)
    axes[-1].set_xticks(range(0, 101, 10))
    axes[-1].set_xlabel(axis_label, fontsize=FONT_SIZE)
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI)
    plt.close(figure)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("bundle_folder", help="folder holding one LoopEval input folder per person")
    parser.add_argument("--day-table", required=True, help="outcomes_by_day.csv written by score_meal_announcement.py")
    parser.add_argument("--output-folder", required=True, help="where the figure and its tables are written (off the repository)")
    parser.add_argument("--bins", type=int, default=DEFAULT_NUMBER_OF_BINS, help="number of equal bins of the insulin percentile")
    arguments = parser.parse_args(argv)

    os.makedirs(arguments.output_folder, exist_ok=True)
    eligible_days = read_eligible_days_of_bundle(arguments.bundle_folder)
    replayed_days = pd.read_csv(arguments.day_table)
    placed_days_of = {ELIGIBLE_DAYS_OF_BUNDLE: place_eligible_days(eligible_days, arguments.bins),
                      SCORED_DAYS_OF_REPLAYS: place_scored_days(replayed_days, arguments.bins)}

    # Fit the recorded days alone, then all three lines together. The plotted lines take their means from the fit of all three.
    tables, cell_means_of_fit = [], {}
    for fit_name, (days_read, lines, differences_of_fit) in FITS.items():
        table, cell_means_of_fit[fit_name] = fit_lines(placed_days_of[days_read], lines, differences_of_fit, arguments.bins)
        tables.append(table.assign(fit=fit_name))
    differences = pd.concat(tables, ignore_index=True)
    placed_days = placed_days_of[FITS[FIT_OF_DRAWN_LINES][0]]
    summary = summarize_lines(placed_days, cell_means_of_fit[FIT_OF_DRAWN_LINES], arguments.bins)
    summary.to_csv(os.path.join(arguments.output_folder, "time_in_range_against_insulin_percentile.csv"), index=False)
    differences.to_csv(os.path.join(arguments.output_folder, "differences_between_lines.csv"), index=False)
    draw(summary, differences, placed_days, os.path.join(arguments.output_folder, "time_in_range_against_insulin_percentile.png"))

    with pd.option_context("display.width", 250):
        print(f"People of the bundle: {eligible_days['alias'].nunique()}, eligible days {len(eligible_days)}. People replayed: {replayed_days['alias'].nunique()}.")
        print(summary.pivot(index="insulin_percentile_bin_centre", columns="line", values="mean_time_in_range").round(1).to_string())
        for (fit_name, name), table in differences.groupby(["fit", "difference_name"], sort=False):
            taken_line, reference_line = FITS[fit_name][2][name]
            print(f"{name} (fit of {fit_name}): {taken_line} minus {reference_line}; people in the fit {int(table['people'].iloc[0])}, "
                  f"between-person SD {table['between_person_standard_deviation'].iloc[0]:.1f}, day-to-day SD {table['day_to_day_standard_deviation'].iloc[0]:.1f}")
            print(table[["bin", "difference", "interval_lower", "interval_upper", "p_value", "fewest_days_in_a_line"]].round(4).to_string(index=False))


if __name__ == "__main__":
    main()
