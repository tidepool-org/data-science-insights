"""Put a LoopEval replay and a PyLoopEval replay of the same person side by side.

Read:     LoopEval traces (the JSON that `loop-eval simulate --trace-out` writes, as left by
          loopeval_export/replay_period_strategy.py) and PyLoopEval traces (the CSV files
          that run_comparison.py writes) for the same people and the same dosing strategy.
Do:       cut both to the period LoopEval replayed, less the burn-in; line the two glucose
          traces up in time; score each; measure how far apart they are.
Produce:  in the output folder
            comparison.csv                    one row per person: outcomes of the record, of
                                              LoopEval, and of PyLoopEval, and the gap between
                                              the two replays
            aggregate_error.csv               the gap between the two replays, per person and
                                              for all people pooled: mean, mean absolute,
                                              root mean square, and percentiles
            figures/person_<n>_full.png       the whole period
            figures/person_<n>_zoom.png       the first days after the burn-in
            figures/aggregate_error.png       the spread of the gap, and its size per person

The gap (the residual) is always PyLoopEval's glucose minus LoopEval's glucose at the same
instant, so a negative gap means PyLoopEval sits lower.

Run:
    python compare_with_loopeval.py --loopeval-folder <folder of LoopEval traces> \
        --loopeval-suffix _seg1_bolus.json --pyloopeval-folder <run_comparison output> \
        --pyloopeval-arm loop_automatic_bolus --output-folder <folder>

People are numbered in the figures and the table; aliases are not written.
"""

import argparse
import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from pyloopeval import scoring

# The start of each replay that is left out of the comparison, the burn-in that
# LoopEval's own scorer uses (loopeval_export/replay_period_strategy.py).
BURN_IN = pd.Timedelta(hours=6)

# Two glucose values count as the same instant when they are no further apart than this.
TIME_MATCH_TOLERANCE = pd.Timedelta(minutes=3)

# The zoom figure shows this many days from the end of the burn-in.
ZOOM_DAYS = 3

# The running mean of the gap is taken over this long a period, centred on each instant.
RUNNING_MEAN_PERIOD = pd.Timedelta(hours=6)

# One glucose step, in hours. The cumulative absolute error adds |replay - record| at each
# step times this length, so it is in mg/dL x hours.
STEP_HOURS = 5 / 60

# The percentiles of the gap reported in the aggregate table.
GAP_PERCENTILES = [5, 25, 50, 75, 95]

# The width of one bar of the histogram of gaps.
HISTOGRAM_BIN_WIDTH_MGDL = 5

# Colours: the record in grey, LoopEval in the house accent, PyLoopEval in the house primary.
RECORDED_COLOUR = "#888888"
LOOPEVAL_COLOUR = "#281946"
PYLOOPEVAL_COLOUR = "#627CFF"
TARGET_BAND_COLOUR = "#D9F0E6"
ZERO_LINE_COLOUR = "#888888"
# One colour per person in the aggregate figure.
PERSON_COLOURS = ["#627CFF", "#281946", "#B8860B", "#0B6353", "#C2185B", "#8EA2FF"]
FIGURE_DPI = 200


def read_loopeval_trace(trace_path):
    """Read one LoopEval trace into its glucose series and its delivered insulin.

    Returns the replay's start time, the replayed glucose, the recorded glucose (both
    pandas Series indexed by time), and a table of the insulin the replay delivered.
    """
    with open(trace_path) as trace_file:
        trace = json.load(trace_file)

    replayed_glucose = glucose_series(trace["counter"])
    recorded_glucose = glucose_series(trace["actual"])

    delivery = pd.DataFrame(trace["delivery"])
    delivery["time"] = pd.to_datetime(delivery["t"], utc=True)
    replay_delivery = delivery[delivery["source"] == "candidate"].sort_values("time")

    replay_start = pd.to_datetime(trace["intervalStart"], utc=True)
    return replay_start, replayed_glucose, recorded_glucose, replay_delivery


def glucose_series(rows):
    """Turn a LoopEval list of {t, bg} into a pandas Series of glucose indexed by time."""
    table = pd.DataFrame(rows)
    table["time"] = pd.to_datetime(table["t"], utc=True)
    series = table.set_index("time")["bg"].astype(float).dropna().sort_index()
    return series[~series.index.duplicated()]


def read_pyloopeval_trace(trace_path):
    """Read one PyLoopEval trace CSV, with its time column parsed."""
    trace = pd.read_csv(trace_path)
    trace["time"] = pd.to_datetime(trace["time"], utc=True)
    return trace


def compare_one_person(person_number, loopeval_trace_path, pyloopeval_trace_path, output_folder):
    """Compare the two replays of one person. Writes two figures and returns one table row."""
    # Read both replays.
    replay_start, loopeval_glucose, recorded_glucose, loopeval_delivery = read_loopeval_trace(loopeval_trace_path)
    pyloopeval_trace = read_pyloopeval_trace(pyloopeval_trace_path)

    # Keep the period both replays cover, after the burn-in.
    period_start = replay_start + BURN_IN
    period_end = min(loopeval_glucose.index.max(), pyloopeval_trace["time"].max())
    loopeval_glucose = loopeval_glucose[(loopeval_glucose.index >= period_start) & (loopeval_glucose.index <= period_end)]
    recorded_glucose = recorded_glucose[(recorded_glucose.index >= period_start) & (recorded_glucose.index <= period_end)]
    in_period = (pyloopeval_trace["time"] >= period_start) & (pyloopeval_trace["time"] <= period_end)
    pyloopeval_trace = pyloopeval_trace[in_period].reset_index(drop=True)
    loopeval_delivery = loopeval_delivery[(loopeval_delivery["time"] >= period_start) & (loopeval_delivery["time"] <= period_end)]

    # Line the two replays up: for each PyLoopEval step, LoopEval's value at the nearest instant.
    pyloopeval_glucose = pyloopeval_trace.set_index("time")["glucose_mgdl"]
    loopeval_on_steps = loopeval_glucose.reindex(pyloopeval_glucose.index, method="nearest", tolerance=TIME_MATCH_TOLERANCE)
    recorded_on_steps = recorded_glucose.reindex(pyloopeval_glucose.index, method="nearest", tolerance=TIME_MATCH_TOLERANCE)
    has_all = pyloopeval_glucose.notna() & loopeval_on_steps.notna() & recorded_on_steps.notna()

    # Score the record and both replays on the instants all three have.
    recorded_outcomes = scoring.glucose_outcomes(recorded_on_steps[has_all].values)
    loopeval_outcomes = scoring.glucose_outcomes(loopeval_on_steps[has_all].values)
    pyloopeval_outcomes = scoring.glucose_outcomes(pyloopeval_glucose[has_all].values)

    # Insulin each replay delivered over the period.
    pyloopeval_units = pyloopeval_trace["basal_units"] + pyloopeval_trace["automatic_bolus_units"] + pyloopeval_trace["manual_bolus_units"]
    period_days = (period_end - period_start) / pd.Timedelta(days=1)

    gap = pyloopeval_glucose[has_all] - loopeval_on_steps[has_all]

    # Each replay minus the record, at the instants all three have. Negative means the
    # replay sits below the record.
    loopeval_error = loopeval_on_steps[has_all] - recorded_on_steps[has_all]
    pyloopeval_error = pyloopeval_glucose[has_all] - recorded_on_steps[has_all]
    loopeval_absolute_error = loopeval_error.abs()
    pyloopeval_absolute_error = pyloopeval_error.abs()

    row = {
        "person": person_number,
        "days_compared": round(period_days, 2),
        "number_of_glucose_steps": int(has_all.sum()),
    }
    for outcome_name in ["percent_time_in_range_70_180", "percent_time_below_70", "percent_time_above_180", "mean_glucose_mgdl"]:
        row[f"recorded_{outcome_name}"] = recorded_outcomes[outcome_name]
        row[f"loopeval_{outcome_name}"] = loopeval_outcomes[outcome_name]
        row[f"pyloopeval_{outcome_name}"] = pyloopeval_outcomes[outcome_name]
    row["loopeval_insulin_units_per_day"] = float(loopeval_delivery["amountU"].sum()) / period_days
    row["pyloopeval_insulin_units_per_day"] = float(pyloopeval_units.sum()) / period_days
    row["loopeval_mean_error_from_record_mgdl"] = float(loopeval_error.mean())
    row["pyloopeval_mean_error_from_record_mgdl"] = float(pyloopeval_error.mean())
    row["loopeval_mean_absolute_error_from_record_mgdl"] = float(loopeval_absolute_error.mean())
    row["pyloopeval_mean_absolute_error_from_record_mgdl"] = float(pyloopeval_absolute_error.mean())
    row["mean_glucose_gap_mgdl"] = float(gap.mean())
    row["mean_absolute_glucose_gap_mgdl"] = float(gap.abs().mean())
    row["root_mean_square_glucose_gap_mgdl"] = float(np.sqrt((gap ** 2).mean()))
    row["correlation_of_changes_from_record"] = float(np.corrcoef(
        (pyloopeval_glucose[has_all] - recorded_on_steps[has_all]).values,
        (loopeval_on_steps[has_all] - recorded_on_steps[has_all]).values,
    )[0, 1])

    # Draw the whole period, then the first days.
    figures_folder = os.path.join(output_folder, "figures")
    draw_figure(
        person_number, period_start, period_end,
        recorded_glucose, loopeval_glucose, pyloopeval_trace, loopeval_error, pyloopeval_error,
        gap, loopeval_delivery, pyloopeval_units,
        os.path.join(figures_folder, f"person_{person_number}_full.png"),
    )
    draw_figure(
        person_number, period_start, min(period_end, period_start + pd.Timedelta(days=ZOOM_DAYS)),
        recorded_glucose, loopeval_glucose, pyloopeval_trace, loopeval_error, pyloopeval_error,
        gap, loopeval_delivery, pyloopeval_units,
        os.path.join(figures_folder, f"person_{person_number}_zoom.png"),
    )
    return row, gap


def draw_figure(person_number, start_time, end_time, recorded_glucose, loopeval_glucose, pyloopeval_trace, loopeval_error, pyloopeval_error, gap, loopeval_delivery, pyloopeval_units, output_path):
    """Five panels on one time axis.

    1. Glucose of the record and of both replays.
    2. Each replay minus the record (LoopEval minus recorded, PyLoopEval minus recorded).
    3. The cumulative absolute error of each replay from the record.
    4. The gap between the two replays, with its running mean.
    5. The insulin each replay has delivered so far.
    """
    figure, (glucose_axis, residual_axis, error_axis, gap_axis, insulin_axis) = plt.subplots(
        5, 1, figsize=(14, 17), sharex=True, gridspec_kw={"height_ratios": [2, 1.4, 1.1, 1.1, 1]})
    running_mean_hours = int(RUNNING_MEAN_PERIOD / pd.Timedelta(hours=1))

    # Panel 1: glucose of the record and of both replays.
    glucose_axis.axhspan(70, 180, color=TARGET_BAND_COLOUR, zorder=0)
    glucose_axis.plot(recorded_glucose.index, recorded_glucose.values, color=RECORDED_COLOUR, linewidth=1.0, label="Recorded")
    glucose_axis.plot(loopeval_glucose.index, loopeval_glucose.values, color=LOOPEVAL_COLOUR, linewidth=1.2, label="LoopEval replay")
    glucose_axis.plot(pyloopeval_trace["time"], pyloopeval_trace["glucose_mgdl"], color=PYLOOPEVAL_COLOUR, linewidth=1.2, label="PyLoopEval replay")
    glucose_axis.set_ylabel("Glucose (mg/dL)")
    glucose_axis.legend(loc="upper right", ncol=3, frameon=False)

    # Panel 2: each replay minus the record. The thin line is the difference at each instant
    # and the thick line its running mean. Zero means the replay reproduces the record.
    residual_axis.axhline(0, color=ZERO_LINE_COLOUR, linewidth=0.8)
    residual_axis.plot(loopeval_error.index, loopeval_error.values, color=LOOPEVAL_COLOUR, linewidth=0.6, alpha=0.4)
    residual_axis.plot(pyloopeval_error.index, pyloopeval_error.values, color=PYLOOPEVAL_COLOUR, linewidth=0.6, alpha=0.4)
    loopeval_running_mean = loopeval_error.rolling(RUNNING_MEAN_PERIOD, center=True).mean()
    pyloopeval_running_mean = pyloopeval_error.rolling(RUNNING_MEAN_PERIOD, center=True).mean()
    residual_axis.plot(loopeval_running_mean.index, loopeval_running_mean.values, color=LOOPEVAL_COLOUR, linewidth=1.8, label="LoopEval minus recorded")
    residual_axis.plot(pyloopeval_running_mean.index, pyloopeval_running_mean.values, color=PYLOOPEVAL_COLOUR, linewidth=1.8, label="PyLoopEval minus recorded")
    residual_axis.set_ylabel(f"Replay minus recorded (mg/dL)\nthick: running mean over {running_mean_hours} hours")
    residual_axis.legend(loc="lower left", ncol=2, frameon=False)

    # Panel 3: the absolute error of each replay from the record, added up from the start of
    # the view. A steeper line means the replay is further from the record at that time.
    loopeval_error_in_view = loopeval_error[(loopeval_error.index >= start_time) & (loopeval_error.index <= end_time)].abs()
    pyloopeval_error_in_view = pyloopeval_error[(pyloopeval_error.index >= start_time) & (pyloopeval_error.index <= end_time)].abs()
    error_axis.plot(loopeval_error_in_view.index, loopeval_error_in_view.cumsum() * STEP_HOURS, color=LOOPEVAL_COLOUR, linewidth=1.4, label="LoopEval replay")
    error_axis.plot(pyloopeval_error_in_view.index, pyloopeval_error_in_view.cumsum() * STEP_HOURS, color=PYLOOPEVAL_COLOUR, linewidth=1.4, label="PyLoopEval replay")
    error_axis.set_ylabel("Cumulative absolute error\nfrom the record (mg/dL x hours)")
    error_axis.legend(loc="upper left", frameon=False)

    # Panel 4: the gap between the two replays at each instant, and its running mean.
    running_mean = gap.rolling(RUNNING_MEAN_PERIOD, center=True).mean()
    gap_axis.axhline(0, color=ZERO_LINE_COLOUR, linewidth=0.8)
    gap_axis.plot(gap.index, gap.values, color=PYLOOPEVAL_COLOUR, linewidth=0.7, alpha=0.5, label="Gap at each instant")
    gap_axis.plot(running_mean.index, running_mean.values, color=LOOPEVAL_COLOUR, linewidth=1.6, label=f"Running mean over {running_mean_hours} hours")
    gap_axis.set_ylabel("PyLoopEval minus\nLoopEval (mg/dL)")
    gap_axis.legend(loc="lower left", ncol=2, frameon=False)

    # Panel 5: insulin delivered since the start of the view, by each replay.
    loopeval_in_view = loopeval_delivery[loopeval_delivery["time"] >= start_time]
    insulin_axis.plot(loopeval_in_view["time"], loopeval_in_view["amountU"].cumsum(), color=LOOPEVAL_COLOUR, linewidth=1.2, label="LoopEval replay")
    in_view = pyloopeval_trace["time"] >= start_time
    insulin_axis.plot(pyloopeval_trace["time"][in_view], pyloopeval_units[in_view].cumsum(), color=PYLOOPEVAL_COLOUR, linewidth=1.2, label="PyLoopEval replay")
    insulin_axis.set_ylabel("Insulin delivered\nsince the start (units)")
    insulin_axis.set_xlabel("Time (UTC, dates shifted)")
    insulin_axis.legend(loc="upper left", frameon=False)

    glucose_axis.set_xlim(start_time, end_time)
    for axis in (glucose_axis, residual_axis, error_axis, gap_axis, insulin_axis):
        axis.spines["top"].set_visible(False)
        axis.spines["right"].set_visible(False)
    figure.suptitle(f"Person {person_number}")
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI)
    plt.close(figure)


def summarize_gaps(gaps_by_person):
    """Summarise the gap between the replays: one row per person, and one for all people pooled.

    The pooled row puts every instant of every person in one set, so a person with more
    instants counts for more.
    """
    rows = []
    for person_number, gap in gaps_by_person.items():
        rows.append(summarize_one_gap(f"person {person_number}", gap.values))
    pooled_gap = np.concatenate([gap.values for gap in gaps_by_person.values()])
    rows.append(summarize_one_gap("all people pooled", pooled_gap))
    return pd.DataFrame(rows)


def summarize_one_gap(label, gap_values):
    """The size of one set of gaps: its mean, mean absolute value, root mean square, and percentiles."""
    row = {
        "who": label,
        "number_of_instants": len(gap_values),
        "mean_gap_mgdl": float(np.mean(gap_values)),
        "mean_absolute_gap_mgdl": float(np.mean(np.abs(gap_values))),
        "root_mean_square_gap_mgdl": float(np.sqrt(np.mean(gap_values ** 2))),
    }
    for percentile in GAP_PERCENTILES:
        row[f"percentile_{percentile}_gap_mgdl"] = float(np.percentile(gap_values, percentile))
    return row


def draw_aggregate_error(gaps_by_person, aggregate_error, output_path):
    """Two panels: how the gap is spread for each person, and three measures of its size."""
    figure, (spread_axis, size_axis) = plt.subplots(1, 2, figsize=(14, 5.5))

    # Panel 1: the share of instants at each size of gap, one outline per person.
    every_gap = np.concatenate([gap.values for gap in gaps_by_person.values()])
    lowest_edge = np.floor(every_gap.min() / HISTOGRAM_BIN_WIDTH_MGDL) * HISTOGRAM_BIN_WIDTH_MGDL
    highest_edge = np.ceil(every_gap.max() / HISTOGRAM_BIN_WIDTH_MGDL) * HISTOGRAM_BIN_WIDTH_MGDL
    bin_edges = np.arange(lowest_edge, highest_edge + HISTOGRAM_BIN_WIDTH_MGDL, HISTOGRAM_BIN_WIDTH_MGDL)
    for position, (person_number, gap) in enumerate(gaps_by_person.items()):
        colour = PERSON_COLOURS[position % len(PERSON_COLOURS)]
        percent_weights = np.full(len(gap), 100.0 / len(gap))
        spread_axis.hist(gap.values, bins=bin_edges, weights=percent_weights, histtype="step", linewidth=1.5, color=colour, label=f"Person {person_number}")
    spread_axis.axvline(0, color=ZERO_LINE_COLOUR, linewidth=0.8)
    spread_axis.set_xlabel("PyLoopEval minus LoopEval (mg/dL)")
    spread_axis.set_ylabel(f"Share of instants (%, bars of {HISTOGRAM_BIN_WIDTH_MGDL} mg/dL)")
    spread_axis.legend(frameon=False)

    # Panel 2: the mean gap, the mean absolute gap, and the root mean square gap, side by side.
    measures = [
        ("mean_gap_mgdl", "Mean gap"),
        ("mean_absolute_gap_mgdl", "Mean absolute gap"),
        ("root_mean_square_gap_mgdl", "Root mean square gap"),
    ]
    bar_width = 0.8 / len(aggregate_error)
    for position, (_, summary_row) in enumerate(aggregate_error.iterrows()):
        is_pooled = position == len(aggregate_error) - 1
        colour = ZERO_LINE_COLOUR if is_pooled else PERSON_COLOURS[position % len(PERSON_COLOURS)]
        bar_positions = np.arange(len(measures)) + position * bar_width
        bar_heights = [summary_row[column] for column, _ in measures]
        label = "All people pooled" if is_pooled else summary_row["who"].capitalize()
        size_axis.bar(bar_positions, bar_heights, width=bar_width, color=colour, label=label)
    size_axis.axhline(0, color=ZERO_LINE_COLOUR, linewidth=0.8)
    size_axis.set_xticks(np.arange(len(measures)) + 0.4 - bar_width / 2)
    size_axis.set_xticklabels([label for _, label in measures])
    size_axis.set_ylabel("mg/dL")
    size_axis.legend(frameon=False)

    for axis in (spread_axis, size_axis):
        axis.spines["top"].set_visible(False)
        axis.spines["right"].set_visible(False)
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI)
    plt.close(figure)


def main():
    parser = argparse.ArgumentParser(description="Compare LoopEval and PyLoopEval replays of the same people.")
    parser.add_argument("--loopeval-folder", required=True, help="folder of LoopEval trace JSON files named <alias><suffix>")
    parser.add_argument("--loopeval-suffix", required=True, help="the end of each LoopEval trace file name, for example _seg1_bolus.json")
    parser.add_argument("--pyloopeval-folder", required=True, help="the output folder of run_comparison.py")
    parser.add_argument("--pyloopeval-arm", required=True, help="the PyLoopEval arm to compare, for example loop_automatic_bolus")
    parser.add_argument("--output-folder", required=True, help="where the table and figures are written (keep it out of the repository)")
    arguments = parser.parse_args()

    os.makedirs(os.path.join(arguments.output_folder, "figures"), exist_ok=True)

    # Pair each LoopEval trace with the PyLoopEval trace of the same person.
    loopeval_trace_paths = sorted(glob.glob(os.path.join(arguments.loopeval_folder, f"*{arguments.loopeval_suffix}")))
    rows = []
    gaps_by_person = {}
    for person_number, loopeval_trace_path in enumerate(loopeval_trace_paths, start=1):
        alias = os.path.basename(loopeval_trace_path)[: -len(arguments.loopeval_suffix)]
        pyloopeval_trace_path = os.path.join(arguments.pyloopeval_folder, "traces", f"{alias}__{arguments.pyloopeval_arm}.csv")
        if not os.path.exists(pyloopeval_trace_path):
            print(f"person {person_number}: no PyLoopEval trace for this arm, left out")
            continue
        row, gap = compare_one_person(person_number, loopeval_trace_path, pyloopeval_trace_path, arguments.output_folder)
        rows.append(row)
        gaps_by_person[person_number] = gap

    comparison = pd.DataFrame(rows)
    comparison.to_csv(os.path.join(arguments.output_folder, "comparison.csv"), index=False)
    print(comparison.round(2).T.to_string())

    # The aggregate error: the gap summarised per person and for all people pooled.
    aggregate_error = summarize_gaps(gaps_by_person)
    aggregate_error.to_csv(os.path.join(arguments.output_folder, "aggregate_error.csv"), index=False)
    draw_aggregate_error(gaps_by_person, aggregate_error, os.path.join(arguments.output_folder, "figures", "aggregate_error.png"))
    print()
    print(aggregate_error.round(2).to_string(index=False))
    print(f"\nOutput: {arguments.output_folder}")


if __name__ == "__main__":
    main()
