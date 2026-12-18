"""Does LoopEval predict a person's days without meal announcement from their days with it? (local)

Each person of a PLN-1008 export has, inside one window, days with no carb entry and no manual
bolus (no-announcement days) and days with at least one carb entry (carb-entry days).
replay_meal_announcement.py replayed the whole window twice: as recorded (announced) and with
the carb entries hidden and the person's own boluses dropped (unannounced).

The test: the person's recorded no-announcement days are the target. The simulator's
prediction of them is the unannounced replay of the person's carb-entry days. The two kinds of
day differ in more than the announcement (a person eats less and takes less insulin on a day
with no entry), so the prediction is also made from the carb-entry days whose insulin is
closest to that of the no-announcement days, as PLN-1008's Figure 8.3e compares days at the
same place in the person's own range of daily insulin.

Each recorded no-announcement day is matched on its delivered insulin. The record of the
carb-entry days is matched on the insulin recorded on them, and the unannounced replay of the
carb-entry days on the insulin the replay delivered on them, so each matched day has the same
insulin as the no-announcement day it stands for, under its own way of dosing.

The day table also carries the day's glucose disturbance, which is not used in the matching:
the glucose rise that the insulin model does not explain (LoopEval's insulin counteraction
effect, summed over the day's rises and divided by the insulin sensitivity factor in force, so
it reads in units of insulin), taken from the announced replay, which follows the record.

Five predictions of a person's mean outcome on the recorded no-announcement days:

    carb_entry_days_recorded            the record of the carb-entry days (no simulator, no matching)
    carb_entry_days_unannounced         the unannounced replay of the carb-entry days (no matching)
    matched_days_recorded               the record of the carb-entry days matched on recorded insulin
    replay_matched_days_recorded        the record of the carb-entry days matched on the replay's insulin
    matched_days_unannounced            the unannounced replay of those same days

The last two are the same days, as recorded and as replayed, so they differ only by what the
simulator changed. The simulator adds information when, across people, its replay follows the
recorded no-announcement days beyond what the record of those same days already does: the
partial correlation of the last prediction with the record, given the fourth and the person's
carb-entry level.

Read:     the export bundle (each person's `glucose.json` and `nma_days.csv`) and the traces
          written by replay_meal_announcement.py.
Do:       score every replayable day of each kind on the record and on both replays, match the
          carb-entry days to the no-announcement days on the day's insulin, and
          compare the five predictions with the record across people.
Produce:  in the output folder (per-person data: keep it off the repository)
            outcomes_by_day.csv          one row per person and scored day (days of neither kind
                                         are kept, marked `other`; they enter no prediction)
            predictions_by_person.csv    one row per person: the record of each kind of day and
                                         the five predictions, for each outcome
            prediction_summary.csv       one row per outcome and prediction
            people_left_out.csv          the people without person-level predictions, with the reason
            figures/predicted_against_recorded_<outcome>.png

Run (house interpreter):
    /Users/mconn/miniconda3/envs/tidepool-data-science-simulator-dev/bin/python \\
        loopeval_export/score_meal_announcement.py <bundle folder> \\
        --replay-folder <folder> --output-folder <folder>
"""

import argparse
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt            # noqa: E402
import numpy as np                         # noqa: E402
import pandas as pd                        # noqa: E402
from scipy import stats                    # noqa: E402

import replay_meal_announcement as replay                 # noqa: E402  (the arm names)
import replay_transition_strategies as transition_replay  # noqa: E402  (the folder listing)
import score_transition_prediction as transition_scorer   # noqa: E402  (the glucose reader, the burn-in, the outcomes)
from score_transition_prediction import scoring           # noqa: E402  (one implementation of the glucose outcomes)

# =============================================================================
# Constants
# =============================================================================
# The columns of nma_days.csv that name the two kinds of day.
NO_ANNOUNCEMENT_COLUMN = "in_ce0_be0"
CARB_ENTRY_COLUMN = "in_ce_gt0"
NO_ANNOUNCEMENT = "no_announcement"
CARB_ENTRY = "carb_entry"
# A replayable day of neither kind (for example no carb entry but a manual bolus). It is scored
# and kept in the day table, where it belongs to the person's distribution of daily insulin, and
# it enters no prediction.
OTHER_DAY = "other"

# The three sources of a day's values.
RECORDED = "recorded"
SOURCES = [RECORDED, replay.ANNOUNCED, replay.UNANNOUNCED]

# A day is scored when the record and both replays each hold at least this many glucose
# samples on it (a full day of 5-minute samples is 288), and when the whole day falls after
# the replay's burn-in.
MINIMUM_SAMPLES_PER_DAY = 200
BURN_IN = transition_scorer.BURN_IN

# A person is scored with at least this many scored days of each kind.
MINIMUM_DAYS_OF_EACH_KIND = 5

# Each no-announcement day is matched to this many carb-entry days of the same person, the
# ones with the nearest delivered insulin. A carb-entry day can be matched more than once.
MATCHED_DAYS_PER_NO_ANNOUNCEMENT_DAY = 3

# The outcomes compared. The insulin outcome is the day's delivered insulin in units.
INSULIN_OUTCOME = "insulin_units"
OUTCOMES = [
    "percent_time_in_range_70_180",
    "percent_time_below_70",
    "percent_time_above_180",
    "percent_time_above_250",
    "mean_glucose_mgdl",
    INSULIN_OUTCOME,
]
OUTCOME_LABELS = {
    "percent_time_in_range_70_180": "time in range 70-180 mg/dL (percentage points)",
    "percent_time_below_70": "time below 70 mg/dL (percentage points)",
    "percent_time_above_180": "time above 180 mg/dL (percentage points)",
    "percent_time_above_250": "time above 250 mg/dL (percentage points)",
    "mean_glucose_mgdl": "mean glucose (mg/dL)",
    INSULIN_OUTCOME: "insulin delivered (units a day)",
}
OUTCOMES_IN_FIGURES = ["percent_time_in_range_70_180", "mean_glucose_mgdl", INSULIN_OUTCOME]

# The five predictions: (name, the source whose insulin the days are matched on or None for every
# carb-entry day, the source of the values, label in a figure).
PREDICTIONS = [
    ("carb_entry_days_recorded", None, RECORDED, "Carb-entry days as recorded"),
    ("carb_entry_days_unannounced", None, replay.UNANNOUNCED, "Carb-entry days replayed unannounced"),
    ("matched_days_recorded", RECORDED, RECORDED, "Days matched on recorded insulin,\nas recorded"),
    ("replay_matched_days_recorded", replay.UNANNOUNCED, RECORDED, "Days matched on the replay's insulin,\nas recorded"),
    ("matched_days_unannounced", replay.UNANNOUNCED, replay.UNANNOUNCED, "Days matched on the replay's insulin,\nreplayed unannounced"),
]
REFERENCE_PREDICTION = "carb_entry_days_recorded"     # the contrast is taken against this
SAME_DAYS_PREDICTION = "replay_matched_days_recorded"  # the simulator's days, as recorded
SIMULATOR_PREDICTION = "matched_days_unannounced"
TARGET = "no_announcement_days_recorded"
DISTURBANCE = "glucose_disturbance_units"

SMALLEST_NUMBER_OF_PEOPLE_SUMMARIZED = 3
POINT_COLOUR = "#627CFF"
REFERENCE_LINE_COLOUR = "#888888"
FIGURE_DPI = 300
FONT_SIZE = 10


# =============================================================================
# Reading one person
# =============================================================================
def read_trace(trace_path):
    """One replay's glucose, delivered insulin, and insulin counteraction effect. None if the file is missing or empty."""
    if not os.path.exists(trace_path):
        return None
    with open(trace_path) as trace_file:
        trace = json.load(trace_file)
    if len(trace["counter"]) == 0:
        return None
    glucose_table = pd.DataFrame(trace["counter"])
    glucose = pd.Series(glucose_table["bg"].astype(float).values, index=pd.to_datetime(glucose_table["t"], utc=True)).dropna().sort_index()
    delivery = pd.DataFrame(trace["delivery"])
    delivery["time"] = pd.to_datetime(delivery["t"], utc=True)
    decisions = pd.DataFrame(trace["predictions"])[["t", "candidateICE", "isf"]]
    decisions["time"] = pd.to_datetime(decisions["t"], utc=True)
    return {"glucose": glucose[~glucose.index.duplicated()], "delivery": delivery, "decisions": decisions}


def units_by_day(delivery, source):
    """The insulin delivered on each UTC day by one source of a trace: `field` is the record, `candidate` the replay."""
    rows = delivery[delivery["source"] == source]
    return rows.groupby(rows["time"].dt.strftime("%Y-%m-%d"))["amountU"].sum()


def glucose_disturbance_by_day(decisions):
    """Each UTC day's glucose rise not explained by insulin, in units of insulin.

    At each decision the insulin counteraction effect is the glucose change of the latest
    interval minus the change the insulin model expected. Its rises are summed over the day
    and each is divided by the insulin sensitivity factor in force at that decision.
    """
    rise_in_units = decisions["candidateICE"].clip(lower=0) / decisions["isf"]
    return rise_in_units.groupby(decisions["time"].dt.strftime("%Y-%m-%d")).sum()


def read_days_of_each_kind(person_folder):
    """The person's replayable days with the kind of each (no announcement, carb entry, or other), from nma_days.csv."""
    days = pd.read_csv(os.path.join(person_folder, "nma_days.csv"))
    as_boolean = lambda column: days[column].astype(str).str.lower() == "true"   # noqa: E731
    days = days[as_boolean("is_replayable")].copy()
    days["kind"] = np.where(as_boolean(NO_ANNOUNCEMENT_COLUMN).loc[days.index], NO_ANNOUNCEMENT,
                            np.where(as_boolean(CARB_ENTRY_COLUMN).loc[days.index], CARB_ENTRY, OTHER_DAY))
    return days[["day", "kind", "carb_entry_count", "carb_grams_total", "manual_bolus_count"]]


def score_days_of_person(alias, person_folder, replay_folder):
    """One row per scored day of the person, and the reason, if any, the person is left out of the person-level predictions."""
    traces = {}
    for arm in [replay.ANNOUNCED, replay.UNANNOUNCED]:
        traces[arm] = read_trace(os.path.join(replay_folder, "traces", f"{alias}__{arm}.json"))
        if traces[arm] is None:
            return None, f"no {arm} replay"
    glucose = {RECORDED: transition_scorer.read_recorded_glucose(person_folder),
               replay.ANNOUNCED: traces[replay.ANNOUNCED]["glucose"],
               replay.UNANNOUNCED: traces[replay.UNANNOUNCED]["glucose"]}
    glucose_by_day = {source: dict(tuple(series.groupby(series.index.strftime("%Y-%m-%d")))) for source, series in glucose.items()}
    insulin_by_day = {RECORDED: units_by_day(traces[replay.ANNOUNCED]["delivery"], "field"),
                      replay.ANNOUNCED: units_by_day(traces[replay.ANNOUNCED]["delivery"], "candidate"),
                      replay.UNANNOUNCED: units_by_day(traces[replay.UNANNOUNCED]["delivery"], "candidate")}
    disturbance_by_day = glucose_disturbance_by_day(traces[replay.ANNOUNCED]["decisions"])

    # A day is scored when it lies wholly after the burn-in and before the end of both replays.
    scored_from = max(glucose[arm].index.min() for arm in traces) + BURN_IN
    scored_until = min(glucose[arm].index.max() for arm in traces)

    rows = []
    for day in read_days_of_each_kind(person_folder).itertuples(index=False):
        day_start = pd.Timestamp(day.day, tz="UTC")
        if day_start < scored_from or day_start + pd.Timedelta(days=1) > scored_until + pd.Timedelta(minutes=30):
            continue
        samples = {source: glucose_by_day[source].get(day.day) for source in SOURCES}
        if any(series is None or len(series) < MINIMUM_SAMPLES_PER_DAY for series in samples.values()):
            continue
        row = {"alias": alias, "day": day.day, "kind": day.kind, "carb_entry_count": day.carb_entry_count,
               "carb_grams_total": day.carb_grams_total, "manual_bolus_count": day.manual_bolus_count,
               DISTURBANCE: float(disturbance_by_day.get(day.day, np.nan))}
        for source in SOURCES:
            outcomes = scoring.glucose_outcomes(samples[source].values)
            for outcome in OUTCOMES:
                row[f"{source}_{outcome}"] = float(insulin_by_day[source].get(day.day, np.nan)) if outcome == INSULIN_OUTCOME else outcomes[outcome]
        rows.append(row)
    # The scored days are kept for the day-level table whatever their number; the reason says
    # when the person has too few days of a kind for the person-level predictions.
    days = pd.DataFrame(rows)
    if len(days) == 0:
        return None, "no scored days"
    for kind in [NO_ANNOUNCEMENT, CARB_ENTRY]:
        if (days["kind"] == kind).sum() < MINIMUM_DAYS_OF_EACH_KIND:
            return days, f"fewer than {MINIMUM_DAYS_OF_EACH_KIND} scored {kind} days"
    return days, ""


# =============================================================================
# Matching and the predictions
# =============================================================================
def nearest_days(target_values, candidate_values, number_of_matches):
    """For each target value, the positions of the candidate values nearest to it. Shape: targets x matches."""
    distances = np.abs(np.asarray(target_values, dtype=float)[:, None] - np.asarray(candidate_values, dtype=float)[None, :])
    return np.argsort(distances, axis=1, kind="stable")[:, :min(number_of_matches, distances.shape[1])]


def predictions_of_person(days):
    """One row: the record of each kind of day and the five predictions, for each outcome, and how alike the matched days are."""
    no_announcement_days = days[days["kind"] == NO_ANNOUNCEMENT]
    carb_entry_days = days[days["kind"] == CARB_ENTRY].reset_index(drop=True)

    # Each no-announcement day's recorded insulin is matched to the carb-entry days' insulin: the
    # recorded insulin for the record of those days, the replay's insulin for their unannounced replay.
    no_announcement_insulin = no_announcement_days[f"{RECORDED}_{INSULIN_OUTCOME}"]
    matches_of_source = {}
    for source in [RECORDED, replay.UNANNOUNCED]:
        matches_of_source[source] = nearest_days(no_announcement_insulin, carb_entry_days[f"{source}_{INSULIN_OUTCOME}"], MATCHED_DAYS_PER_NO_ANNOUNCEMENT_DAY)

    row = {"alias": days["alias"].iloc[0],
           "no_announcement_days": len(no_announcement_days), "carb_entry_days": len(carb_entry_days),
           f"{DISTURBANCE}_no_announcement_days": no_announcement_days[DISTURBANCE].mean(),
           f"{DISTURBANCE}_carb_entry_days": carb_entry_days[DISTURBANCE].mean(),
           "carb_grams_carb_entry_days": carb_entry_days["carb_grams_total"].mean()}
    for source, matches in matches_of_source.items():
        row[f"carb_entry_days_used_in_matching_{source}"] = len(np.unique(matches))
        row[f"{DISTURBANCE}_matched_days_{source}"] = carb_entry_days[DISTURBANCE].values[matches].mean()
        row[f"carb_grams_matched_days_{source}"] = carb_entry_days["carb_grams_total"].values[matches].mean()
    for outcome in OUTCOMES:
        row[f"{TARGET}_{outcome}"] = no_announcement_days[f"{RECORDED}_{outcome}"].mean()
        # The replay of the no-announcement days themselves: close to the record when the replay reproduces the dosing.
        row[f"no_announcement_days_unannounced_{outcome}"] = no_announcement_days[f"{replay.UNANNOUNCED}_{outcome}"].mean()
        for name, matched_on, source, _label in PREDICTIONS:
            values = carb_entry_days[f"{source}_{outcome}"].values
            # The matched prediction averages each no-announcement day's matched days, then the no-announcement days.
            row[f"{name}_{outcome}"] = np.nanmean(values) if matched_on is None else np.nanmean(values[matches_of_source[matched_on]])
    return row


def partial_correlation(prediction, target, held_fixed):
    """The correlation of prediction and target across people after a straight-line fit on the held-fixed columns is taken out of both."""
    design = np.column_stack([np.ones(len(target))] + list(held_fixed))
    residual_of = lambda values: values - design @ np.linalg.lstsq(design, values, rcond=None)[0]   # noqa: E731
    return stats.pearsonr(residual_of(prediction), residual_of(target))


def summarize_predictions(people):
    """One row per outcome and prediction: how the prediction compares with the recorded no-announcement days across people."""
    rows = []
    for outcome in OUTCOMES:
        target = people[f"{TARGET}_{outcome}"].values
        reference = people[f"{REFERENCE_PREDICTION}_{outcome}"].values
        same_days_recorded = people[f"{SAME_DAYS_PREDICTION}_{outcome}"].values
        same_days_error = np.abs(same_days_recorded - target)
        for name, _matched_on, _source, _label in PREDICTIONS:
            prediction = people[f"{name}_{outcome}"].values
            error = np.abs(prediction - target)
            row = {"outcome": outcome, "prediction": name, "people": len(people),
                   "mean_recorded_no_announcement_days": target.mean(), "mean_prediction": prediction.mean(),
                   "mean_absolute_error": error.mean(), "correlation_of_level": stats.pearsonr(prediction, target)[0]}
            # The contrast with the person's recorded carb-entry days, recorded and predicted.
            if name != REFERENCE_PREDICTION:
                contrast = stats.pearsonr(prediction - reference, target - reference)
                row["mean_recorded_contrast"] = (target - reference).mean()
                row["mean_predicted_contrast"] = (prediction - reference).mean()
                row["correlation_of_contrast"] = contrast[0]
                row["p_value_of_contrast_correlation"] = contrast[1]
                # The contrast has the person's carb-entry level on both axes, which alone makes a correlation.
                # The partial correlation holds that level fixed instead.
                given_level = partial_correlation(prediction, target, [reference])
                row["partial_correlation_given_carb_entry_level"] = given_level[0]
                row["p_value_of_partial_correlation_given_carb_entry_level"] = given_level[1]
            # Against the same days as recorded: what does the replay add to them?
            if name == SIMULATOR_PREDICTION:
                given_same_days = partial_correlation(prediction, target, [reference, same_days_recorded])
                row["partial_correlation_given_level_and_same_days_recorded"] = given_same_days[0]
                row["p_value_of_partial_correlation_given_level_and_same_days_recorded"] = given_same_days[1]
                row["people_closer_than_same_days_recorded"] = int((error < same_days_error).sum())
                row["wilcoxon_p_value_against_same_days_recorded"] = stats.wilcoxon(error, same_days_error).pvalue
            rows.append(row)
    return pd.DataFrame(rows)


# =============================================================================
# Figure
# =============================================================================
def draw_predicted_against_recorded(people, outcome, output_path):
    """Top row: each prediction against the record, one point per person. Bottom row: the same as contrasts with the recorded carb-entry days."""
    target = people[f"{TARGET}_{outcome}"].values
    reference = people[f"{REFERENCE_PREDICTION}_{outcome}"].values
    figure, axes = plt.subplots(2, len(PREDICTIONS), figsize=(4.2 * len(PREDICTIONS), 8.6))
    for column, (name, _matched_on, _source, label) in enumerate(PREDICTIONS):
        prediction = people[f"{name}_{outcome}"].values
        panels = [(axes[0, column], prediction, target, "Predicted", "Recorded no-announcement days")]
        if name != REFERENCE_PREDICTION:
            panels.append((axes[1, column], prediction - reference, target - reference,
                           "Predicted difference from\nrecorded carb-entry days", "Recorded difference"))
        else:
            axes[1, column].axis("off")
        for axis, x_values, y_values, x_label, y_label in panels:
            low, high = min(x_values.min(), y_values.min()), max(x_values.max(), y_values.max())
            margin = 0.05 * (high - low)
            axis.plot([low - margin, high + margin], [low - margin, high + margin], color=REFERENCE_LINE_COLOUR, linewidth=0.8, linestyle="--")
            axis.scatter(x_values, y_values, s=16, color=POINT_COLOUR, alpha=0.8, zorder=3)
            correlation = stats.pearsonr(x_values, y_values)[0]
            axis.set_title(f"{label}\nr = {correlation:.2f}" if axis is axes[0, column] else f"r = {correlation:.2f}", fontsize=FONT_SIZE)
            axis.set_xlim(low - margin, high + margin)
            axis.set_ylim(low - margin, high + margin)
            axis.set_aspect("equal")
            axis.set_xlabel(x_label, fontsize=FONT_SIZE)
            axis.set_ylabel(y_label, fontsize=FONT_SIZE)
            transition_scorer.style_axis(axis)
            axis.tick_params(labelsize=FONT_SIZE - 1)
    figure.suptitle(OUTCOME_LABELS[outcome][0].upper() + OUTCOME_LABELS[outcome][1:], fontsize=FONT_SIZE + 2)
    figure.tight_layout()
    figure.savefig(output_path, dpi=FIGURE_DPI)
    plt.close(figure)


# =============================================================================
# The whole analysis
# =============================================================================
def run_analysis(bundle_folder, replay_folder, output_folder):
    os.makedirs(os.path.join(output_folder, "figures"), exist_ok=True)

    # Score every person's days. Every scored day goes to the day-level table; a person without
    # enough days of each kind is left out of the person-level predictions only.
    all_days, people_rows, left_out = [], [], []
    for person_folder in transition_replay.list_person_folders(bundle_folder):
        alias = os.path.basename(person_folder)
        days, reason = score_days_of_person(alias, person_folder, replay_folder)
        if days is not None:
            all_days.append(days)
        if reason:
            left_out.append({"alias": alias, "reason": reason})
            continue
        people_rows.append(predictions_of_person(days))
    pd.DataFrame(left_out, columns=["alias", "reason"]).to_csv(os.path.join(output_folder, "people_left_out.csv"), index=False)
    print(f"People with person-level predictions: {len(people_rows)}. Left out: {len(left_out)}.")
    if left_out:
        print(pd.DataFrame(left_out)["reason"].value_counts().to_string())
    if len(all_days) == 0:
        return None
    days = pd.concat(all_days, ignore_index=True)
    days.to_csv(os.path.join(output_folder, "outcomes_by_day.csv"), index=False)
    if len(people_rows) == 0:
        return None

    people = pd.DataFrame(people_rows)
    people.to_csv(os.path.join(output_folder, "predictions_by_person.csv"), index=False)
    print(f"Scored days: {(days['kind'] == NO_ANNOUNCEMENT).sum()} no-announcement, {(days['kind'] == CARB_ENTRY).sum()} carb-entry.")
    print("Mean over people of the day's glucose disturbance (units of insulin): "
          f"no-announcement days {people[f'{DISTURBANCE}_no_announcement_days'].mean():.1f}, "
          f"carb-entry days {people[f'{DISTURBANCE}_carb_entry_days'].mean():.1f}, "
          f"carb-entry days matched on recorded insulin {people[f'{DISTURBANCE}_matched_days_{RECORDED}'].mean():.1f}, "
          f"carb-entry days matched on the unannounced replay's insulin {people[f'{DISTURBANCE}_matched_days_{replay.UNANNOUNCED}'].mean():.1f}.")

    if len(people) < SMALLEST_NUMBER_OF_PEOPLE_SUMMARIZED:
        print(f"Fewer than {SMALLEST_NUMBER_OF_PEOPLE_SUMMARIZED} people: no summary or figure.")
        return people
    summary = summarize_predictions(people)
    summary.to_csv(os.path.join(output_folder, "prediction_summary.csv"), index=False)
    with pd.option_context("display.width", 250, "display.max_columns", 30):
        print(summary.round(3).to_string(index=False))
    for outcome in OUTCOMES_IN_FIGURES:
        draw_predicted_against_recorded(people, outcome, os.path.join(output_folder, "figures", f"predicted_against_recorded_{outcome}.png"))
    return people


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("bundle_folder", help="folder holding one LoopEval input folder per person")
    parser.add_argument("--replay-folder", required=True, help="the output folder of replay_meal_announcement.py")
    parser.add_argument("--output-folder", required=True, help="where the tables and figures are written (off the repository)")
    arguments = parser.parse_args(argv)
    run_analysis(arguments.bundle_folder, arguments.replay_folder, arguments.output_folder)


if __name__ == "__main__":
    main()
