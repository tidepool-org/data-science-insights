"""Figures of a replay: one person's arms over time, and paired differences across people.

An "arm" is one controller replayed on one person's record. Both functions read tables
made elsewhere (the traces of simulate.py, the paired differences of scoring.py), draw
one figure, and write it as a PNG file. Colours, font sizes, and the saved resolution
follow section 4 ("Figures") of the repository's STYLE.md.
"""

import datetime

import matplotlib

matplotlib.use("Agg")  # draw to files only; no window is opened

import matplotlib.dates as matplotlib_dates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

from pyloopeval.records import STEP

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

# House colours, copied from STYLE.md section 4 on 2026-12-15 (their source of truth is
# FDA_real_world_data/analysis/utils/constants.py).
COLOUR_PRIMARY = "#627cff"    # Tidepool brand purple
COLOUR_SECONDARY = "#4f59be"  # house mid-tone
COLOUR_ACCENT = "#281946"     # Tidepool brand purple, dark
COLOUR_BELOW_54 = "#E03830"
COLOUR_54_TO_70 = "#FF6D5C"
COLOUR_70_TO_180 = "#5AC692"
COLOUR_180_TO_250 = "#AA85DE"
COLOUR_ABOVE_250 = "#7046CC"
COLOUR_REFERENCE_LINE = "#888888"  # grey of the house reference lines

# One colour per arm, taken in the order the arms are given. The first two are the
# house primary and accent. The next three are not house colours; they are there so
# that up to five arms are told apart at a glance. The house secondary comes last,
# because as a line it is hard to tell from the primary.
ARM_COLOURS = [
    COLOUR_PRIMARY,
    COLOUR_ACCENT,
    "#B8860B",  # dark goldenrod
    "#0B6353",  # dark green
    "#C2185B",  # dark pink
    COLOUR_SECONDARY,
]

# What the record did is grey, and the person's own entries are black.
COLOUR_RECORDED = "#888888"
COLOUR_MANUAL_BOLUS = "#000000"
COLOUR_CARB_ENTRY = "#000000"

# The colour of a paired-difference figure follows the outcome: an outcome that
# measures a glucose range wears that range's colour (STYLE.md section 4), and every
# other outcome takes the primary colour.
OUTCOME_COLOURS = {
    "difference_percent_time_in_range_70_180": COLOUR_70_TO_180,
    "difference_percent_time_below_70": COLOUR_54_TO_70,
    "difference_percent_time_below_54": COLOUR_BELOW_54,
    "difference_percent_time_above_180": COLOUR_180_TO_250,
    "difference_percent_time_above_250": COLOUR_ABOVE_250,
}

# The axis label of each paired-difference column, with its units. A difference of two
# percentages is in percentage points.
OUTCOME_AXIS_LABELS = {
    "difference_percent_time_in_range_70_180": "Difference in time in range 70-180 mg/dL\n(percentage points)",
    "difference_percent_time_below_70": "Difference in time below 70 mg/dL\n(percentage points)",
    "difference_percent_time_below_54": "Difference in time below 54 mg/dL\n(percentage points)",
    "difference_percent_time_above_180": "Difference in time above 180 mg/dL\n(percentage points)",
    "difference_percent_time_above_250": "Difference in time above 250 mg/dL\n(percentage points)",
    "difference_mean_glucose_mgdl": "Difference in mean glucose (mg/dL)",
    "difference_coefficient_of_variation_percent": "Difference in coefficient of variation\n(percentage points)",
    "difference_total_daily_insulin_units": "Difference in total daily insulin (units per day)",
    "difference_automatic_bolus_units_per_day": "Difference in automatic bolus (units per day)",
    "difference_basal_units_per_day": "Difference in basal insulin (units per day)",
    "difference_manual_bolus_units_per_day": "Difference in manual bolus (units per day)",
}

# The glucose levels drawn on the glucose panel, in mg/dL.
TARGET_RANGE_LOWER_MGDL = 70.0
TARGET_RANGE_UPPER_MGDL = 180.0
VERY_LOW_GLUCOSE_MGDL = 54.0
TARGET_RANGE_BAND_ALPHA = 0.15

# House font sizes (STYLE.md section 4).
FONT_SIZE_TITLE = 15
FONT_SIZE_AXIS_LABEL = 14
FONT_SIZE_TICK = 12
FONT_SIZE_LEGEND = 11
FONT_SIZE_ANNOTATION = 13

# Figure sizes in inches, and the house resolution of a saved figure.
PERSON_FIGURE_SIZE_INCHES = (13.0, 10.0)
PERSON_PANEL_HEIGHT_RATIOS = [3, 2, 2]  # glucose, basal rate, boluses
DIFFERENCE_FIGURE_SIZE_INCHES = (8.0, 5.5)
SAVED_DOTS_PER_INCH = 300

# Line widths. The scheduled basal rate is drawn wide and underneath, so that an arm
# running exactly the scheduled rate is still seen as a thin line on a grey one.
GLUCOSE_LINE_WIDTH = 1.6
RECORDED_GLUCOSE_LINE_WIDTH = 2.2
SCHEDULED_BASAL_LINE_WIDTH = 4.0
ARM_BASAL_LINE_WIDTH = 1.4
BOLUS_STEM_LINE_WIDTH = 1.4
BOLUS_MARKER_SIZE = 4

# The bolus panel keeps room above its tallest stem for the carb entries, which sit at
# this height of the panel (0 is the bottom, 1 the top) with their grams just above.
BOLUS_PANEL_HEADROOM_FACTOR = 1.45
CARB_MARKER_PANEL_HEIGHT = 0.86
CARB_TEXT_PANEL_HEIGHT = 0.91

# The legend of the paired-difference figure sits this far below the panel (a fraction
# of the panel's height; negative is below the horizontal axis and its label).
DIFFERENCE_LEGEND_PANEL_HEIGHT = -0.10

# Times are shown in UTC, the timezone of every time in the records.
TIME_AXIS_TIMEZONE = datetime.timezone.utc


# ---------------------------------------------------------------------------
# One person: the arms over time
# ---------------------------------------------------------------------------

def plot_person_arms(traces_by_arm, start_time, end_time, title, output_path):
    """Draw one person's arms between two times as three stacked panels, and save it.

    `traces_by_arm` is a dictionary from arm name to that arm's trace
    (records.TRACE_COLUMNS). The panels share the time axis:

      1. glucose: the recorded glucose in grey and each arm as a line, with the
         70-180 mg/dL range shaded and a line at 54 mg/dL;
      2. basal rate: the scheduled rate in grey and each arm's rate as a step line;
      3. boluses: each arm's automatic boluses and the person's manual boluses as
         stems, with the carb entries marked along the top with their grams.

    The stems of the arms are set a fraction of a 5-minute step apart, so that two arms
    that bolus at the same step do not hide each other. `title` is drawn above the
    panels; pass None or "" for a figure without one.
    """
    if len(traces_by_arm) == 0:
        raise ValueError("There is no arm to draw.")
    if len(traces_by_arm) > len(ARM_COLOURS):
        raise ValueError(
            f"There are {len(traces_by_arm)} arms and only {len(ARM_COLOURS)} arm colours."
        )

    # Read each arm's trace and keep the steps between the two times.
    arm_names = list(traces_by_arm.keys())
    shown_traces = {}
    for arm_name in arm_names:
        trace = traces_by_arm[arm_name]
        is_shown = (trace["time"] >= start_time) & (trace["time"] < end_time)
        shown_traces[arm_name] = trace[is_shown]

    # The record (recorded glucose, scheduled basal rate, manual boluses, carb entries)
    # is the same in every arm, so it is read from the first one.
    record_trace = shown_traces[arm_names[0]]

    figure, (glucose_axis, basal_axis, bolus_axis) = plt.subplots(
        3,
        1,
        sharex=True,
        figsize=PERSON_FIGURE_SIZE_INCHES,
        gridspec_kw={"height_ratios": PERSON_PANEL_HEIGHT_RATIOS},
    )

    # Panel 1, glucose: the target range, the line at 54, the record, then each arm.
    glucose_axis.axhspan(
        TARGET_RANGE_LOWER_MGDL,
        TARGET_RANGE_UPPER_MGDL,
        color=COLOUR_70_TO_180,
        alpha=TARGET_RANGE_BAND_ALPHA,
        linewidth=0,
        zorder=0,
    )
    glucose_axis.axhline(
        VERY_LOW_GLUCOSE_MGDL, color=COLOUR_BELOW_54, linestyle="--", linewidth=1.2, zorder=1
    )
    glucose_axis.plot(
        record_trace["time"],
        record_trace["recorded_glucose_mgdl"],
        color=COLOUR_RECORDED,
        linewidth=RECORDED_GLUCOSE_LINE_WIDTH,
        zorder=2,
    )
    for arm_number, arm_name in enumerate(arm_names):
        arm_trace = shown_traces[arm_name]
        glucose_axis.plot(
            arm_trace["time"],
            arm_trace["glucose_mgdl"],
            color=ARM_COLOURS[arm_number],
            linewidth=GLUCOSE_LINE_WIDTH,
            zorder=3,
        )
    glucose_axis.set_ylabel("Glucose (mg/dL)", fontsize=FONT_SIZE_AXIS_LABEL)

    # Panel 2, basal rate: the scheduled rate underneath, then each arm's rate. A rate
    # holds from the start of its step to the start of the next one (a "post" step).
    basal_axis.step(
        record_trace["time"],
        record_trace["scheduled_basal_units_per_hour"],
        where="post",
        color=COLOUR_RECORDED,
        linewidth=SCHEDULED_BASAL_LINE_WIDTH,
        alpha=0.6,
        zorder=1,
    )
    for arm_number, arm_name in enumerate(arm_names):
        arm_trace = shown_traces[arm_name]
        basal_axis.step(
            arm_trace["time"],
            arm_trace["temp_basal_units_per_hour"],
            where="post",
            color=ARM_COLOURS[arm_number],
            linewidth=ARM_BASAL_LINE_WIDTH,
            zorder=2,
        )
    basal_axis.set_ylim(bottom=0)
    basal_axis.set_ylabel("Basal rate\n(units per hour)", fontsize=FONT_SIZE_AXIS_LABEL)

    # Panel 3, boluses: the manual boluses at their step, then each arm's automatic
    # boluses a fraction of a step later. Only the steps with a bolus get a stem.
    largest_bolus_units = 0.0
    manual_bolus_rows = record_trace[record_trace["manual_bolus_units"] > 0]
    draw_stems(
        bolus_axis,
        manual_bolus_rows["time"],
        manual_bolus_rows["manual_bolus_units"],
        COLOUR_MANUAL_BOLUS,
    )
    if len(manual_bolus_rows) > 0:
        largest_bolus_units = float(manual_bolus_rows["manual_bolus_units"].max())
    for arm_number, arm_name in enumerate(arm_names):
        arm_trace = shown_traces[arm_name]
        automatic_bolus_rows = arm_trace[arm_trace["automatic_bolus_units"] > 0]
        offset_within_step = STEP * (arm_number + 1) / (len(arm_names) + 1)
        draw_stems(
            bolus_axis,
            automatic_bolus_rows["time"] + offset_within_step,
            automatic_bolus_rows["automatic_bolus_units"],
            ARM_COLOURS[arm_number],
        )
        if len(automatic_bolus_rows) > 0:
            largest_bolus_units = max(
                largest_bolus_units, float(automatic_bolus_rows["automatic_bolus_units"].max())
            )
    if largest_bolus_units == 0.0:
        largest_bolus_units = 1.0  # no bolus at all: keep a plain 0-to-1 axis
    bolus_axis.set_ylim(0, largest_bolus_units * BOLUS_PANEL_HEADROOM_FACTOR)
    bolus_axis.set_ylabel("Bolus (units)", fontsize=FONT_SIZE_AXIS_LABEL)

    # The carb entries along the top of the bolus panel: a marker at the time of the
    # entry and its grams above it. The heights are fractions of the panel, not units.
    carb_entry_rows = record_trace[record_trace["carbs_entered_grams"] > 0]
    time_and_panel_height = bolus_axis.get_xaxis_transform()
    for carb_entry in carb_entry_rows.itertuples():
        bolus_axis.plot(
            [carb_entry.time],
            [CARB_MARKER_PANEL_HEIGHT],
            marker="v",
            color=COLOUR_CARB_ENTRY,
            markersize=7,
            linestyle="none",
            transform=time_and_panel_height,
            clip_on=False,
        )
        bolus_axis.text(
            carb_entry.time,
            CARB_TEXT_PANEL_HEIGHT,
            f"{carb_entry.carbs_entered_grams:.0f} g",
            transform=time_and_panel_height,
            horizontalalignment="center",
            verticalalignment="bottom",
            fontsize=FONT_SIZE_LEGEND,
            color=COLOUR_CARB_ENTRY,
        )

    # The shared time axis: the two times asked for, with dates and hours in UTC.
    bolus_axis.set_xlim(start_time, end_time)
    time_locator = matplotlib_dates.AutoDateLocator(tz=TIME_AXIS_TIMEZONE)
    bolus_axis.xaxis.set_major_locator(time_locator)
    bolus_axis.xaxis.set_major_formatter(
        matplotlib_dates.ConciseDateFormatter(time_locator, tz=TIME_AXIS_TIMEZONE)
    )
    bolus_axis.set_xlabel("Time (UTC)", fontsize=FONT_SIZE_AXIS_LABEL)
    for axis in (glucose_axis, basal_axis, bolus_axis):
        axis.tick_params(labelsize=FONT_SIZE_TICK)
        axis.spines["top"].set_visible(False)
        axis.spines["right"].set_visible(False)
    figure.align_ylabels([glucose_axis, basal_axis, bolus_axis])

    # One legend for the whole figure, under the panels: the arms first (an arm has the
    # same colour in every panel), then the record and the reference levels.
    legend_handles = []
    for arm_number, arm_name in enumerate(arm_names):
        legend_handles.append(
            Line2D([], [], color=ARM_COLOURS[arm_number], linewidth=2, label=arm_name)
        )
    legend_handles.append(
        Line2D(
            [], [], color=COLOUR_RECORDED, linewidth=RECORDED_GLUCOSE_LINE_WIDTH,
            label="Recorded glucose",
        )
    )
    legend_handles.append(
        Line2D(
            [], [], color=COLOUR_RECORDED, linewidth=SCHEDULED_BASAL_LINE_WIDTH, alpha=0.6,
            label="Scheduled basal rate",
        )
    )
    legend_handles.append(
        Line2D(
            [], [], color=COLOUR_MANUAL_BOLUS, linewidth=BOLUS_STEM_LINE_WIDTH, marker="o",
            markersize=BOLUS_MARKER_SIZE, label="Manual bolus",
        )
    )
    legend_handles.append(
        Line2D(
            [], [], color=COLOUR_CARB_ENTRY, marker="v", markersize=7, linestyle="none",
            label="Carb entry (grams)",
        )
    )
    legend_handles.append(
        Patch(
            facecolor=COLOUR_70_TO_180, alpha=TARGET_RANGE_BAND_ALPHA * 2,
            label="70-180 mg/dL",
        )
    )
    legend_handles.append(
        Line2D([], [], color=COLOUR_BELOW_54, linestyle="--", linewidth=1.2, label="54 mg/dL")
    )
    if title:
        figure.suptitle(title, fontsize=FONT_SIZE_TITLE)
    figure.tight_layout()
    figure.legend(
        handles=legend_handles,
        loc="upper center",
        bbox_to_anchor=(0.5, 0.0),
        ncol=4,
        fontsize=FONT_SIZE_LEGEND,
        frameon=False,
    )

    # Write the figure and close it, so that a long run does not keep figures in memory.
    figure.savefig(output_path, dpi=SAVED_DOTS_PER_INCH, bbox_inches="tight")
    plt.close(figure)


def draw_stems(axis, times, units, colour):
    """Draw one stem for each bolus: a line from zero up to its units, with a dot on top."""
    if len(times) == 0:
        return
    axis.vlines(times, 0, units, color=colour, linewidth=BOLUS_STEM_LINE_WIDTH)
    axis.plot(
        times, units, marker="o", markersize=BOLUS_MARKER_SIZE, linestyle="none", color=colour
    )


# ---------------------------------------------------------------------------
# A group of people: paired differences
# ---------------------------------------------------------------------------

def plot_paired_differences(differences, outcome_column, title, output_path):
    """Draw one dot per person for one paired-difference column, and save it.

    `differences` is the table of scoring.paired_differences and `outcome_column` one
    of its "difference_<outcome>" columns. The people are sorted by their difference
    and drawn left to right, with a line at zero and a line at the mean. The people are
    not named: the horizontal axis carries no alias. People without a difference (NaN)
    are left out. `title` is drawn above the panel; pass None or "" for none.
    """
    # Read the column, leave out the people without a difference, and sort.
    all_values = differences[outcome_column].to_numpy(dtype=float)
    values = np.sort(all_values[~np.isnan(all_values)])
    if len(values) == 0:
        raise ValueError(f"No person has a value in the column '{outcome_column}'.")
    positions = np.arange(1, len(values) + 1)
    mean_difference = float(np.mean(values))

    # The colour and the axis label of this outcome.
    dot_colour = OUTCOME_COLOURS.get(outcome_column, COLOUR_PRIMARY)
    axis_label = OUTCOME_AXIS_LABELS.get(outcome_column, outcome_column)

    # Draw the zero line and the mean line underneath, then the dots.
    figure, axis = plt.subplots(figsize=DIFFERENCE_FIGURE_SIZE_INCHES)
    axis.axhline(0.0, color=COLOUR_REFERENCE_LINE, linestyle=":", linewidth=1.5, zorder=1, label="Zero")
    axis.axhline(mean_difference, color=COLOUR_ACCENT, linestyle="--", linewidth=1.5, zorder=2, label="Mean")
    axis.plot(
        positions,
        values,
        marker="o",
        markersize=7,
        linestyle="none",
        color=dot_colour,
        markeredgecolor=COLOUR_ACCENT,
        markeredgewidth=0.6,
        zorder=3,
        label="One person",
    )

    # The horizontal axis only orders the people, so it has a label and no ticks.
    axis.set_xlim(0, len(values) + 1)
    axis.set_xticks([])
    axis.set_xlabel("People, sorted by their difference", fontsize=FONT_SIZE_AXIS_LABEL)
    axis.set_ylabel(axis_label, fontsize=FONT_SIZE_AXIS_LABEL)
    axis.tick_params(labelsize=FONT_SIZE_TICK)
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)
    if title:
        axis.set_title(title, fontsize=FONT_SIZE_TITLE)

    # The legend goes under the panel in one row, where it cannot cover a dot.
    axis.legend(
        loc="upper center",
        bbox_to_anchor=(0.5, DIFFERENCE_LEGEND_PANEL_HEIGHT),
        ncol=3,
        fontsize=FONT_SIZE_LEGEND,
        frameon=False,
    )

    # Write the figure and close it.
    figure.tight_layout()
    figure.savefig(output_path, dpi=SAVED_DOTS_PER_INCH, bbox_inches="tight")
    plt.close(figure)
