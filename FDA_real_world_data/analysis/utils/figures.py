"""Shared figure pieces for the FDA analyses: the stacked glycemic-range bar.

One drawing of the five-band stacked bar for every analysis that shows
time in ranges (MC, 2026-11-05: "Is there a unified stacked bar plotter
across the whole project?" There was not; analysis 8-1, IR-2, IR-6, 8-7,
the RFAI outcomes, and the NMA figures each drew their own). The
conventions are the IR-2 figure's, the house pattern since 2026-08:

- the five bands in COLORS_STACKED_BAR, bottom to top <54, 54-70, 70-180,
  180-250, >250, white seams between them;
- an in-bar label on a band tall enough to hold one (IN_BAR_LABEL_MIN);
- the <54 and 54-70 bands are too thin for in-bar labels, so each bar gets
  two unboxed callouts with a fixed-length leader from the top of its band,
  the <70 total on the left and <54 on the right;
- a >250 band too short for an in-bar label is called out above the top of
  the bar with the same kind of leader, and set_stacked_bar_ylim leaves room
  for it above 100% (MC, 2026-12-15, on compiled draft 30: "Should be in the
  core code and updated anywhere it was too small to show the annotation");
- where two bars are compared (temporary basal beside autobolus), dashed
  connectors join each band boundary of one bar to the same boundary of
  the other, the top of the stack left out.

Every figure of the reports is saved through `save_figure`, which letters its
panels (`letter_panels`): "(a) name", "(b) name", ... in reading order, bold,
left-aligned over the panel, and wrapped to the panel's width (MC,
2026-12-16, on compiled draft 31: "titles are a little cramped. Also, review
how subfigures are labeled throughout the report - then standardize and
automate in the code").

Analysis 8-1 and, since 2026-11-17, the PLN-1008 figures (8.1a, 12.1a, 8.2d,
8.3c) draw through these; the other analyses move to them when their reports
are next refreshed (execution plan Step 7). `disjoint_bands` and
`mean_bands_by_user` derive the five bands from the cumulative endpoints of an
endpoints table, the PLN-1008 way: each user's mean first, then the mean
across users (equal user weight).
"""
import re
import textwrap
import weakref
from typing import Dict, List, Tuple

import pandas as pd

from utils.constants import COLORS_STACKED_BAR, FONT, STACKED_BAR_PCT_DECIMALS

BANDS = ["<54", "54-70", "70-180", "180-250", ">250"]
BAND_LABELS = ["<54 mg/dL\n(Very Low)", "54-70 mg/dL\n(Low)", "70-180 mg/dL\n(In Range)",
               "180-250 mg/dL\n(High)", ">250 mg/dL\n(Very High)"]
LOW_BANDS = ("<54", "54-70")
LOW_BAND_LEADER = 6.0       # leader length in percent-of-time units
LOW_BAND_CALLOUT_DX = 0.16  # the callouts' offsets from the bar's centre, at a bar width of 0.5
# The same offset for a figure of few, wide bars, where the default leaves the two callouts far apart
# (MC, 2026-12-08, on the five-arm figure of the meal announcement analysis 1: "bring the annotations a little closer together").
LOW_BAND_CALLOUT_DX_WIDE_BARS = 0.11
IN_BAR_LABEL_MIN = 4.0      # a band shorter than this gets no in-bar label
CONNECTOR_TOP_LIMIT = 99.0  # a boundary at or above this is the top of the stack
# The callout of time above 250 mg/dL above the top of the bar (stacked_bar_with_callouts): its
# leader, and the room set_stacked_bar_ylim leaves above 100% in a figure that has one.
VERY_HIGH_CALLOUT_LEADER = 5.0
VERY_HIGH_CALLOUT_HEADROOM = 14.0
# The axes on which a >250 callout was drawn, read by set_stacked_bar_ylim.
_AXES_WITH_VERY_HIGH_CALLOUT = weakref.WeakSet()

# A figure that fills a page of the report (MC, 2026-12-09: "scale the figures so they ideally take
# up a single page with their captions"). The report tools draw every picture as wide as the text
# and no taller than the text less the room of a caption (tools/report/postprocess_docx.py), so a
# figure of these proportions takes up the page with its caption.
PAGE_TEXT_WIDTH_INCHES = 6.5      # a portrait Letter page between one-inch margins
PAGE_FIGURE_HEIGHT_INCHES = 8.0   # the nine inches of text height less one inch for the caption

# The line joining the two values of one pair in the paired figures of the preset analyses (8-2, 8-3,
# 8-4), a few dozen pairs each. Drawn above the boxes so the boxes do not fade it. MC, 2026-12-14, on
# the former gray at opacity 0.3 and width 0.5: "not dark enough. Hard to see"; then, 2026-12-16, on
# gray at opacity 0.5 and width 0.8: "They're still pretty faint and thin".
PAIRED_LINE_STYLE = {"color": "#333333", "alpha": 0.85, "lw": 1.4, "ms": 4, "zorder": 3}


# The panel label (letter_panels): its size, the share of the panel's width one character of it takes
# (bold sans serif, measured roughly), and the vertical gap that tells one row of panels from the next.
PANEL_LABEL_FONT_SIZE = 15
PANEL_LABEL_CHARACTER_WIDTH = 0.62
PANEL_ROW_TOLERANCE = 0.02
FIGURE_DPI = 300
_EXISTING_PANEL_LETTER = re.compile(r"^\s*\(([a-z]|[ivx]+)\)\s*")


def _figure_panels(fig) -> List:
    """The panels of a figure in reading order (left to right, then top to bottom): every axes that is
    drawn, less colorbars and the twin of another panel (same place on the page)."""
    panels, places = [], set()
    for ax in fig.axes:
        if not ax.get_visible() or not ax.axison or ax.get_label() == "<colorbar>":
            continue
        box = ax.get_position()
        place = (round(box.x0, 3), round(box.y0, 3), round(box.x1, 3), round(box.y1, 3))
        if place in places:
            continue
        places.add(place)
        panels.append(ax)
    rows = []
    for ax in sorted(panels, key=lambda a: -a.get_position().y1):
        top = ax.get_position().y1
        if rows and abs(rows[-1][0] - top) <= PANEL_ROW_TOLERANCE:
            rows[-1][1].append(ax)
        else:
            rows.append([top, [ax]])
    return [ax for _, row in rows for ax in sorted(row, key=lambda a: a.get_position().x0)]


def letter_panels(fig) -> None:
    """Letter the panels of a figure of two or more panels: "(a) name", "(b) name", ... in reading
    order, each over its panel, bold, left-aligned, at PANEL_LABEL_FONT_SIZE, its colour kept (the
    meal announcement figures colour a panel's name by its endpoint), and wrapped to the panel's
    width so that it never runs into its neighbour. The name is the panel's title as drawn, a letter
    the code had already written dropped; a panel with no title gets its letter alone. A figure of
    one panel is left as it is. The letters restart in each picture, so each part of a figure drawn
    as several pictures has its own (a), (b), ..."""
    panels = _figure_panels(fig)
    if len(panels) < 2:
        return
    figure_width_points = fig.get_size_inches()[0] * 72
    for index, ax in enumerate(panels):
        titles = [ax.title, ax._left_title, ax._right_title]
        drawn = next((title for title in titles if title.get_text().strip()), None)
        name = _EXISTING_PANEL_LETTER.sub("", drawn.get_text()).strip() if drawn else ""
        colour = drawn.get_color() if drawn else "black"
        for title in titles:
            title.set_text("")
        label = f"({chr(97 + index)}) {name}".strip()
        width_points = ax.get_position().width * figure_width_points
        characters = max(8, int(width_points / (PANEL_LABEL_FONT_SIZE * PANEL_LABEL_CHARACTER_WIDTH)))
        wrapped = "\n".join(textwrap.fill(line, characters) for line in label.split("\n"))
        ax.set_title(wrapped, loc="left", fontsize=PANEL_LABEL_FONT_SIZE, fontweight="bold", color=colour)


def save_figure(fig, path: str) -> None:
    """Save a figure of the reports: its panels lettered (letter_panels), at FIGURE_DPI with a tight
    bounding box. The figure's own layout is kept; a figure whose wrapped labels need more room makes
    it before it is saved."""
    letter_panels(fig)
    fig.savefig(path, dpi=FIGURE_DPI, bbox_inches="tight")


def full_page_figsize(width_inches: float) -> Tuple[float, float]:
    """The figsize of a figure that fills a portrait page with its caption:
    `width_inches` wide (the drawing width, which sets how large the text reads
    once the picture is scaled to the page) and as tall as the page allows."""
    return width_inches, width_inches * PAGE_FIGURE_HEIGHT_INCHES / PAGE_TEXT_WIDTH_INCHES

# The cumulative endpoints of an endpoints table that the five bands are cut
# from: time below 54, below 70, in range, above 180, above 250, in percent.
ENDPOINT_COLUMNS = {"below_54": "tbr_very_low", "below_70": "tbr", "in_range": "tir",
                    "above_180": "tar", "above_250": "tar_very_high"}


def disjoint_bands(frame: pd.DataFrame, columns: Dict[str, str] = ENDPOINT_COLUMNS) -> pd.DataFrame:
    """The five bands, bottom to top, from the cumulative endpoints: one row per
    input row, the same index. 54-70 is below 70 less below 54; 180-250 is
    above 180 less above 250."""
    c = columns
    return pd.DataFrame({
        "<54": frame[c["below_54"]],
        "54-70": frame[c["below_70"]] - frame[c["below_54"]],
        "70-180": frame[c["in_range"]],
        "180-250": frame[c["above_180"]] - frame[c["above_250"]],
        ">250": frame[c["above_250"]],
    }, index=frame.index)


def mean_bands_by_user(frame: pd.DataFrame, user_col: str = "_userId",
                       columns: Dict[str, str] = ENDPOINT_COLUMNS) -> Tuple[Dict[str, float], int]:
    """Each band's mean within user, then the mean across users (equal user
    weight), and the number of users. An empty frame gives zeros and 0."""
    bands = disjoint_bands(frame, columns)
    bands[user_col] = frame[user_col].to_numpy()
    per_user = bands.groupby(user_col)[BANDS].mean()
    means = {band: (float(per_user[band].mean()) if len(per_user) else 0.0) for band in BANDS}
    return means, int(len(per_user))


def percent(value: float) -> str:
    return f"{value:.{STACKED_BAR_PCT_DECIMALS}f}%"


def stacked_bar_with_callouts(ax, x: float, means: Dict[str, float], width: float, legend: bool,
                              callout_dx: float = LOW_BAND_CALLOUT_DX,
                              call_out_very_high: bool = False) -> List[float]:
    """One stacked bar of the five bands at x, in-bar labels on the bands
    tall enough to hold one, and the two low-band callouts. `means` maps
    each band to its percent of time. `callout_dx` is the callouts' offset
    from the bar's centre at a bar width of 0.5 (LOW_BAND_CALLOUT_DX, or
    LOW_BAND_CALLOUT_DX_WIDE_BARS where the bars are few and wide). The time
    above 250 mg/dL is called out above the top of the bar, with a leader like
    the low-band callouts, when its band is too short for an in-bar label, or
    always with `call_out_very_high` (MC, 2026-12-15, on compiled draft 30: "The
    annotation for time above 250 needs to be added like the below range
    numbers", then "Should be in the core code and updated anywhere it was too
    small to show the annotation"). The figure then sets its y axis with
    set_stacked_bar_ylim, which leaves room for the callout. Returns the band
    boundaries (cumulative tops) for connect_band_boundaries."""
    bottom, tops = 0.0, []
    for band, band_label in zip(BANDS, BAND_LABELS):
        v = max(0.0, means[band])
        ax.bar(x, v, width, bottom=bottom, color=COLORS_STACKED_BAR[band],
               label=band_label if legend else "_nolegend_", edgecolor="white", lw=0.5)
        in_bar = v >= IN_BAR_LABEL_MIN and not (band == ">250" and call_out_very_high)
        if in_bar and band not in LOW_BANDS:
            ax.text(x, bottom + v / 2, percent(v), ha="center", va="center", fontsize=FONT["annotation"])
        bottom += v
        tops.append(bottom)
    below_54 = max(0.0, means["<54"])
    below_70 = below_54 + max(0.0, means["54-70"])
    dx = callout_dx * width / 0.5
    for offset, anchor, text in ((-dx, below_70, percent(below_70)), (dx, below_54, percent(below_54))):
        ax.annotate(text, xy=(x + offset, anchor), xytext=(x + offset, anchor + LOW_BAND_LEADER),
                    ha="center", va="bottom", fontsize=FONT["annotation"], color="black",
                    arrowprops={"arrowstyle": "-", "color": "#555555", "linewidth": 1.0})
    very_high = max(0.0, means[">250"])
    if call_out_very_high or very_high < IN_BAR_LABEL_MIN:
        top = tops[-1]
        ax.annotate(percent(very_high), xy=(x, top), xytext=(x, top + VERY_HIGH_CALLOUT_LEADER),
                    ha="center", va="bottom", fontsize=FONT["annotation"], color="black",
                    arrowprops={"arrowstyle": "-", "color": "#555555", "linewidth": 1.0})
        _AXES_WITH_VERY_HIGH_CALLOUT.add(ax)
    return tops


def set_stacked_bar_ylim(ax, top: float = 100.0):
    """The y axis of a stacked-bar panel: 0 to `top`, or to 100% plus
    VERY_HIGH_CALLOUT_HEADROOM when a panel of the same figure has a callout of
    time above 250 mg/dL, so every panel of a figure keeps one scale. The ticks
    stop at 100%."""
    if any(other in _AXES_WITH_VERY_HIGH_CALLOUT for other in ax.figure.axes):
        top = max(top, 100.0 + VERY_HIGH_CALLOUT_HEADROOM)
    ax.set_ylim(0, top)
    ax.set_yticks([tick for tick in range(0, 101, 20)])


def connect_band_boundaries(ax, x1: float, x2: float, tops1: List[float], tops2: List[float], width: float):
    """Dashed connectors from each band boundary of the bar at x1 to the same
    boundary of the bar at x2, the top of the stack left out."""
    for top1, top2 in zip(tops1, tops2):
        if top1 < CONNECTOR_TOP_LIMIT and top2 < CONNECTOR_TOP_LIMIT:
            ax.plot([x1 + width / 2, x2 - width / 2], [top1, top2], ls="--", color="black", lw=1, alpha=1)
