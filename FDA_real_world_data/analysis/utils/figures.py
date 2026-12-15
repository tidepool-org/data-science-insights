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
- where two bars are compared (temporary basal beside autobolus), dashed
  connectors join each band boundary of one bar to the same boundary of
  the other, the top of the stack left out.

Analysis 8-1 and, since 2026-11-17, the PLN-1008 figures (8.1a, 12.1a, 8.2d,
8.3c) draw through these; the other analyses move to them when their reports
are next refreshed (execution plan Step 7). `disjoint_bands` and
`mean_bands_by_user` derive the five bands from the cumulative endpoints of an
endpoints table, the PLN-1008 way: each user's mean first, then the mean
across users (equal user weight).
"""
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

# A figure that fills a page of the report (MC, 2026-12-09: "scale the figures so they ideally take
# up a single page with their captions"). The report tools draw every picture as wide as the text
# and no taller than the text less the room of a caption (tools/report/postprocess_docx.py), so a
# figure of these proportions takes up the page with its caption.
PAGE_TEXT_WIDTH_INCHES = 6.5      # a portrait Letter page between one-inch margins
PAGE_FIGURE_HEIGHT_INCHES = 8.0   # the nine inches of text height less one inch for the caption

# The line joining the two values of one pair in the paired figures of the preset analyses (8-2, 8-3,
# 8-4), a few dozen pairs each. Drawn above the boxes so the boxes do not fade it. MC, 2026-12-14, on
# the former gray at opacity 0.3 and width 0.5: "not dark enough. Hard to see".
PAIRED_LINE_STYLE = {"color": "#4D4D4D", "alpha": 0.5, "lw": 0.8, "ms": 3, "zorder": 3}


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
                              callout_dx: float = LOW_BAND_CALLOUT_DX, unlabeled_bands: Tuple[str, ...] = ()) -> List[float]:
    """One stacked bar of the five bands at x, in-bar labels on the bands
    tall enough to hold one, and the two low-band callouts. `means` maps
    each band to its percent of time. `callout_dx` is the callouts' offset
    from the bar's centre at a bar width of 0.5 (LOW_BAND_CALLOUT_DX, or
    LOW_BAND_CALLOUT_DX_WIDE_BARS where the bars are few and wide). A band in
    `unlabeled_bands` gets no in-bar label (MC, 2026-12-11, on the tercile
    stacked bars: no label for time above 250 mg/dL). Returns the band
    boundaries (cumulative tops) for connect_band_boundaries."""
    bottom, tops = 0.0, []
    for band, band_label in zip(BANDS, BAND_LABELS):
        v = max(0.0, means[band])
        ax.bar(x, v, width, bottom=bottom, color=COLORS_STACKED_BAR[band],
               label=band_label if legend else "_nolegend_", edgecolor="white", lw=0.5)
        if v >= IN_BAR_LABEL_MIN and band not in LOW_BANDS and band not in unlabeled_bands:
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
    return tops


def connect_band_boundaries(ax, x1: float, x2: float, tops1: List[float], tops2: List[float], width: float):
    """Dashed connectors from each band boundary of the bar at x1 to the same
    boundary of the bar at x2, the top of the stack left out."""
    for top1, top2 in zip(tops1, tops2):
        if top1 < CONNECTOR_TOP_LIMIT and top2 < CONNECTOR_TOP_LIMIT:
            ax.plot([x1 + width / 2, x2 - width / 2], [top1, top2], ls="--", color="black", lw=1, alpha=1)
