"""
=============================================================================
Analysis 8.8: Glycemic Outcomes Stratified by Carbohydrate Consumption
               Consistency
FDA 510(k) Submission: Loop Autobolus Feature
=============================================================================

Objective: Evaluate glycemic outcomes stratified by carbohydrate consumption
consistency across delivery strategy periods to assess potential confounding
variables from dietary behavior changes.

Rationale: Changes in dietary habits between the temporary basal and autobolus
periods could confound the observed treatment effect.  By stratifying users
based on carbohydrate intake consistency, this analysis examines whether the
treatment effect differs between users who maintained stable dietary patterns
versus those who changed their eating habits.

Population: Users with valid TB→AB transitions with reported carbohydrate data
in both temporary basal and autobolus halves of the user's best surviving
segment. The transition backbone now emits multiple ranked segments per user
(`segment_rank`); `load_transition_endpoints` picks the lowest-rank segment
that survives cohort, CBG-coverage, and guardrail filters, and carb data is
attributed to that same segment via `tb_to_ab_seg1_start`.

Definitions:
- Consistent carbohydrate consumption: ≤25% change in total reported
  carbohydrates between periods
- Inconsistent carbohydrate consumption: >25% change in total reported
  carbohydrates between periods

Inputs:
- dev.fda_510k_rwd.glycemic_endpoints_transition  (long: _userId,
                                                   tb_to_ab_seg1_start,
                                                   segment_rank, segment, ...)
- dev.fda_510k_rwd.valid_transition_guardrails     (_userId, segment_start,
                                                    violation_count)
- dev.fda_510k_rwd.valid_transition_carbs           (_userId, carb_grams,
                                                     carb_timestamp,
                                                     tb_to_ab_seg1_start,
                                                     segment_rank, segment)

Outputs:
- Table 8.8a: Carbohydrate Consumption by Delivery Strategy Period
- Table 8.8b: Glycemic Outcomes — Consistent Carbohydrate Consumers (±25%)
- Table 8.8c: Glycemic Outcomes — Inconsistent Carbohydrate Consumers (>25%)
- Table 8.8d: Comparison of Treatment Effect by Carbohydrate Consistency
- Figure 8.8a: Distribution of Carbohydrate Change Between Periods
- Figure 8.8b: Treatment Effect on TIR by Carbohydrate Consistency Group
- Figure 8.8c: Individual Paired Outcomes by Carbohydrate Consistency
=============================================================================
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from scipy import stats
from typing import Dict, Optional, Tuple
import os
import shutil

# =============================================================================
# Configuration
# =============================================================================
OUTPUT_DIR = "outputs/analysis_8_8"
SEG1 = "tb_to_ab_seg1"  # temp basal period
SEG2 = "tb_to_ab_seg2"  # autobolus period
SEGMENT_DAYS = 14
CHO_CHANGE_THRESHOLD = 0.25  # 25% change threshold

# Glycemic endpoints: (display_name, col_prefix, unit)
GLYCEMIC_OUTCOMES = [
    ("TIR 70–180 mg/dL (%)",           "tir",           "%"),
    ("TBR <70 mg/dL (%)",              "tbr",           "%"),
    ("TBR <54 mg/dL (%)",              "tbr_very_low",  "%"),
    ("TAR >180 mg/dL (%)",             "tar",           "%"),
    ("Mean glucose (mg/dL)",            "mean_glucose",  "mg/dL"),
    ("CV (%)",                          "cv",            "%"),
]

from utils.constants import FONT, COLORS_PRIMARY, COLORS_SECONDARY, COLORS_ACCENT
from utils.figures import full_page_figsize
from utils.data_loading import CARB_ENTRY_MAX_GRAMS, CARB_ENTRY_MIN_GRAMS, load_transition_endpoints
from utils.spark_frames import to_pandas
from utils.statistics import test_normality, compute_paired_statistics, format_p
COLOR_CONSISTENT   = "#76D3A6"  # green — stable diet
COLOR_INCONSISTENT = "#FF8B7C"  # orange-red — changed diet
COLOR_IMPROVED   = "#0072B2"  # Wong colorblind-safe blue
COLOR_WORSENED   = "#D55E00"  # Wong colorblind-safe vermilion
COLOR_MEAN_LINE  = "#8B0000"  # the mean line of a histogram of paired differences, as in Figure 8.1b
# Figure 8.8c: the paired panels over the histograms of the paired differences (MC, 2026-12-11).
PAIRED_FIGURE_WIDTH_INCHES = 14
PAIRED_FIGURE_ROW_HEIGHT_RATIOS = (3, 2)   # the paired panels, then the histograms
PAIRED_DIFFERENCE_BINS = 20                # as in the histograms of Figure 8.1b



# =============================================================================
# Data Loading
# =============================================================================

def load_data(spark, suffix: str = "") -> pd.DataFrame:
    """
    Load glycemic endpoints and carbohydrate data, apply filters, compute
    carbohydrate summary metrics per user per segment, classify users as
    consistent or inconsistent, and return a wide DataFrame.

    suffix='_box080' reads the parallel 0.80-box cohort tables.
    """
    wide = load_transition_endpoints(spark, suffix=suffix)

    # --- Carbohydrate data ---
    carbs = to_pandas(spark.table(f"dev.fda_510k_rwd.valid_transition_carbs{suffix}"))
    # Plausible entries only, the bounds the cohort table applies when it
    # decides whether a period has carbohydrate data (cohort_constants).
    carbs["carb_grams"] = pd.to_numeric(carbs["carb_grams"], errors="coerce")
    carbs = carbs.loc[
        carbs["carb_grams"].notna()
        & (carbs["carb_grams"] >= CARB_ENTRY_MIN_GRAMS)
        & (carbs["carb_grams"] <= CARB_ENTRY_MAX_GRAMS)
    ]

    # Summarize carb data per (user, segment_key, half).
    # valid_transition_carbs carries every eligible segment per user; keying on
    # tb_to_ab_seg1_start attributes each carb entry to a specific segment,
    # matching how load_transition_endpoints picks one segment per user.
    carb_summary = (
        carbs.groupby(["_userId", "tb_to_ab_seg1_start", "segment"])
        .agg(
            total_cho=("carb_grams", "sum"),
            carb_entries=("carb_grams", "count"),
        )
        .reset_index()
    )
    carb_summary["daily_cho"] = carb_summary["total_cho"] / SEGMENT_DAYS
    carb_summary["entries_per_day"] = carb_summary["carb_entries"] / SEGMENT_DAYS

    # Pivot carb summary to wide, keyed on (user, tb_to_ab_seg1_start).
    carb_key = ["_userId", "tb_to_ab_seg1_start"]
    carb_seg1 = (
        carb_summary[carb_summary["segment"] == SEG1]
        .set_index(carb_key)
        .add_suffix("_seg1")
    )
    carb_seg2 = (
        carb_summary[carb_summary["segment"] == SEG2]
        .set_index(carb_key)
        .add_suffix("_seg2")
    )
    carb_wide = carb_seg1.join(carb_seg2, how="inner").reset_index()
    carb_wide = carb_wide.drop(columns=["segment_seg1", "segment_seg2"], errors="ignore")

    # --- Compute percent change in total CHO ---
    # Percent change from baseline: (seg2 - seg1) / seg1 * 100
    carb_wide["cho_pct_change"] = np.where(
        carb_wide["total_cho_seg1"] > 0,
        (carb_wide["total_cho_seg2"] - carb_wide["total_cho_seg1"]) / carb_wide["total_cho_seg1"] * 100,
        np.nan,
    )
    carb_wide["cho_abs_pct_change"] = carb_wide["cho_pct_change"].abs()

    # --- Classify consistency ---
    carb_wide["cho_consistent"] = (
        carb_wide["cho_abs_pct_change"] <= CHO_CHANGE_THRESHOLD * 100
    )
    carb_wide["cho_group"] = np.where(
        carb_wide["cho_consistent"],
        "Consistent (≤25%)",
        "Inconsistent (>25%)",
    )
    # Direction of change for inconsistent users
    carb_wide["cho_direction"] = np.select(
        [
            carb_wide["cho_pct_change"] > CHO_CHANGE_THRESHOLD * 100,
            carb_wide["cho_pct_change"] < -CHO_CHANGE_THRESHOLD * 100,
        ],
        ["Increased (>25%)", "Decreased (>25%)"],
        default="Stable",
    )

    # --- Merge with glycemic endpoints ---
    # Only keep users who have both carb data in both segments AND glycemic data,
    # matched to the same segment that load_transition_endpoints selected.
    merged = wide.merge(carb_wide, on=["_userId", "tb_to_ab_seg1_start"], how="inner")

    n_glyc = len(wide)
    n_carb_segments = len(carb_wide)
    n_carb_users = carb_wide["_userId"].nunique()
    n_merged = len(merged)
    print(f"  Users with paired glycemic data (best segment per user): {n_glyc}")
    print(
        f"  Segment-pairs with carb data in both halves: {n_carb_segments} "
        f"across {n_carb_users} distinct users (pre-cohort, all ranks)"
    )
    print(f"  Users in final analysis (glycemic + carb, best segment only): {n_merged}")
    print(
        f"  Consistent CHO: {merged['cho_consistent'].sum()} "
        f"({100 * merged['cho_consistent'].mean():.1f}%)"
    )
    print(
        f"  Inconsistent CHO: {(~merged['cho_consistent']).sum()} "
        f"({100 * (~merged['cho_consistent']).mean():.1f}%)"
    )
    print(merged["segment_rank_seg1"].value_counts().to_string())

    return merged


# =============================================================================
# Table 8.8a — Carbohydrate Consumption by Delivery Strategy Period
# =============================================================================

def create_table_8_8a(df: pd.DataFrame, output_dir: str) -> pd.DataFrame:
    """Carbohydrate consumption summary by delivery strategy period."""
    n_total = len(df)

    def _median_iqr(series):
        s = series.dropna()
        if len(s) < 3:
            return "N/A"
        return f"{s.median():.1f} ({s.quantile(0.25):.1f}, {s.quantile(0.75):.1f})"

    rows = []

    rows.append({
        "Metric": "Users with carb data, n",
        "Temp Basal": str(n_total),
        "Autobolus": str(n_total),
        "Difference": "—",
    })

    # Total CHO
    diff_total = df["total_cho_seg2"] - df["total_cho_seg1"]
    rows.append({
        "Metric": "Total CHO (g), median (IQR)",
        "Temp Basal": _median_iqr(df["total_cho_seg1"]),
        "Autobolus": _median_iqr(df["total_cho_seg2"]),
        "Difference": _median_iqr(diff_total),
    })

    # Daily CHO
    diff_daily = df["daily_cho_seg2"] - df["daily_cho_seg1"]
    rows.append({
        "Metric": "Daily CHO (g/day), median (IQR)",
        "Temp Basal": _median_iqr(df["daily_cho_seg1"]),
        "Autobolus": _median_iqr(df["daily_cho_seg2"]),
        "Difference": _median_iqr(diff_daily),
    })

    # CHO entries per day
    diff_entries = df["entries_per_day_seg2"] - df["entries_per_day_seg1"]
    rows.append({
        "Metric": "CHO entries per day, median (IQR)",
        "Temp Basal": _median_iqr(df["entries_per_day_seg1"]),
        "Autobolus": _median_iqr(df["entries_per_day_seg2"]),
        "Difference": _median_iqr(diff_entries),
    })

    # Consistency classification
    n_consistent = df["cho_consistent"].sum()
    n_inconsistent = n_total - n_consistent
    rows.append({
        "Metric": "Users with consistent CHO (±25%), n (%)",
        "Temp Basal": "",
        "Autobolus": "",
        "Difference": f"{n_consistent} ({100 * n_consistent / n_total:.1f}%)",
    })
    rows.append({
        "Metric": "Users with inconsistent CHO (>25% change), n (%)",
        "Temp Basal": "",
        "Autobolus": "",
        "Difference": f"{n_inconsistent} ({100 * n_inconsistent / n_total:.1f}%)",
    })

    # Direction among inconsistent users
    n_increased = (df["cho_direction"] == "Increased (>25%)").sum()
    n_decreased = (df["cho_direction"] == "Decreased (>25%)").sum()
    rows.append({
        "Metric": "— Increased CHO (>25%), n (%)",
        "Temp Basal": "",
        "Autobolus": "",
        "Difference": f"{n_increased} ({100 * n_increased / n_total:.1f}%)",
    })
    rows.append({
        "Metric": "— Decreased CHO (>25%), n (%)",
        "Temp Basal": "",
        "Autobolus": "",
        "Difference": f"{n_decreased} ({100 * n_decreased / n_total:.1f}%)",
    })

    table = pd.DataFrame(rows)
    out = f"{output_dir}/table_8_8a_carbohydrate_consumption.csv"
    table.to_csv(out, index=False)
    print(f"  Saved: {out}")
    return table


# =============================================================================
# Tables 8.8b/c — Glycemic Outcomes: In/Consistent Carbohydrate Consumers
# =============================================================================

def _create_glycemic_outcome_table(
    df: pd.DataFrame,
    group_label: str,
    output_dir: str,
    table_id: str,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Paired glycemic outcome comparison (AB vs TB) for a filtered subgroup.
    Returns (parametric_table, nonparametric_table).
    """
    parametric_rows = []
    nonparametric_rows = []

    for name, col_prefix, unit in GLYCEMIC_OUTCOMES:
        c1 = f"{col_prefix}_seg1"
        c2 = f"{col_prefix}_seg2"
        if c1 not in df.columns or c2 not in df.columns:
            print(f"  Warning: {c1}/{c2} not found, skipping {name}")
            continue

        s = compute_paired_statistics(df[c1], df[c2])
        ci_str = (
            f"({s['diff_ci_low']:.2f}, {s['diff_ci_hi']:.2f})"
            if not np.isnan(s["diff_ci_low"]) else "N/A"
        )

        parametric_rows.append({
            "Outcome": name,
            "Temp Basal (Mean ± SD)": f"{s['seg1_mean']:.2f} ± {s['seg1_sd']:.2f}",
            "Autobolus (Mean ± SD)": f"{s['seg2_mean']:.2f} ± {s['seg2_sd']:.2f}",
            "Δ (AB − TB)": f"{s['diff_mean']:.2f} ± {s['diff_sd']:.2f}",
            "95% CI": ci_str,
            "p-value": format_p(s["p_ttest"]),
            "n": s["n_pairs"],
        })

        nonparametric_rows.append({
            "Outcome": name,
            "Temp Basal (Median [IQR])": (
                f"{s['seg1_median']:.2f} [{s['seg1_q1']:.2f}, {s['seg1_q3']:.2f}]"
            ),
            "Autobolus (Median [IQR])": (
                f"{s['seg2_median']:.2f} [{s['seg2_q1']:.2f}, {s['seg2_q3']:.2f}]"
            ),
            "Δ (AB − TB) Median [IQR]": (
                f"{s['diff_median']:.2f} [{s['diff_q1']:.2f}, {s['diff_q3']:.2f}]"
            ),
            "p-value (Wilcoxon)": format_p(s["p_wsrt"]),
            "n": s["n_pairs"],
        })

    tbl_p = pd.DataFrame(parametric_rows)
    tbl_np = pd.DataFrame(nonparametric_rows)

    out_p = f"{output_dir}/{table_id}_parametric.csv"
    out_np = f"{output_dir}/{table_id}_nonparametric.csv"
    tbl_p.to_csv(out_p, index=False)
    tbl_np.to_csv(out_np, index=False)
    print(f"  Saved: {out_p}")
    print(f"  Saved: {out_np}")

    return tbl_p, tbl_np


def create_table_8_8b(df: pd.DataFrame, output_dir: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Glycemic outcomes for consistent carbohydrate consumers (±25% change)."""
    consistent = df[df["cho_consistent"]].copy()
    print(f"  Consistent CHO users: {len(consistent)}")
    return _create_glycemic_outcome_table(
        consistent, "Consistent (≤25%)", output_dir, "table_8_8b_consistent"
    )


def create_table_8_8c(df: pd.DataFrame, output_dir: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Glycemic outcomes for inconsistent carbohydrate consumers (>25% change)."""
    inconsistent = df[~df["cho_consistent"]].copy()
    print(f"  Inconsistent CHO users: {len(inconsistent)}")
    return _create_glycemic_outcome_table(
        inconsistent, "Inconsistent (>25%)", output_dir, "table_8_8c_inconsistent"
    )


# =============================================================================
# Table 8.8d — Comparison of Treatment Effect by Carbohydrate Consistency
# =============================================================================

def create_table_8_8d(df: pd.DataFrame, output_dir: str) -> pd.DataFrame:
    """
    Compare the treatment effect (Δ = AB − TB) between consistent and
    inconsistent CHO groups.  Uses independent-samples t-test and
    Mann-Whitney U test.
    """
    consistent = df[df["cho_consistent"]].copy()
    inconsistent = df[~df["cho_consistent"]].copy()
    n_con = len(consistent)
    n_inc = len(inconsistent)

    rows = []
    for name, col_prefix, unit in GLYCEMIC_OUTCOMES:
        c1 = f"{col_prefix}_seg1"
        c2 = f"{col_prefix}_seg2"
        if c1 not in df.columns or c2 not in df.columns:
            continue

        # Compute deltas for each group
        delta_con = (
            consistent[c2].astype(float) - consistent[c1].astype(float)
        ).dropna()
        delta_inc = (
            inconsistent[c2].astype(float) - inconsistent[c1].astype(float)
        ).dropna()

        # Summary for consistent group
        if len(delta_con) >= 2:
            con_mean = delta_con.mean()
            con_se = delta_con.std(ddof=1) / np.sqrt(len(delta_con))
            con_t_crit = stats.t.ppf(0.975, df=len(delta_con) - 1)
            con_ci_lo = con_mean - con_t_crit * con_se
            con_ci_hi = con_mean + con_t_crit * con_se
            con_str = f"{con_mean:.2f} ({con_ci_lo:.2f}, {con_ci_hi:.2f})"
        else:
            con_mean = np.nan
            con_str = "N/A"

        # Summary for inconsistent group
        if len(delta_inc) >= 2:
            inc_mean = delta_inc.mean()
            inc_se = delta_inc.std(ddof=1) / np.sqrt(len(delta_inc))
            inc_t_crit = stats.t.ppf(0.975, df=len(delta_inc) - 1)
            inc_ci_lo = inc_mean - inc_t_crit * inc_se
            inc_ci_hi = inc_mean + inc_t_crit * inc_se
            inc_str = f"{inc_mean:.2f} ({inc_ci_lo:.2f}, {inc_ci_hi:.2f})"
        else:
            inc_mean = np.nan
            inc_str = "N/A"

        # Difference in treatment effect
        if not np.isnan(con_mean) and not np.isnan(inc_mean):
            diff_effect = inc_mean - con_mean
            diff_str = f"{diff_effect:.2f}"
        else:
            diff_str = "N/A"

        # Interaction p-value: independent-samples t-test on deltas
        p_interaction = np.nan
        if len(delta_con) >= 3 and len(delta_inc) >= 3:
            _, p_interaction = stats.ttest_ind(
                delta_con, delta_inc, equal_var=False
            )
            # Also compute Mann-Whitney U as non-parametric alternative
            _, p_mwu = stats.mannwhitneyu(
                delta_con, delta_inc, alternative="two-sided"
            )
        else:
            p_mwu = np.nan

        rows.append({
            "Outcome": name,
            f"Consistent CHO (n={n_con}) Δ (95% CI)": con_str,
            f"Inconsistent CHO (n={n_inc}) Δ (95% CI)": inc_str,
            "Difference in Effect": diff_str,
            "p (interaction, t-test)": format_p(p_interaction),
            "p (interaction, MWU)": format_p(p_mwu),
        })

    table = pd.DataFrame(rows)
    out = f"{output_dir}/table_8_8d_treatment_effect_comparison.csv"
    table.to_csv(out, index=False)
    print(f"  Saved: {out}")
    return table


# =============================================================================
# Figure 8.8a — Distribution of Carbohydrate Change Between Periods
# =============================================================================

def create_figure_8_8a(df: pd.DataFrame, output_path: str):
    """
    Histogram of percent change in total CHO (seg2 vs seg1).
    Vertical dashed lines at ±25% mark the consistency threshold.
    Shaded region between −25% and +25% = "consistent"; its legend entry
    says so.
    """
    pct_change = df["cho_pct_change"].dropna()

    fig, ax = plt.subplots(figsize=(12, 7))

    # Histogram — step=5 ensures bin edges align with ±25% thresholds
    bin_min = np.floor(pct_change.min() / 5) * 5
    bin_max = np.ceil(pct_change.max() / 5) * 5
    bins = np.arange(bin_min, bin_max + 5, 5)
    n_vals, bin_edges, patches = ax.hist(
        pct_change,
        bins=bins,
        edgecolor="black",
        alpha=0.8,
        color=COLORS_PRIMARY,
        zorder=3,
    )

    # Color bars by group
    for patch, left_edge in zip(patches, bin_edges[:-1]):
        right_edge = left_edge + (bin_edges[1] - bin_edges[0])
        mid = (left_edge + right_edge) / 2
        if -CHO_CHANGE_THRESHOLD * 100 <= mid <= CHO_CHANGE_THRESHOLD * 100:
            patch.set_facecolor(COLOR_CONSISTENT)
        else:
            patch.set_facecolor(COLOR_INCONSISTENT)

    # Shaded consistency region. Its legend entry is the key the figure's
    # subtitle held until 2026-12-08.
    threshold_percent = int(CHO_CHANGE_THRESHOLD * 100)
    ax.axvspan(
        -CHO_CHANGE_THRESHOLD * 100,
        CHO_CHANGE_THRESHOLD * 100,
        alpha=0.1,
        color=COLOR_CONSISTENT,
        zorder=1,
        label=f"Consistent consumers (−{threshold_percent}% to +{threshold_percent}%)",
    )

    # Threshold lines
    ax.axvline(
        -CHO_CHANGE_THRESHOLD * 100, color=COLORS_ACCENT, ls="--", lw=2,
        label=f"±{threshold_percent}% threshold",
    )
    ax.axvline(
        CHO_CHANGE_THRESHOLD * 100, color=COLORS_ACCENT, ls="--", lw=2,
    )

    # Zero reference
    ax.axvline(0, color="black", ls="-", lw=1.5, alpha=0.5)

    # Summary counts
    n_con = (pct_change.abs() <= CHO_CHANGE_THRESHOLD * 100).sum()
    n_inc = (pct_change.abs() > CHO_CHANGE_THRESHOLD * 100).sum()
    ax.text(
        0.02, 0.95,
        f"Consistent (±25%): n={n_con} ({100 * n_con / len(pct_change):.1f}%)\n"
        f"Inconsistent (>25%): n={n_inc} ({100 * n_inc / len(pct_change):.1f}%)",
        transform=ax.transAxes,
        fontsize=FONT["annotation"],
        verticalalignment="top",
        bbox=dict(boxstyle="round,pad=0.3", facecolor="white", alpha=0.8),
    )

    ax.set_xlabel(
        "Percent Change in Total Carbohydrate Consumption\n(Autobolus vs Temp Basal)",
        fontsize=FONT["axis_label"],
    )
    ax.set_ylabel("Number of Users", fontsize=FONT["axis_label"])
    ax.tick_params(axis="both", labelsize=FONT["tick"])
    ax.legend(fontsize=FONT["legend"], loc="upper right")
    ax.grid(axis="y", alpha=0.3)

    # no title in the image: the caption carries it (MC, 2026-12-08)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


# =============================================================================
# Figure 8.8b — Treatment Effect on TIR by Carbohydrate Consistency Group
# =============================================================================

def create_figure_8_8b(df: pd.DataFrame, output_path: str):
    """
    Forest plot of paired treatment effect (AB − TB) on TIR for consistent
    and inconsistent carbohydrate consumers, with 95% CIs. The estimates, the
    counts, and the interaction test are in Table 8.8d and are not drawn.
    """
    consistent = df[df["cho_consistent"]].copy()
    inconsistent = df[~df["cho_consistent"]].copy()

    fig, ax = plt.subplots(figsize=(10, 5))

    groups = [
        ("Consistent CHO (≤25%)", consistent, COLOR_CONSISTENT),
        ("Inconsistent CHO (>25%)", inconsistent, COLOR_INCONSISTENT),
    ]

    y_positions = [1, 0]

    for y_pos, (label, sub, color) in zip(y_positions, groups):
        delta = (
            sub["tir_seg2"].astype(float) - sub["tir_seg1"].astype(float)
        ).dropna()

        if len(delta) < 2:
            ax.text(0, y_pos, f"{label}: insufficient data", va="center",
                    fontsize=FONT["annotation"])
            continue

        mean = delta.mean()
        se = delta.std(ddof=1) / np.sqrt(len(delta))
        t_crit = stats.t.ppf(0.975, df=len(delta) - 1)
        ci_lo = mean - t_crit * se
        ci_hi = mean + t_crit * se

        # Point estimate + CI
        ax.errorbar(
            mean, y_pos,
            xerr=[[mean - ci_lo], [ci_hi - mean]],
            fmt="o",
            color=color,
            markersize=12,
            capsize=8,
            capthick=2,
            elinewidth=2,
            markeredgecolor="black",
            markeredgewidth=1,
            zorder=5,
        )

    # Reference line
    ax.axvline(0, color=COLORS_ACCENT, ls="--", lw=2, alpha=0.7,
               label="No effect")

    ax.set_yticks(y_positions)
    ax.set_yticklabels(
        [g[0] for g in groups],
        fontsize=FONT["axis_label"],
    )
    ax.set_xlabel(
        "Change in TIR 70–180 mg/dL (%, Autobolus − Temp Basal)",
        fontsize=FONT["axis_label"],
    )
    ax.tick_params(axis="x", labelsize=FONT["tick"])
    ax.grid(axis="x", alpha=0.3)
    ax.legend(fontsize=FONT["legend"], loc="lower right")

    # no title in the image: the caption carries it (MC, 2026-12-08)
    ax.set_ylim(-0.5, 1.5)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


# =============================================================================
# Figure 8.8c — Individual Paired Outcomes by Carbohydrate Consistency
# =============================================================================

def create_figure_8_8c(df: pd.DataFrame, output_path: str):
    """
    Two rows of panels, one column per carbohydrate-consistency group, each
    column labelled with the group's name. Top row: paired dot + box + violin
    overlay (mirrors Figure 8.1a) for TIR. Bottom row: the histogram of each
    user's paired difference in TIR, autobolus minus temp basal, on bins the
    two groups share, with a line at zero and a line at the group's mean
    (MC, 2026-12-11: "Add a second row with the hist of the paired
    differences"; mirrors Figure 8.1b). The counts, the mean differences, and
    the paired tests are in Tables 8.8b and 8.8c.
    """
    consistent = df[df["cho_consistent"]].copy()
    inconsistent = df[~df["cho_consistent"]].copy()

    groups = [
        ("Consistent CHO (≤25% change)", consistent),
        ("Inconsistent CHO (>25% change)", inconsistent),
    ]

    fig, all_axes = plt.subplots(2, 2, figsize=full_page_figsize(PAIRED_FIGURE_WIDTH_INCHES), sharey="row",
                                 gridspec_kw={"height_ratios": PAIRED_FIGURE_ROW_HEIGHT_RATIOS})
    axes, difference_axes = all_axes[0], all_axes[1]

    # The paired differences of both groups, so the two histograms share their bins.
    differences = []
    for _, sub in groups:
        valid = sub["tir_seg1"].notna() & sub["tir_seg2"].notna()
        differences.append((sub.loc[valid, "tir_seg2"].astype(float) - sub.loc[valid, "tir_seg1"].astype(float)).values)
    pooled = np.concatenate(differences) if differences else np.array([])
    shared_bins = np.histogram_bin_edges(pooled, bins=PAIRED_DIFFERENCE_BINS) if len(pooled) else PAIRED_DIFFERENCE_BINS

    for ax, (label, sub) in zip(axes, groups):
        c1, c2 = "tir_seg1", "tir_seg2"
        valid = sub[c1].notna() & sub[c2].notna()
        v1 = sub.loc[valid, c1].astype(float).values
        v2 = sub.loc[valid, c2].astype(float).values

        if len(v1) == 0:
            ax.text(
                0.5, 0.5, "No valid data", ha="center", va="center",
                fontsize=FONT["annotation"], transform=ax.transAxes,
            )
            ax.set_title(label, fontsize=FONT["title"], fontweight="bold")
            continue

        # Individual paired lines, colored by direction
        for s1, s2 in zip(v1, v2):
            color = COLOR_IMPROVED if s2 >= s1 else COLOR_WORSENED
            ax.plot([0, 1], [s1, s2], "o-", color=color, alpha=0.35, lw=0.8, ms=3)

        bp = ax.boxplot([v1, v2], positions=[0, 1], widths=0.3,
                        patch_artist=True, showfliers=False)
        bp["boxes"][0].set(facecolor=COLORS_PRIMARY, alpha=0.7)
        bp["boxes"][1].set(facecolor=COLORS_SECONDARY, alpha=0.7)

        if len(v1) > 1 and len(v2) > 1:
            parts = ax.violinplot([v1, v2], positions=[0, 1],
                                  showmeans=False, showmedians=False, widths=0.5)
            for i, pc in enumerate(parts["bodies"]):
                pc.set_facecolor(COLORS_PRIMARY if i == 0 else COLORS_SECONDARY)
                pc.set_alpha(0.3)

        ax.set_xticks([0, 1])
        ax.set_xticklabels(["Temp Basal", "Autobolus"], fontsize=FONT["axis_label"])
        ax.set_ylabel("TIR 70–180 mg/dL (%)", fontsize=FONT["axis_label"])
        ax.tick_params(axis="y", labelsize=FONT["tick"])
        ax.set_title(label, fontsize=FONT["title"], fontweight="bold")
        ax.grid(axis="y", alpha=0.3)

    for ax, (label, _), difference in zip(difference_axes, groups, differences):
        if len(difference) == 0:
            ax.text(0.5, 0.5, "No valid data", ha="center", va="center",
                    fontsize=FONT["annotation"], transform=ax.transAxes)
            continue
        ax.hist(difference, bins=shared_bins, edgecolor="black", alpha=0.7, color=COLORS_PRIMARY)
        ax.axvline(0, color=COLORS_ACCENT, ls="--", lw=2, label="Zero")
        # the mean line is drawn and named; its value is in Table 8.8b
        ax.axvline(difference.mean(), color=COLOR_MEAN_LINE, ls="-", lw=2, label="Mean")
        ax.set_xlabel("Δ TIR 70–180 mg/dL (Autobolus − Temp Basal)\npercentage points", fontsize=FONT["axis_label"])
        ax.set_ylabel("Number of Users", fontsize=FONT["axis_label"])
        ax.tick_params(axis="both", labelsize=FONT["tick"], labelleft=True)
        ax.grid(axis="y", alpha=0.3)
    difference_axes[1].legend(fontsize=FONT["legend"], loc="upper right")

    legend_elements = [
        mpatches.Patch(color=COLOR_IMPROVED, alpha=0.6, label="TIR improved"),
        mpatches.Patch(color=COLOR_WORSENED, alpha=0.6, label="TIR worsened"),
    ]
    axes[1].legend(
        handles=legend_elements, fontsize=FONT["legend"], loc="lower right",
    )

    # no title in the image: the caption carries it (MC, 2026-12-08)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


# =============================================================================
# Main
# =============================================================================

def run_analysis(spark, output_dir=None, suffix: str = ""):
    # suffix='_box080' runs on the parallel 0.80-box cohort and writes to a
    # parallel output dir so the production outputs aren't clobbered.
    if output_dir is None:
        output_dir = OUTPUT_DIR + suffix
    # The analysis owns its output folder (STYLE.md §5).
    shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir, exist_ok=True)

    print("=" * 60)
    print("Analysis 8.8: Glycemic Outcomes Stratified by")
    print("              Carbohydrate Consumption Consistency")
    print("=" * 60)

    # --- 1. Load data ---
    print("\n1. Loading data...")
    df = load_data(spark, suffix=suffix)
    print(f"   {len(df)} users in final analysis")

    # --- 2. Table 8.8a ---
    print("\n2. Creating Table 8.8a — Carbohydrate Consumption...")
    table_8_8a = create_table_8_8a(df, output_dir)
    print("\n" + table_8_8a.to_string(index=False))

    # --- 3. Table 8.8b ---
    print("\n3. Creating Table 8.8b — Consistent CHO Glycemic Outcomes...")
    tbl_8_8b_p, tbl_8_8b_np = create_table_8_8b(df, output_dir)
    print("\nParametric:")
    print(tbl_8_8b_p.to_string(index=False))

    # --- 4. Table 8.8c ---
    print("\n4. Creating Table 8.8c — Inconsistent CHO Glycemic Outcomes...")
    tbl_8_8c_p, tbl_8_8c_np = create_table_8_8c(df, output_dir)
    print("\nParametric:")
    print(tbl_8_8c_p.to_string(index=False))

    # --- 5. Table 8.8d ---
    print("\n5. Creating Table 8.8d — Treatment Effect Comparison...")
    table_8_8d = create_table_8_8d(df, output_dir)
    print("\n" + table_8_8d.to_string(index=False))

    # --- 6. Figure 8.8a ---
    print("\n6. Creating Figure 8.8a — CHO Change Distribution...")
    create_figure_8_8a(df, f"{output_dir}/figure_8_8a_cho_change_distribution.png")

    # --- 7. Figure 8.8b ---
    print("\n7. Creating Figure 8.8b — TIR Forest Plot by CHO Consistency...")
    create_figure_8_8b(df, f"{output_dir}/figure_8_8b_tir_forest_plot.png")

    # --- 8. Figure 8.8c ---
    print("\n8. Creating Figure 8.8c — Individual Paired TIR...")
    create_figure_8_8c(df, f"{output_dir}/figure_8_8c_paired_tir_by_consistency.png")

    print("\n" + "=" * 60)
    print("Analysis 8.8 Complete!")
    print(f"Outputs saved to: {output_dir}/")
    print("=" * 60)

    return {
        "df": df,
        "table_8_8a": table_8_8a,
        "table_8_8b_p": tbl_8_8b_p,
        "table_8_8b_np": tbl_8_8b_np,
        "table_8_8c_p": tbl_8_8c_p,
        "table_8_8c_np": tbl_8_8c_np,
        "table_8_8d": table_8_8d,
    }


def run_in_databricks(spark, suffix: str = ""):
    return run_analysis(spark, suffix=suffix)


if __name__ == "__main__":
    import argparse

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--suffix", default="",
                         help="source-table suffix, e.g. _box080 for the 0.80-box cohort")
    _args, _ = _parser.parse_known_args()
    run_in_databricks(spark, suffix=_args.suffix)  # type: ignore[name-defined]