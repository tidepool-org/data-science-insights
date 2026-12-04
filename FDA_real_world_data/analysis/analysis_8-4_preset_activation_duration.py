"""
=============================================================================
Analysis 8.4: Preset Activation Duration
FDA 510(k) Submission: Loop Autobolus Feature
=============================================================================

Objective: Assess whether the amount of time users have a preset activated
changes between temporary basal and autobolus dosing strategies.

Inputs:
- dev.fda_510k_rwd.overrides_by_segment       (one row per override event)
- dev.fda_510k_rwd.valid_transition_segments  (all eligible transition users)

Methods:
- For each user, sum total preset activation duration and count activations
  in each 14-day segment
- Users with no preset activations in a segment contribute 0 (not excluded)
- Paired statistical tests for total duration, frequency, mean duration/activation

Outputs:
- Table 8.4a: Preset Activation Duration by Delivery Strategy
- Figure 8.4a: Paired Comparison of Preset Duration (raincloud + diff histogram)
- Figure 8.4b: Distribution of Preset Usage (side-by-side violin plots)
- By diagnosis group (MC, 2026-12-03): Table 8.4a once per diagnosis series
  over every diagnosis group (`table_8_4a_parametric_by_diagnosis_group.csv`,
  `table_8_4a_nonparametric_by_diagnosis_group.csv`); a series below
  MIN_USERS_PER_SERIES users carries its counts and no statistic
=============================================================================
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from scipy import stats
from typing import Dict, Optional, Tuple
import os
import shutil

# Configuration
OUTPUT_DIR = "outputs/analysis_8_4"
SEG1 = "temp_basal"
SEG2 = "autobolus"
S_PER_HOUR = 3_600   # override duration is stored in seconds

from utils.constants import FONT, COLORS_PRIMARY, COLORS_SECONDARY, COLORS_ACCENT
from utils.statistics import test_normality, compute_paired_statistics, format_p
from utils.data_loading import PRIMARY_DIAGNOSIS_GROUPS, load_activation_cohort, load_transition_cohort
from utils.diagnosis_series import attach_diagnosis_group, tables_by_diagnosis_series


# =============================================================================
# Data Loading
# =============================================================================

def load_data(spark, suffix: str = "", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS) -> pd.DataFrame:
    """
    Load all transition users and aggregate their preset activation totals
    per 14-day segment. Users with no activations in a segment receive 0
    for duration and frequency so they are included in paired comparisons.
    Returns one row per user with the user's diagnosis group as a column.

    suffix='_box080' reads the parallel 0.80-box cohort tables. The default
    diagnosis groups are the primary cohort; None keeps every group for the
    by-group outputs.
    """
    # The denominator: every user of the transition cohort
    # (transition_cohort.in_transition_cohort: the user's best-ranked window
    # that passes every criterion, the window analysis 8-1 compares).
    cohort = load_transition_cohort(spark, suffix=suffix, predicate="in_transition_cohort",
                                    diagnosis_groups=diagnosis_groups)
    users_df = cohort[["_userId"]].drop_duplicates()

    # Every activation of those windows in the temp-basal or the first
    # autobolus period; no validity filter, since total preset activity is
    # the quantity (transition_activation_cohort.in_duration_cohort).
    overrides_df = load_activation_cohort(spark, suffix=suffix, predicate="in_duration_cohort",
                                          diagnosis_groups=diagnosis_groups)[
        ["_userId", "dosing_mode", "duration"]
    ]

    overrides_df["duration"] = pd.to_numeric(overrides_df["duration"], errors="coerce")
    overrides_df["duration_hr"] = overrides_df["duration"] / S_PER_HOUR

    # Aggregate per (user, dosing_mode)
    agg = (
        overrides_df
        .groupby(["_userId", "dosing_mode"])
        .agg(
            total_duration_hr=("duration_hr", "sum"),
            n_activations=("duration_hr", "count"),
        )
        .reset_index()
    )
    agg["mean_duration_hr"] = agg["total_duration_hr"] / agg["n_activations"]

    # Pivot to wide
    seg1_agg = (
        agg[agg["dosing_mode"] == SEG1]
        .set_index("_userId")[["total_duration_hr", "n_activations", "mean_duration_hr"]]
        .rename(columns=lambda c: f"{c}_seg1")
    )
    seg2_agg = (
        agg[agg["dosing_mode"] == SEG2]
        .set_index("_userId")[["total_duration_hr", "n_activations", "mean_duration_hr"]]
        .rename(columns=lambda c: f"{c}_seg2")
    )

    # Left join from complete user list — preserves users with 0 preset use
    wide = (
        users_df.set_index("_userId")
        .join(seg1_agg, how="left")
        .join(seg2_agg, how="left")
        .reset_index()
    )

    # 0-fill duration and frequency; mean_duration_hr stays NaN when n==0
    for col in ["total_duration_hr_seg1", "total_duration_hr_seg2",
                "n_activations_seg1",     "n_activations_seg2"]:
        wide[col] = wide[col].fillna(0)

    n = len(wide)
    print(f"  Transition users: {n}")
    print(f"  Any preset use — Temp Basal: {(wide['n_activations_seg1'] > 0).sum()}")
    print(f"  Any preset use — Autobolus:  {(wide['n_activations_seg2'] > 0).sum()}")
    # Each user's diagnosis group beside the totals, for the by-group table.
    return attach_diagnosis_group(wide, cohort)


# =============================================================================
# Table 8.4a
# =============================================================================

OUTCOMES = [
    ("Total preset duration (hours/14 days)",    "total_duration_hr", 1, "Hours"),
    ("Preset activation frequency (n/14 days)",  "n_activations",     0, "Count"),
    ("Mean duration per activation (hours)",     "mean_duration_hr",  1, "Hours"),
]


def create_table_8_4a(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    n = len(df)
    parametric_rows    = []
    nonparametric_rows = []

    for label, col, dp, _ in OUTCOMES:
        c1, c2 = f"{col}_seg1", f"{col}_seg2"
        if c1 not in df.columns or c2 not in df.columns:
            print(f"  Warning: {c1} or {c2} not found — skipping {label}")
            continue
        s = compute_paired_statistics(df[c1], df[c2])

        p_t = format_p(s["p_ttest"])
        p_w = format_p(s["p_wsrt"])
        ci_str = (
            f"({s['diff_ci_low']:.{dp}f}, {s['diff_ci_hi']:.{dp}f})"
            if not np.isnan(s["diff_ci_low"]) else "N/A"
        )

        parametric_rows.append({
            "Outcome": label,
            "Temp Basal Mean ± SD":           f"{s['seg1_mean']:.{dp}f} ± {s['seg1_sd']:.{dp}f}",
            "Autobolus Mean ± SD":            f"{s['seg2_mean']:.{dp}f} ± {s['seg2_sd']:.{dp}f}",
            "Paired Diff Mean ± SD (95% CI)": f"{s['diff_mean']:.{dp}f} ± {s['diff_sd']:.{dp}f} {ci_str}",
            "p (paired t-test)": p_t,
            "N": s["n_pairs"],
        })
        nonparametric_rows.append({
            "Outcome": label,
            "Temp Basal Median [IQR]":  f"{s['seg1_median']:.{dp}f} [{s['seg1_q1']:.{dp}f}, {s['seg1_q3']:.{dp}f}]",
            "Autobolus Median [IQR]":   f"{s['seg2_median']:.{dp}f} [{s['seg2_q1']:.{dp}f}, {s['seg2_q3']:.{dp}f}]",
            "Paired Diff Median [IQR]": f"{s['diff_median']:.{dp}f} [{s['diff_q1']:.{dp}f}, {s['diff_q3']:.{dp}f}]",
            "p (Wilcoxon signed-rank)": p_w,
            "N": s["n_pairs"],
        })

    # Users with any preset use — count row, no paired test
    n_tb = int((df["n_activations_seg1"] > 0).sum())
    n_ab = int((df["n_activations_seg2"] > 0).sum())
    for rows in (parametric_rows, nonparametric_rows):
        rows.append({
            "Outcome": "Users with any preset use, n (%)",
            list(rows[0].keys())[1]: f"{n_tb} ({100 * n_tb / n:.1f}%)",
            list(rows[0].keys())[2]: f"{n_ab} ({100 * n_ab / n:.1f}%)",
            list(rows[0].keys())[3]: "—",
            list(rows[0].keys())[4]: "—",
            "N": n,
        })

    return pd.DataFrame(parametric_rows), pd.DataFrame(nonparametric_rows)


# =============================================================================
# By diagnosis group (MC, 2026-12-03)
# =============================================================================

def create_table_8_4a_by_diagnosis(df_all_groups: pd.DataFrame, series=None) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.4a (parametric and nonparametric) once per diagnosis series.

    Reads the per-user rows of every diagnosis group (load_data with
    diagnosis_groups=None; users with no preset use are rows of zeros) and
    builds Table 8.4a on the users of each series. A series with fewer than
    MIN_USERS_PER_SERIES users gets one row per outcome with its N of paired
    users and no statistic.
    """
    def count_rows(frame):
        rows = [{"Outcome": label,
                 "N": int((frame[f"{column}_seg1"].notna() & frame[f"{column}_seg2"].notna()).sum())}
                for label, column, _, _ in OUTCOMES]
        return rows, rows

    return tables_by_diagnosis_series(df_all_groups, create_table_8_4a, count_rows, series, user_column="_userId")


# =============================================================================
# Figure 8.4a — Paired dot + symmetric violin + difference histogram
# =============================================================================

def create_figure_8_4a(df: pd.DataFrame, output_path: str):
    labels = [f"({chr(97 + i)})" for i in range(len(OUTCOMES))]
    fig, axes = plt.subplots(1, 3, figsize=(15, 6))

    for idx, (ax, (title, col, _, unit)) in enumerate(zip(axes, OUTCOMES)):
        c1, c2 = f"{col}_seg1", f"{col}_seg2"
        valid = df[c1].notna() & df[c2].notna()
        v1 = df.loc[valid, c1].values
        v2 = df.loc[valid, c2].values

        if len(v1) == 0:
            ax.text(0.5, 0.5, "No valid data", ha="center", va="center",
                    fontsize=FONT["annotation"])
            ax.set_title(f"{labels[idx]} {title}", fontweight="bold",
                         fontsize=FONT["title"])
            continue

        s     = compute_paired_statistics(df[c1], df[c2])
        p_str = f"t: {format_p(s['p_ttest'])}  WSRT: {format_p(s['p_wsrt'])}"

        for s1_val, s2_val in zip(v1, v2):
            ax.plot([0, 1], [s1_val, s2_val], "o-", color="gray", alpha=0.3, lw=0.5, ms=3)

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
        ax.tick_params(axis="y", labelsize=FONT["tick"])
        ax.set_ylabel(unit, fontsize=FONT["axis_label"])
        ax.set_title(f"{labels[idx]} {title}\n{p_str}",
                     fontsize=FONT["title"], fontweight="bold")
        ax.grid(axis="y", alpha=0.3)

    plt.suptitle(
        "Figure 8.4a: Paired Comparison of Preset Activation Duration\n"
        "Individual users connected by lines; box + violin overlay",
        fontsize=FONT["suptitle"], fontweight="bold", y=1.02,
    )
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Saved: {output_path}")


# =============================================================================
# Figure 8.4b — Histograms of paired differences for all three outcomes
# =============================================================================

def create_figure_8_4b(df: pd.DataFrame, output_path: str):
    labels = [f"({chr(97 + i)})" for i in range(len(OUTCOMES))]
    fig, axes = plt.subplots(1, 3, figsize=(15, 6))

    for idx, (ax, (title, col, _, unit)) in enumerate(zip(axes, OUTCOMES)):
        c1, c2 = f"{col}_seg1", f"{col}_seg2"
        valid = df[c1].notna() & df[c2].notna()
        diff  = df.loc[valid, c2] - df.loc[valid, c1]

        if len(diff) == 0:
            ax.text(0.5, 0.5, "No valid data", ha="center", va="center",
                    fontsize=FONT["annotation"])
            ax.set_title(f"{labels[idx]} {title}", fontweight="bold",
                         fontsize=FONT["title"])
            continue

        s     = compute_paired_statistics(df[c1], df[c2])
        p_str = f"t: {format_p(s['p_ttest'])}  WSRT: {format_p(s['p_wsrt'])}"

        ax.hist(diff, bins=20, edgecolor="black", alpha=0.7, color=COLORS_PRIMARY)
        ax.axvline(0, color=COLORS_ACCENT, ls="--", lw=2, label="Zero")
        ax.axvline(diff.mean(), color="#8B0000", ls="-", lw=2,
                   label=f"Mean: {diff.mean():.1f}")

        ax.set_xlabel(f"Δ (Autobolus − Temp Basal, {unit})", fontsize=FONT["axis_label"])
        ax.set_ylabel("Number of Users", fontsize=FONT["axis_label"])
        ax.tick_params(axis="both", labelsize=FONT["tick"])
        ax.set_title(f"{labels[idx]} {title}\n{p_str}",
                     fontsize=FONT["title"], fontweight="bold")
        ax.legend(fontsize=FONT["legend"])
        ax.grid(axis="y", alpha=0.3)

    plt.suptitle("Figure 8.4b: Distribution of Paired Differences in Preset Activation Duration",
                 fontsize=FONT["suptitle"], fontweight="bold", y=1.02)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Saved: {output_path}")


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
    print("Analysis 8.4: Preset Activation Duration")
    print("=" * 60)

    print("\n1. Loading data...")
    df = load_data(spark, suffix=suffix)
    print(f"   {len(df)} transition users")

    print("\n2. Creating Table 8.4a...")
    table_parametric, table_nonparametric = create_table_8_4a(df)
    table_parametric.to_csv(f"{output_dir}/table_8_4a_parametric.csv", index=False)
    table_nonparametric.to_csv(f"{output_dir}/table_8_4a_nonparametric.csv", index=False)
    print("\n" + table_parametric.to_string(index=False))

    print("\n3. Creating Figure 8.4a...")
    create_figure_8_4a(df, f"{output_dir}/figure_8_4a_paired_duration.png")

    print("\n4. Creating Figure 8.4b...")
    create_figure_8_4b(df, f"{output_dir}/figure_8_4b_distribution.png")

    print("\n5. By diagnosis group (every group loaded; Table 8.4a per series)...")
    df_all_groups = load_data(spark, suffix=suffix, diagnosis_groups=None)
    by_group_parametric, by_group_nonparametric = create_table_8_4a_by_diagnosis(df_all_groups)
    by_group_parametric.to_csv(f"{output_dir}/table_8_4a_parametric_by_diagnosis_group.csv", index=False)
    by_group_nonparametric.to_csv(f"{output_dir}/table_8_4a_nonparametric_by_diagnosis_group.csv", index=False)
    print("\n" + by_group_parametric.to_string(index=False))

    print("\n" + "=" * 60)
    print("Analysis 8.4 Complete!")
    print("=" * 60)

    return {
        "table_parametric":    table_parametric,
        "table_nonparametric": table_nonparametric,
        "df": df,
        "df_all_groups": df_all_groups,
        "by_diagnosis_group": (by_group_parametric, by_group_nonparametric),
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
