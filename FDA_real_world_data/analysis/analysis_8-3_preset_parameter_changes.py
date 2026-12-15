"""
=============================================================================
Analysis 8.3: Preset Parameter Changes
FDA 510(k) Submission: Loop Autobolus Feature
=============================================================================

Objective: Assess whether users modify preset parameters (scale factors and
glucose targets) when transitioning from temp basal to autobolus delivery.

Inputs:
- dev.fda_510k_rwd.overrides_by_segment   (one row per override event)
- dev.fda_510k_rwd.valid_transition_cbg   (_userId, cbg_timestamp, cbg_mg_dl)

Inclusion:
- Same preset string name activated in both temp basal and autobolus phases
  (is_valid_name_only_seg2 = TRUE: preset name appears >= 2 times in each
  of the TB and initial-AB phases for the user)
- Only override activations where starting glucose is 70–180 mg/dL

Methods:
- For each (user, preset), compute time-weighted average parameters in each
  dosing mode phase (weights = override duration)
- Paired statistical tests assess whether mean/median differences differ from zero

Outputs:
- Table 8.3a: Time-Weighted Preset Parameters by Delivery Strategy
- Figure 8.3a: Paired Changes in Preset Parameters
- Figure 8.3b: Correlation Between Parameter Changes
- By diagnosis group (MC, 2026-12-03): Table 8.3a once per diagnosis series
  over every diagnosis group (`table_8_3a_parametric_by_diagnosis_group.csv`,
  `table_8_3a_nonparametric_by_diagnosis_group.csv`); a series below
  MIN_USERS_PER_SERIES users carries its counts and no statistic
=============================================================================
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from scipy import stats
from scipy.stats import pearsonr
from typing import Dict, Optional, Tuple
import os
import shutil

# Configuration
OUTPUT_DIR = "outputs/analysis_8_3"
SEG1 = "temp_basal"
SEG2 = "autobolus"

from utils.constants import (
    FONT, COLORS_PRIMARY, COLORS_SECONDARY, COLORS_ACCENT,
)
from utils.figures import PAIRED_LINE_STYLE
from utils.statistics import test_normality, compute_paired_statistics, format_p
from utils.data_loading import PRIMARY_DIAGNOSIS_GROUPS, load_activation_cohort
from utils.diagnosis_series import attach_diagnosis_group, tables_by_diagnosis_series

# =============================================================================
# Parameter definitions: (display_name, seg1_col, seg2_col, unit)
# =============================================================================
PARAMETERS = [
    ("Basal Rate Scale Factor",         "brsf_seg1",   "brsf_seg2",   "ratio"),
    ("CR/ISF Scale Factor",             "crisf_seg1",  "crisf_seg2",  "ratio"),
    ("Glucose Target Midpoint (mg/dL)", "gtm_seg1",    "gtm_seg2",    "mg/dL"),
]



# =============================================================================
# Data Loading
# =============================================================================

def load_data(spark, suffix: str = "", diagnosis_groups=PRIMARY_DIAGNOSIS_GROUPS) -> pd.DataFrame:
    """
    Load eligible override events, join to the nearest pre-activation CBG
    for starting-glucose filtering, then compute time-weighted parameter
    averages per (user, preset, dosing_mode).

    Returns a wide DataFrame with one row per (_userId, overridePreset) pair
    that has paired values in both temp_basal and autobolus phases, with the
    user's diagnosis group as a column.

    suffix='_box080' reads the parallel 0.80-box cohort tables. The default
    diagnosis groups are the primary cohort; None keeps every group for the
    by-group outputs.
    """
    # ── Step 1: eligible override events ─────────────────────────────────────
    # The paired-outcome activation cohort (transition_activation_cohort):
    # a window in the transition cohort, the temp-basal or the first autobolus
    # period, a starting glucose in range by the staged flag (the CBG within
    # 30 minutes before activation, between 70 and 180 mg/dL, computed once
    # in export_overrides_from_transitions.py), and at least two same-name
    # activations in each of the two periods. Until 2026-11-05 this analysis
    # recomputed the starting glucose from valid_transition_cbg; the staged
    # flag is now the one source (docs/pipeline_map.md section 6, item 4).
    activations = load_activation_cohort(spark, suffix=suffix, predicate="in_paired_outcome_cohort_seg2",
                                         diagnosis_groups=diagnosis_groups)
    df = activations[[
        "_userId", "override_time", "dosing_mode", "overridePreset",
        "basalRateScaleFactor", "carbRatioScaleFactor",
        "insulinSensitivityScaleFactor", "bg_target_low", "bg_target_high",
        "duration", "starting_glucose",
    ]].rename(columns={"starting_glucose": "cbg_mg_dl"})
    print(f"  Override events passing inclusion criteria: {len(df)}")

    # ── Step 4: cast parameters to numeric; compute derived columns ───────────
    for col in [
        "basalRateScaleFactor", "carbRatioScaleFactor",
        "insulinSensitivityScaleFactor", "bg_target_low", "bg_target_high",
        "duration",
    ]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["gtm"]  = (df["bg_target_low"] + df["bg_target_high"]) / 2.0
    df["brsf"] = df["basalRateScaleFactor"]

    # Loop overrides tie CR and ISF scale factors to a single "insulin needs"
    # multiplier in the UI; verify they agree, then collapse to one column.
    both_present = df["carbRatioScaleFactor"].notna() & df["insulinSensitivityScaleFactor"].notna()
    mismatches = both_present & ~np.isclose(
        df["carbRatioScaleFactor"],
        df["insulinSensitivityScaleFactor"],
        rtol=1e-6, atol=1e-6,
        equal_nan=True,
    )
    if mismatches.any():
        print(f"  Warning: {mismatches.sum()}/{both_present.sum()} override events have "
              f"carbRatioScaleFactor != insulinSensitivityScaleFactor; using carbRatioScaleFactor")
    df["crisf"] = df["carbRatioScaleFactor"]

    # Duration weight — fall back to 1 if NULL or zero
    df["w"] = df["duration"].fillna(1.0).clip(lower=1.0)

    # ── Step 5: time-weighted aggregation per (user, preset, dosing_mode) ─────
    param_cols = ["brsf", "crisf", "gtm"]
    GROUP_COLS = ["_userId", "overridePreset", "dosing_mode"]

    agg_rows = []
    for keys, g in df.groupby(GROUP_COLS):
        row = dict(zip(GROUP_COLS, keys))
        for col in param_cols:
            mask = g[col].notna()
            if mask.sum() == 0:
                row[col] = np.nan
            else:
                row[col] = (g.loc[mask, col] * g.loc[mask, "w"]).sum() / g.loc[mask, "w"].sum()
        row["n_events"] = len(g)
        agg_rows.append(row)

    agg = pd.DataFrame(agg_rows)

    # ── Step 6: pivot to wide — one row per (user, preset) ───────────────────
    seg1_df = (
        agg[agg["dosing_mode"] == SEG1]
        .set_index(["_userId", "overridePreset"])
        [param_cols + ["n_events"]]
        .add_suffix("_seg1")
    )
    seg2_df = (
        agg[agg["dosing_mode"] == SEG2]
        .set_index(["_userId", "overridePreset"])
        [param_cols + ["n_events"]]
        .add_suffix("_seg2")
    )

    wide = seg1_df.join(seg2_df, how="inner").reset_index()
    print(f"  Paired (user, preset) combinations: {len(wide)}")

    # Each user's diagnosis group beside the pairs, for the by-group table.
    return attach_diagnosis_group(wide, activations)


# =============================================================================
# Table 8.3a
# =============================================================================

def create_table_8_3a(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    parametric_rows = []
    nonparametric_rows = []

    for name, c1, c2, _ in PARAMETERS:
        if c1 not in df.columns or c2 not in df.columns:
            print(f"  Warning: {c1} or {c2} not found, skipping {name}")
            continue
        s = compute_paired_statistics(df[c1], df[c2])

        p_t = format_p(s["p_ttest"])
        p_w = format_p(s["p_wsrt"])

        ci_str = (
            f"({s['diff_ci_low']:.3f}, {s['diff_ci_hi']:.3f})"
            if not np.isnan(s["diff_ci_low"]) else "N/A"
        )

        parametric_rows.append({
            "Parameter": name,
            "Temp Basal Mean ± SD":          f"{s['seg1_mean']:.3f} ± {s['seg1_sd']:.3f}",
            "Autobolus Mean ± SD":           f"{s['seg2_mean']:.3f} ± {s['seg2_sd']:.3f}",
            "Paired Diff Mean ± SD (95% CI)": f"{s['diff_mean']:.3f} ± {s['diff_sd']:.3f} {ci_str}",
            "p (paired t-test)": p_t,
            "N": s["n_pairs"],
        })

        nonparametric_rows.append({
            "Parameter": name,
            "Temp Basal Median [IQR]":  f"{s['seg1_median']:.3f} [{s['seg1_q1']:.3f}, {s['seg1_q3']:.3f}]",
            "Autobolus Median [IQR]":   f"{s['seg2_median']:.3f} [{s['seg2_q1']:.3f}, {s['seg2_q3']:.3f}]",
            "Paired Diff Median [IQR]": f"{s['diff_median']:.3f} [{s['diff_q1']:.3f}, {s['diff_q3']:.3f}]",
            "p (Wilcoxon signed-rank)": p_w,
            "Normality (Shapiro p)": f"{s['normality_p']:.2e}" if not np.isnan(s["normality_p"]) else "N/A",
            "N": s["n_pairs"],
        })

    return pd.DataFrame(parametric_rows), pd.DataFrame(nonparametric_rows)


# =============================================================================
# By diagnosis group (MC, 2026-12-03)
# =============================================================================

def create_table_8_3a_by_diagnosis(df_all_groups: pd.DataFrame, series=None) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Table 8.3a (parametric and nonparametric) once per diagnosis series.

    Reads the paired (user, preset) rows of every diagnosis group (load_data
    with diagnosis_groups=None) and builds Table 8.3a on the rows of each
    series. A row is a user's preset, so the users of a series are counted
    apart from its N of pairs; a series with fewer than MIN_USERS_PER_SERIES
    users gets one row per parameter with its N of pairs and no statistic.
    """
    def count_rows(frame):
        rows = [{"Parameter": name, "N": int((frame[c1].notna() & frame[c2].notna()).sum())}
                for name, c1, c2, _ in PARAMETERS]
        return rows, rows

    return tables_by_diagnosis_series(df_all_groups, create_table_8_3a, count_rows, series, user_column="_userId")


# =============================================================================
# Figure 8.3a — Paired dot + violin for each parameter
# =============================================================================

def create_figure_8_3a(df: pd.DataFrame, output_path: str):
    fig, axes = plt.subplots(1, 3, figsize=(15, 5.5))
    labels = [f"({chr(97 + i)})" for i in range(len(PARAMETERS))]

    for idx, (ax, (title, c1, c2, unit)) in enumerate(zip(axes.flatten(), PARAMETERS)):
        valid = df[c1].notna() & df[c2].notna()
        v1, v2 = df.loc[valid, c1].values, df.loc[valid, c2].values

        if len(v1) == 0:
            ax.text(0.5, 0.5, "No valid data", ha="center", va="center",
                    fontsize=FONT["annotation"])
            ax.set_title(f"{labels[idx]} {title}", fontweight="bold",
                         fontsize=FONT["title"])
            continue

        for s1_val, s2_val in zip(v1, v2):
            ax.plot([0, 1], [s1_val, s2_val], "o-", **PAIRED_LINE_STYLE)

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
        # The panel label names the parameter; the test results are in Table 8.3a.
        ax.set_title(f"{labels[idx]} {title}",
                     fontsize=FONT["title"], fontweight="bold")
        ax.grid(axis="y", alpha=0.3)

    # no title in the image: the caption carries it (MC, 2026-12-08)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Saved: {output_path}")


# =============================================================================
# Figure 8.3b — Histograms of paired differences
# =============================================================================

def create_figure_8_3b(df: pd.DataFrame, output_path: str):
    labels = [f"({chr(97 + i)})" for i in range(len(PARAMETERS))]

    fig, axes = plt.subplots(1, 3, figsize=(15, 5.5))

    for idx, (ax, (title, c1, c2, _)) in enumerate(zip(axes.flatten(), PARAMETERS)):
        valid = df[c1].notna() & df[c2].notna()
        diff = df.loc[valid, c2] - df.loc[valid, c1]

        if len(diff) == 0:
            ax.text(0.5, 0.5, "No valid data", ha="center", va="center",
                    fontsize=FONT["annotation"])
            ax.set_title(f"{labels[idx]} {title}", fontweight="bold",
                         fontsize=FONT["title"])
            continue

        ax.hist(diff, bins=20, edgecolor="black", alpha=0.7, color=COLORS_PRIMARY)
        ax.axvline(0, color=COLORS_ACCENT, ls="--", lw=2, label="Zero")
        ax.axvline(diff.mean(), color="#8B0000", ls="-", lw=2, label="Mean")

        ax.set_xlabel("Δ (Autobolus − Temp Basal)", fontsize=FONT["axis_label"])
        ax.set_ylabel("Number of Pairs", fontsize=FONT["axis_label"])
        ax.tick_params(axis="both", labelsize=FONT["tick"])
        # The panel label names the parameter; the mean and the test results are in Table 8.3a.
        ax.set_title(f"{labels[idx]} {title}",
                     fontsize=FONT["title"], fontweight="bold")
        ax.legend(fontsize=FONT["legend"])
        ax.grid(axis="y", alpha=0.3)

    # no title in the image: the caption carries it (MC, 2026-12-08)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Saved: {output_path}")


# =============================================================================
# Figure 8.3c — Correlation between parameter changes (pairwise scatterplots)
# =============================================================================

def create_figure_8_3c(df: pd.DataFrame, output_path: str):
    """
    3-panel grid of pairwise scatterplots of paired Δ values
    (Δ = autobolus − temp_basal; each axis label says so). Each panel draws
    the points and an OLS regression line, and no statistic as text.

    Returns Table 8.3c: one row per pair of parameters with the Pearson r, its p, and the
    number of configurations with both changes (written to a file since 2026-12-07, so the
    report reads them and does not transcribe them; the panels printed them until
    2026-12-08). r and p are empty for a pair with fewer than three configurations or no
    variance, and such a panel has no regression line.
    """
    rows = []
    # Compute deltas on a copy to avoid mutating the caller's DataFrame
    df = df.copy()
    delta_cols   = []
    delta_labels = []
    for name, c1, c2, _ in PARAMETERS:
        col = f"delta_{c1.replace('_seg1', '')}"
        valid = df[c1].notna() & df[c2].notna()
        df[col] = np.where(valid, df[c2] - df[c1], np.nan)
        delta_cols.append(col)
        # The axis label carries the direction of the difference, which the
        # figure's subtitle held until 2026-12-08.
        delta_labels.append(f"Δ {name}\n(Autobolus − Temp Basal)")

    # All 6 unique pairwise combinations
    pairs = [(i, j) for i in range(len(delta_cols)) for j in range(i + 1, len(delta_cols))]

    fig, axes = plt.subplots(1, 3, figsize=(15, 5.5))
    axes = axes.flatten()

    for ax, (i, j) in zip(axes, pairs):
        xcol, ycol   = delta_cols[i],   delta_cols[j]
        xlabel, ylabel = delta_labels[i], delta_labels[j]

        valid = df[xcol].notna() & df[ycol].notna()
        x = df.loc[valid, xcol].values
        y = df.loc[valid, ycol].values

        ax.scatter(x, y, color=COLORS_PRIMARY, alpha=0.5, s=20)
        ax.axhline(0, color="lightgray", lw=0.8, ls="--")
        ax.axvline(0, color="lightgray", lw=0.8, ls="--")

        # Skip regression + correlation when either axis has zero variance —
        # np.polyfit (SVD) and pearsonr both fail on degenerate input.
        r, p_r = np.nan, np.nan
        if len(x) >= 3 and np.std(x) > 0 and np.std(y) > 0:
            m, b = np.polyfit(x, y, 1)
            x_line = np.linspace(x.min(), x.max(), 100)
            ax.plot(x_line, m * x_line + b, color=COLORS_ACCENT, lw=1.5)
            r, p_r = pearsonr(x, y)
        rows.append({"Parameter X": PARAMETERS[i][0], "Parameter Y": PARAMETERS[j][0],
                     "r": r, "p": p_r, "n": len(x)})

        ax.set_xlabel(xlabel, fontsize=FONT["axis_label"])
        ax.set_ylabel(ylabel, fontsize=FONT["axis_label"])
        ax.tick_params(axis="both", labelsize=FONT["tick"])
        ax.grid(alpha=0.3)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    # no title in the image: the caption carries it (MC, 2026-12-08)
    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Saved: {output_path}")
    return pd.DataFrame(rows, columns=["Parameter X", "Parameter Y", "r", "p", "n"])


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
    print("Analysis 8.3: Preset Parameter Changes")
    print("=" * 60)

    print("\n1. Loading data...")
    df = load_data(spark, suffix=suffix)
    print(f"   {len(df)} paired (user × preset) combinations")

    print("\n2. Creating Table 8.3a...")
    table_parametric, table_nonparametric = create_table_8_3a(df)
    table_parametric.to_csv(f"{output_dir}/table_8_3a_parametric.csv", index=False)
    table_nonparametric.to_csv(f"{output_dir}/table_8_3a_nonparametric.csv", index=False)
    print("\n" + table_parametric.to_string(index=False))

    print("\n3. Creating Figure 8.3a...")
    create_figure_8_3a(df, f"{output_dir}/figure_8_3a_paired_parameters.png")

    print("\n4. Creating Figure 8.3b...")
    create_figure_8_3b(df, f"{output_dir}/figure_8_3b_diff_histograms.png")

    print("\n5. Creating Figure 8.3c...")
    correlations = create_figure_8_3c(df, f"{output_dir}/figure_8_3c_parameter_correlations.png")
    correlations.to_csv(f"{output_dir}/table_8_3c_parameter_correlations.csv", index=False)
    print("\n" + correlations.to_string(index=False))

    print("\n6. By diagnosis group (every group loaded; Table 8.3a per series)...")
    df_all_groups = load_data(spark, suffix=suffix, diagnosis_groups=None)
    by_group_parametric, by_group_nonparametric = create_table_8_3a_by_diagnosis(df_all_groups)
    by_group_parametric.to_csv(f"{output_dir}/table_8_3a_parametric_by_diagnosis_group.csv", index=False)
    by_group_nonparametric.to_csv(f"{output_dir}/table_8_3a_nonparametric_by_diagnosis_group.csv", index=False)
    print("\n" + by_group_parametric.to_string(index=False))

    print("\n" + "=" * 60)
    print("Analysis 8.3 Complete!")
    print("=" * 60)

    return {
        "table_parametric": table_parametric,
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
