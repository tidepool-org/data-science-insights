"""
=============================================================================
Analysis 8.7: Autobolus Adoption Durability
FDA 510(k) Submission: Loop Autobolus Feature
=============================================================================

Objective: Quantify the proportion of users who adopted autobolus but
subsequently discontinued, returning permanently to basal modulation.

Population: Users who adopted autobolus (>=80% autobolus for >=72 hours)
with at least 8 weeks of follow-up data. Permanent discontinuation defined
as >=80% temp basal in the final 4 consecutive weeks of available data.

Inputs:
- dev.fda_510k_rwd.autobolus_durability  (export_autobolus_durability.sql)
- dev.fda_510k_rwd.autobolus_event_times (export_autobolus_event_times.sql)
  (both with `table_suffix` appended for a dosing-coverage variant, e.g. _cov070)
- dev.default.jaeb_upload_to_userid      (PtID ↔ userid linkage)
- dev.default.bddp_sample_all_2          (uploadID → userid)
Outputs (Databricks `--mode default`):
- Table  8.7a: Overall durability (sustained vs. discontinued)
- Figure 8.7a: Stacked bar chart of sustained vs. discontinued
- Figure 8.7b: Kaplan-Meier-style autobolus retention curve
- Figure 8.7c: Per-user trajectories
- CSV:   autobolus_durability_by_jaeb_id.csv (per-user, keyed by PtID)

Outputs (local `--mode figures`, from partner-returned summary CSV):
- Figure 8.7d: Discontinuation rate by demographic subgroup (box plot of
  proportion + 95% Clopper-Pearson CI per level; same panel layout as 8.6)
=============================================================================
"""

import argparse
import os
import shutil

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.stats import beta as beta_dist

from utils.constants import COLORS_ACCENT, COLORS_PRIMARY, COLORS_SECONDARY, FONT
from utils.data_loading import load_durability_cohort
from utils.spark_frames import to_pandas

OUTPUT_DIR = "outputs/analysis_8_7"
COUNT_LABEL_HEADROOM = 0.10   # share of the y range added above the tallest box of Figure 8.7d for its count label
# Figure 8.7a: the label of a segment is drawn where it fits (MC, 2026-12-11, on a label cut off by a short
# segment). A line of the label is about LABEL_LINE_HEIGHT percentage points high at the figure's size and
# font, so the three-line label needs a segment of at least this height, and the one-line label one of at least
# this height. A shorter segment has its label above the bar, in black.
LABEL_LINE_HEIGHT = 4.4
SEGMENT_HEIGHT_FOR_THREE_LINES = 16.0
SEGMENT_HEIGHT_FOR_ONE_LINE = 6.0
LABEL_GAP_ABOVE_BAR = 1.0       # percentage points between the top of the bar and a label drawn above it
Y_LIMIT_WITH_LABEL_ABOVE = 110  # the top of the y axis when a label is drawn above the bar (105 otherwise)

# Subgroup figure (figure 8.7d) — partner returns one row per (subgroup, level)
# with N, NumDiscontinued, PropDiscontinued, and a Bonferroni-corrected CI on
# the between-level risk difference + p-value. Left-to-right panel order:
SUBGROUP_ORDER = [
    ("Race/Ethnicity", "Race / Ethnicity"),
    ("Income",         "Income"),
    ("Education",      "Education"),
    ("Insurance",      "Insurance"),
    ("helpStartLoop",  "Help Starting Loop"),
]


# =============================================================================
# Data loading
# =============================================================================


def load_durability(spark, table_suffix: str = "") -> pd.DataFrame:
    """The qualified users of autobolus_durability{table_suffix}: adopted,
    followed up, a classifiable final period, age-eligible
    (in_durability_cohort, asserted by the loader), the primary diagnosis
    group. The frame carries the partner identifier (`jaeb_pt_id`) of the
    users the hand-off exports."""
    df = load_durability_cohort(spark, table_suffix=table_suffix)
    print(f"  Loaded {len(df)} qualified users")
    return df


def load_event_times(spark, qualified_user_ids: set, table_suffix: str = "") -> pd.DataFrame:
    """Load weekly event times, reduce to one row per user for KM curve.

    Restricted to `qualified_user_ids` so the KM curve cohort matches the
    Table 8.7a eligibility cohort (is_adopted + has_min_followup +
    has_final_coverage + is_age_eligible).

    Uses `event_week` directly from the staging table rather than the
    `is_event_week` row flag, so that terminal-dropoff events (whose week may
    fall outside any data-containing week) are not lost.
    """
    df = to_pandas(spark.table(f"dev.fda_510k_rwd.autobolus_event_times{table_suffix}"))
    df = df[df["_userId"].isin(qualified_user_ids)]

    summary = df.groupby("_userId").agg(
        has_discontinuation=("has_discontinuation", "first"),
        event_week=("event_week", "first"),
        max_observed_week=("week_post_adoption", "max"),
    ).reset_index()

    summary["event"] = summary["has_discontinuation"].astype(bool)
    summary["time"] = pd.to_numeric(
        summary["event_week"].where(summary["event"], summary["max_observed_week"]),
        errors="coerce",
    )
    result = summary[["_userId", "time", "event"]].copy()

    print(f"  Loaded {len(result)} qualified users ({result['event'].sum()} events, "
          f"{(~result['event']).sum()} censored)")
    return result



# =============================================================================
# Statistics
# =============================================================================


def clopper_pearson_ci(k, n, alpha=0.05):
    """Clopper-Pearson exact confidence interval for a binomial proportion."""
    if n == 0:
        return (np.nan, np.nan)
    lo = beta_dist.ppf(alpha / 2, k, n - k + 1) if k > 0 else 0.0
    hi = beta_dist.ppf(1 - alpha / 2, k + 1, n - k) if k < n else 1.0
    return (lo, hi)


def compute_km_curve(times, events):
    """
    Kaplan-Meier survival estimate with 95% CI (Greenwood formula).

    Parameters
    ----------
    times : array-like
        Observation times (weeks). Event time or censoring time.
    events : array-like of bool
        True if the subject experienced the event (discontinued),
        False if censored (still on autobolus at last observation).

    Returns
    -------
    km_times, km_survival, km_ci_lo, km_ci_hi : np.ndarray
    """
    df = pd.DataFrame({"time": times, "event": events}).sort_values("time")
    unique_event_times = sorted(df.loc[df["event"], "time"].unique())

    survival = 1.0
    greenwood_sum = 0.0

    km_times = [0.0]
    km_survival = [1.0]
    km_ci_lo = [1.0]
    km_ci_hi = [1.0]

    for t in unique_event_times:
        at_risk = int((df["time"] >= t).sum())
        events_at_t = int(((df["time"] == t) & df["event"]).sum())

        if at_risk > 0:
            survival *= 1 - events_at_t / at_risk
            if at_risk != events_at_t:
                greenwood_sum += events_at_t / (at_risk * (at_risk - events_at_t))

        se = survival * np.sqrt(greenwood_sum) if greenwood_sum > 0 else 0

        km_times.append(t)
        km_survival.append(survival)
        km_ci_lo.append(max(0.0, survival - 1.96 * se))
        km_ci_hi.append(min(1.0, survival + 1.96 * se))

    return (
        np.array(km_times),
        np.array(km_survival),
        np.array(km_ci_lo),
        np.array(km_ci_hi),
    )


# =============================================================================
# Table 8.7a
# =============================================================================


def create_table_8_7a(df: pd.DataFrame, output_dir: str) -> pd.DataFrame:
    """Table 8.7a: Autobolus Adoption Durability — Overall."""
    n_total = len(df)
    n_discontinued = int(df["is_discontinued"].sum())
    n_sustained = n_total - n_discontinued

    rows = []

    # Sustained
    pct = n_sustained / n_total * 100
    lo, hi = clopper_pearson_ci(n_sustained, n_total)
    rows.append({
        "Outcome": "Sustained autobolus use",
        "N": n_sustained,
        "%": f"{pct:.1f}",
        "95% CI": f"({lo * 100:.1f}, {hi * 100:.1f})",
    })

    # Discontinued
    pct = n_discontinued / n_total * 100
    lo, hi = clopper_pearson_ci(n_discontinued, n_total)
    rows.append({
        "Outcome": "Discontinued (returned to temp basal)",
        "N": n_discontinued,
        "%": f"{pct:.1f}",
        "95% CI": f"({lo * 100:.1f}, {hi * 100:.1f})",
    })

    # Total
    rows.append({
        "Outcome": "Total eligible users",
        "N": n_total,
        "%": "100.0",
        "95% CI": "",
    })

    table = pd.DataFrame(rows)
    table.to_csv(
        f"{output_dir}/table_8_7a_autobolus_adoption_durability_overall.csv",
        index=False,
    )
    return table


# =============================================================================
# Figure 8.7a — Stacked bar chart
# =============================================================================


def create_figure_8_7a(df: pd.DataFrame, filepath: str):
    """Stacked bar chart showing sustained vs. discontinued autobolus use."""
    n_total = len(df)
    n_discontinued = int(df["is_discontinued"].sum())
    n_sustained = n_total - n_discontinued

    pct_sustained = n_sustained / n_total * 100
    pct_discontinued = n_discontinued / n_total * 100

    fig, ax = plt.subplots(figsize=(5, 6))

    ax.bar(
        0, pct_sustained,
        color=COLORS_PRIMARY, edgecolor="white", lw=0.5,
    )
    ax.bar(
        0, pct_discontinued, bottom=pct_sustained,
        color=COLORS_SECONDARY, edgecolor="white", lw=0.5,
    )

    # Each segment's label, drawn where it fits: three lines inside a tall segment, one line inside a
    # shorter one, and one line above the bar, in black, for a segment too short to hold a line.
    label_above = False
    for name, count, bottom, height in (("Sustained", n_sustained, 0.0, pct_sustained),
                                        ("Discontinued", n_discontinued, pct_sustained, pct_discontinued)):
        if height >= SEGMENT_HEIGHT_FOR_THREE_LINES:
            ax.text(0, bottom + height / 2, f"{name}\n{count}\n({height:.1f}%)", ha="center", va="center",
                    fontsize=FONT["annotation"], color="white", fontweight="bold")
        elif height >= SEGMENT_HEIGHT_FOR_ONE_LINE:
            ax.text(0, bottom + height / 2, f"{name}: {count} ({height:.1f}%)", ha="center", va="center",
                    fontsize=FONT["annotation"], color="white", fontweight="bold")
        else:
            # the labels above the bar stack upward in the order of the segments
            ax.text(0, 100 + LABEL_GAP_ABOVE_BAR + (LABEL_LINE_HEIGHT if label_above else 0.0), f"{name}: {count} ({height:.1f}%)",
                    ha="center", va="bottom", fontsize=FONT["annotation"], color="black", fontweight="bold")
            label_above = True

    ax.set_ylabel("Proportion of Users (%)", fontsize=FONT["axis_label"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    ax.set_xticks([0])
    ax.set_xticklabels(["All Users"], fontsize=FONT["tick"])
    ax.set_ylim(0, Y_LIMIT_WITH_LABEL_ABOVE if label_above else 105)
    ax.set_yticks(range(0, 101, 20))
    ax.tick_params(axis="y", labelsize=FONT["tick"])

    fig.tight_layout()
    fig.savefig(filepath, dpi=300, bbox_inches="tight")
    plt.close(fig)


# =============================================================================
# Figure 8.7b — Kaplan-Meier-style retention curve
# =============================================================================


def create_figure_8_7b(events: pd.DataFrame, filepath: str):
    """
    Kaplan-Meier-style retention curve showing proportion of users remaining
    on autobolus over weeks since adoption.

    Parameters
    ----------
    events : DataFrame with columns 'time' (weeks) and 'event' (bool).
        Pre-computed from dev.fda_510k_rwd.autobolus_event_times.
    """
    km_times, km_surv, km_lo, km_hi = compute_km_curve(
        events["time"].values, events["event"].values,
    )

    fig, ax = plt.subplots(figsize=(8, 5))

    # Step function for survival curve. Its legend entry names the estimate,
    # which the title held until 2026-12-08 and which tells this figure from
    # the fixed-denominator curve of Figure 8.7c.
    ax.step(km_times, km_surv * 100, where="post", color=COLORS_PRIMARY, lw=2,
            label="Kaplan-Meier estimate")
    ax.fill_between(
        km_times, km_lo * 100, km_hi * 100,
        step="post", alpha=0.2, color=COLORS_PRIMARY, label="95% CI",
    )

    ax.set_xlabel("Weeks Since Autobolus Adoption", fontsize=FONT["axis_label"])
    ax.set_ylabel("Users Remaining on Autobolus (%)", fontsize=FONT["axis_label"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    ax.set_ylim(0, 105)
    ax.set_xlim(left=0)
    ax.tick_params(axis="both", labelsize=FONT["tick"])

    ax.axhline(50, color=COLORS_ACCENT, ls="--", lw=1, alpha=0.5, label="50%")
    ax.legend(fontsize=FONT["legend"], loc="lower left")

    fig.tight_layout()
    fig.savefig(filepath, dpi=300, bbox_inches="tight")
    plt.close(fig)


def create_figure_8_7c(events: pd.DataFrame, filepath: str):
    """
    Naive cumulative-retention curve: same event timing as Figure 8.7b but with
    a fixed denominator (the full qualified cohort), so censored users never
    leave the at-risk pool. Each event drops the curve by 1/N. Ends at the
    observed discontinuation rate (≈ Table 8.7a's discontinued share).
    """
    n_total = len(events)
    event_weeks = np.sort(np.asarray(events.loc[events["event"], "time"], dtype=float))

    # Step at week 0 + one step per event week (cumulative count of events).
    times = np.concatenate([[0.0], event_weeks])
    retention = 1.0 - np.arange(len(times)) / n_total

    fig, ax = plt.subplots(figsize=(8, 5))
    ax.step(times, retention * 100, where="post", color=COLORS_PRIMARY, lw=2,
            label=f"Naive retention (denominator = {n_total})")

    ax.set_xlabel("Weeks Since Autobolus Adoption", fontsize=FONT["axis_label"])
    ax.set_ylabel("Users Remaining on Autobolus (%)", fontsize=FONT["axis_label"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    ax.set_ylim(0, 105)
    ax.set_xlim(left=0)
    ax.tick_params(axis="both", labelsize=FONT["tick"])

    ax.axhline(50, color=COLORS_ACCENT, ls="--", lw=1, alpha=0.5, label="50%")
    ax.legend(fontsize=FONT["legend"], loc="lower left")

    fig.tight_layout()
    fig.savefig(filepath, dpi=300, bbox_inches="tight")
    plt.close(fig)



# =============================================================================
# Per-user JAEB export
# =============================================================================


def export_by_jaeb_id(durability: pd.DataFrame, output_dir: str) -> pd.DataFrame:
    """Per-user durability metrics keyed by the JAEB participant identifier:
    the qualified users with a partner identifier (the staged
    `jaeb_pt_id`, one per user), one row per PtID. The adoption date is
    exported as days from the user's first observed dosing day, not as a
    calendar date (docs/pipeline_map.md section 8, item 7)."""
    out_cols = [
        "PtID",
        "is_discontinued",
        "days_post_adoption",
        "weeks_post_adoption",
        "autobolus_days",
        "final_autobolus_pct",
        "final_days_with_data",
        "final_period_coverage",
        "days_to_adoption",
    ]

    merged = durability[durability["is_jaeb_linked"].eq(True)].copy()
    merged = merged.rename(columns={"jaeb_pt_id": "PtID"})
    assert merged["PtID"].is_unique, "the staged JAEB linkage is one identifier per user"
    print(f"  Users after JAEB linkage: {len(merged)}")

    out_df = merged[out_cols].sort_values("PtID").reset_index(drop=True)
    out_path = f"{output_dir}/autobolus_durability_by_jaeb_id.csv"
    out_df.to_csv(out_path, index=False)
    print(f"  Saved: {out_path}")
    return out_df


# =============================================================================
# Main
# =============================================================================


def run_analysis(spark, output_dir=None, suffix: str = "", table_suffix: str = ""):
    # Durability is box-independent: `suffix` only routes the output directory
    # (so a validity-box variant run drops its 8-7 copy in
    # outputs/analysis_8_7{suffix}/) and the tables are read from production,
    # identical across boxes. `table_suffix` selects a dosing-coverage variant
    # of the durability and event-time tables
    # (production_runs/run_all_coverages.py passes the same value as `suffix`).
    if output_dir is None:
        output_dir = OUTPUT_DIR + suffix
    # The analysis owns its output folder (STYLE.md §5).
    shutil.rmtree(output_dir, ignore_errors=True)
    os.makedirs(output_dir, exist_ok=True)

    print("=" * 60)
    print("Analysis 8.7: Autobolus Adoption Durability")
    print("=" * 60)

    # --- Load data ---
    print("\n1. Loading durability data...")
    durability = load_durability(spark, table_suffix)

    print("\n2. Loading event times for retention curve...")
    event_times = load_event_times(spark, set(durability["_userId"]), table_suffix)

    # --- Table 8.7a ---
    print("\n3. Creating Table 8.7a (overall durability)...")
    table_a = create_table_8_7a(durability, output_dir)
    print("\n" + table_a.to_string(index=False))

    # --- Figure 8.7a ---
    print("\n4. Creating Figure 8.7a (stacked bar chart)...")
    fig_a_path = f"{output_dir}/figure_8_7a_autobolus_adoption_durability.png"
    create_figure_8_7a(durability, fig_a_path)
    print(f"  Saved: {fig_a_path}")

    # --- Figure 8.7b ---
    print("\n5. Creating Figure 8.7b (retention curve)...")
    fig_b_path = f"{output_dir}/figure_8_7b_autobolus_retention_curve.png"
    create_figure_8_7b(event_times, fig_b_path)
    print(f"  Saved: {fig_b_path}")

    # --- Figure 8.7c ---
    print("\n6. Creating Figure 8.7c (per-user trajectories)...")
    fig_c_path = f"{output_dir}/figure_8_7c_per_user_trajectories.png"
    create_figure_8_7c(event_times, fig_c_path)
    print(f"  Saved: {fig_c_path}")

    # --- Per-user JAEB export (additive; does not affect cohort for tables/figures above) ---
    print("\n7. Exporting per-user durability keyed by JAEB PtID...")
    export_by_jaeb_id(durability, output_dir)

    # --- Summary statistics ---
    print("\n8. Summary statistics:")
    print(f"  Mean follow-up:     {durability['days_post_adoption'].mean():.0f} days "
          f"({durability['weeks_post_adoption'].mean():.1f} weeks)")
    print(f"  Median follow-up:   {durability['days_post_adoption'].median():.0f} days")
    print(f"  Mean autobolus days: {durability['autobolus_days'].mean():.0f} / "
          f"{durability['days_post_adoption'].mean():.0f}")
    print(f"  Mean final AB %:    {durability['final_autobolus_pct'].mean():.3f}")

    print("\n" + "=" * 60)
    print("Analysis 8.7 Complete!")
    print(f"Outputs saved to: {output_dir}/")
    print("=" * 60)

    return {
        "table_8_7a": table_a,
        "durability": durability,
    }


def run_in_databricks(spark, suffix: str = "", table_suffix: str = ""):
    return run_analysis(spark, suffix=suffix, table_suffix=table_suffix)


# =============================================================================
# Figure 8.7d — Discontinuation by subgroup (from partner summary CSV)
# =============================================================================


def load_subgroup_discontinuation_stats(csv_path: str) -> pd.DataFrame:
    """Load the partner's per-subgroup discontinuation CSV. Splits the
    `SubGroupCategory` numeric-prefix off for display."""
    df = pd.read_csv(csv_path)
    df["display_label"] = df["SubGroupCategory"].str.split(".", n=1).str[1]
    return df


def create_figure_8_7d(stats_df: pd.DataFrame, filepath: str):
    """Discontinuation rate by demographic subgroup.

    One panel per subgroup, two boxes per panel: each box is centered at the
    point-estimate proportion (`PropDiscontinued`), with whiskers collapsed to
    the 95% Clopper-Pearson CI bounds computed from `N` and `NumDiscontinued`.
    Each panel is labelled with its subgroup. No p-value is drawn: the
    partner's `pValue` column (Barnard's, Bonferroni-corrected) belongs in the
    table, and what the box means belongs in the caption.
    """
    fig, axes = plt.subplots(1, len(SUBGROUP_ORDER), figsize=(15, 5), sharey=True)

    for ax, (subgroup, display) in zip(axes, SUBGROUP_ORDER):
        rows = (
            stats_df[stats_df["SubGroup"] == subgroup]
            .sort_values("SubGroupCategory")
        )
        if len(rows) != 2:
            ax.text(0.5, 0.5, f"Expected 2 levels,\ngot {len(rows)}",
                    ha="center", va="center", fontsize=FONT["annotation"],
                    transform=ax.transAxes)
            ax.set_title(display, fontsize=FONT["title"], fontweight="bold")
            continue

        boxes = []
        for _, r in rows.iterrows():
            lo, hi = clopper_pearson_ci(int(r["NumDiscontinued"]), int(r["N"]))
            p = r["PropDiscontinued"]
            boxes.append({"med": p, "q1": lo, "q3": hi,
                          "whislo": lo, "whishi": hi, "fliers": []})

        bp = ax.bxp(boxes, positions=[0, 1], widths=0.5,
                    patch_artist=True, showcaps=False, showfliers=False)
        bp["boxes"][0].set(facecolor=COLORS_PRIMARY, alpha=0.7)
        bp["boxes"][1].set(facecolor=COLORS_SECONDARY, alpha=0.7)

        for pos, (_, r) in zip([0, 1], rows.iterrows()):
            _, hi = clopper_pearson_ci(int(r["NumDiscontinued"]), int(r["N"]))
            ax.text(pos, hi + 0.02, f"n={int(r['N'])}",
                    ha="center", va="bottom", fontsize=FONT["tick"] - 2)

        ax.set_xticks([0, 1])
        ax.set_xticklabels(rows["display_label"].tolist(),
                           fontsize=FONT["tick"], rotation=15, ha="right")
        ax.tick_params(axis="y", labelsize=FONT["tick"])

        ax.set_title(display, fontsize=FONT["title"], fontweight="bold")
        ax.grid(axis="y", alpha=0.3)

    # room above the tallest box for its count label, so the count stays clear of the panel label
    lowest, highest = axes[0].get_ylim()
    axes[0].set_ylim(lowest, highest + COUNT_LABEL_HEADROOM * (highest - lowest))

    axes[0].set_ylabel("Discontinuation Rate", fontsize=FONT["axis_label"])
    # no title in the image: the caption carries it (MC, 2026-12-08)
    plt.tight_layout()

    plt.savefig(filepath, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {filepath}")


def render_subgroup_figure(csv_path: str, output_dir: str = OUTPUT_DIR):
    os.makedirs(output_dir, exist_ok=True)
    print("=" * 60)
    print("Analysis 8.7: Subgroup Discontinuation Figure")
    print("=" * 60)
    print(f"\nInput CSV: {csv_path}")

    stats_df = load_subgroup_discontinuation_stats(csv_path)
    path = os.path.join(output_dir, "figure_8_7d_subgroup_discontinuation.png")
    create_figure_8_7d(stats_df, path)

    print("\n" + "=" * 60)
    print(f"Outputs saved to: {output_dir}/")
    print("=" * 60)


# =============================================================================
# CLI dispatcher
# =============================================================================


def _parse_args():
    parser = argparse.ArgumentParser(description="Analysis 8.7")
    parser.add_argument("--mode", choices=("default", "figures"), default="default",
                        help="default: full Databricks analysis. "
                             "figures: render Figure 8.7d from partner summary CSV.")
    parser.add_argument("--input-csv", default=None,
                        help="Path to partner summary CSV (required for --mode figures).")
    parser.add_argument("--output-dir", default=OUTPUT_DIR,
                        help=f"Output directory (default: {OUTPUT_DIR}).")
    parser.add_argument("--suffix", default="",
                        help="output-dir suffix, e.g. _box080 (durability is "
                             "box-independent — routes output only, not source tables).")
    parser.add_argument("--table-suffix", default="",
                        help="durability and event-time table suffix for a "
                             "dosing-coverage variant, e.g. _cov070.")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    if args.mode == "figures":
        if not args.input_csv:
            raise SystemExit("--mode figures requires --input-csv PATH")
        render_subgroup_figure(args.input_csv, args.output_dir)
    else:
        run_in_databricks(spark, suffix=args.suffix, table_suffix=args.table_suffix)  # type: ignore[name-defined]
