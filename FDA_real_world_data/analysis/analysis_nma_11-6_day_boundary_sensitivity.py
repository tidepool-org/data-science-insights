"""Day boundary sensitivity of the user-days with and without meal announcement
(Test Methods Section 11.6; NMA decision D45; MC, 2026-12-04).

A day is the UTC date (decision D29), so it begins at a different local hour
for users in different time zones. This analysis states whether the paired
comparison of days without meal announcement against days with carbohydrate
entries depends on the hour a day begins. It repeats that comparison on the
cohort tables staged with the day beginning 3 and 6 hours after midnight UTC
(cohort_constants.DAY_BOUNDARY_SHIFT_HOURS; production_runs/
run_production_staging.py, step nma_day_boundary) and sets the results beside
the primary ones.

Stages, for each age cohort (data_loading.NMA_AGE_COHORTS) and each build (the
primary, then each shift):
  1. Read the build's cohort table (the snapshot under outputs/nma/, or the
     table when a Spark session is given), keep the analysis cohort and the
     age cohort, and restrict the comparator days to users with a day without
     a carbohydrate entry, exactly as analysis 8-1 does.
  2. Compute the paired statistics of every classification and endpoint with
     analysis 8-1's own function, so the primary rows equal Table 8.1a
     (expanded) value for value.
  3. Count the analyzed days and users, and the days and users of each
     classification and of the comparator.

Outputs (analysis/outputs/nma/analysis_11_6/<cohort>/):
  table_11_6_day_boundary_paired.csv      one row per build, classification, and endpoint: the paired
                                          statistics of analysis 8-1's Table 8.1a (expanded)
  table_11_6_day_boundary_comparison.csv  one row per classification and endpoint: the mean paired
                                          difference, its confidence interval, and the number of pairs
                                          under each build side by side, and each shift's change from
                                          the primary
  table_11_6_day_boundary_days.csv        one row per build and group of days: days and users

Run locally (no Spark) once the three snapshots are on disk:
  python analysis/analysis_nma_11-6_day_boundary_sensitivity.py
"""

import argparse
import importlib.util
import os
import shutil
import sys

import pandas as pd

try:
    _ANALYSIS_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _ANALYSIS_DIR = (
        "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
        "FDA_real_world_data/analysis"
    )
if _ANALYSIS_DIR not in sys.path:
    sys.path.insert(0, _ANALYSIS_DIR)

from utils import statistics  # noqa: E402
from utils.data_loading import (  # noqa: E402
    CATALOG,
    CLASSIFICATIONS,
    COMPARATOR_FLAG,
    COMPARATOR_LABEL,
    DAY_BOUNDARY_SHIFT_HOURS,
    NMA_ANALYSIS_READY_TABLE,
    analysis_dir,
    day_shift_suffix,
    load_nma_day_level,
    nma_snapshot_csv,
    prepare_nma_day_level,
    restrict_nma_comparator,
    NMA_AGE_COHORTS,
    select_nma_cohort,
)

# The primary build (no shift) first, then each shift.
BUILDS = (0,) + tuple(DAY_BOUNDARY_SHIFT_HOURS)
PAIRED_ANALYSIS_FILE = "analysis_nma_8-1_glycemic_outcomes_vs_carb_entry.py"
# The columns of the paired table set side by side in the comparison table.
COMPARED_COLUMNS = ("n_pairs", "diff_mean", "diff_ci_low", "diff_ci_hi")


def load_paired_analysis():
    """Analysis 8-1 as a module (its file name carries hyphens): the paired statistics are its."""
    path = os.path.join(_ANALYSIS_DIR, PAIRED_ANALYSIS_FILE)
    spec = importlib.util.spec_from_file_location("nma_paired_analysis", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build_label(day_shift_hours):
    """How a build is named in the tables: the hour of UTC at which its day begins."""
    return "primary (day begins 00:00 UTC)" if day_shift_hours == 0 else f"day begins {day_shift_hours:02d}:00 UTC"


def cohort_table_name(day_shift_hours):
    """The cohort table of a build: the production name, with the shift's suffix for a shifted build."""
    return NMA_ANALYSIS_READY_TABLE + day_shift_suffix(day_shift_hours)


def read_build(day_shift_hours, spark=None):
    """Stage 1, the read: the analysis cohort's rows of one build's cohort table."""
    table = cohort_table_name(day_shift_hours)
    if spark is not None:
        return load_nma_day_level(spark, f"{CATALOG}.{table}")
    path = nma_snapshot_csv(table)
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"no snapshot of {table} at {path}. The shifted cohort tables are staged by "
            "production_runs/run_production_staging.py, step nma_day_boundary, which writes each snapshot "
            "beside the primary's.")
    return prepare_nma_day_level(pd.read_csv(path), label=table)


def select_days(day_level, cohort):
    """Stage 1, the selection: the age cohort and the comparator restriction of analysis 8-1."""
    return restrict_nma_comparator(select_nma_cohort(day_level, cohort=cohort))


def paired_rows(days, day_shift_hours, contrasts_table):
    """Stage 2: analysis 8-1's paired statistics for one build, labelled with the build."""
    rows = contrasts_table(days, statistics)
    rows.insert(0, "build", build_label(day_shift_hours))
    rows.insert(0, "day_shift_hours", day_shift_hours)
    return rows


def day_counts(days, day_shift_hours):
    """Stage 3: the days and users analyzed, and those of each classification and of the comparator."""
    groups = [("analyzed days", None)] + [(label, flag) for flag, label in CLASSIFICATIONS] + [(COMPARATOR_LABEL, COMPARATOR_FLAG)]
    rows = []
    for label, flag in groups:
        of_group = days if flag is None else days[days[flag] == True]  # noqa: E712
        rows.append({"day_shift_hours": day_shift_hours, "build": build_label(day_shift_hours), "days_of": label,
                     "n_days": len(of_group), "n_users": of_group["_userId"].nunique()})
    return pd.DataFrame(rows)


def compare_builds(paired):
    """The builds side by side: one row per classification and endpoint, the compared columns of
    each build suffixed with its shift, and each shift's mean difference less the primary's."""
    keys = ["classification", "endpoint", "label"]
    wide = None
    for day_shift_hours in BUILDS:
        of_build = paired[paired["day_shift_hours"] == day_shift_hours][keys + list(COMPARED_COLUMNS)]
        of_build = of_build.rename(columns={column: f"{column}_shift_{day_shift_hours}h" for column in COMPARED_COLUMNS})
        wide = of_build if wide is None else wide.merge(of_build, on=keys, how="outer", validate="one_to_one")
    for day_shift_hours in BUILDS[1:]:
        wide[f"diff_mean_change_shift_{day_shift_hours}h"] = (
            wide[f"diff_mean_shift_{day_shift_hours}h"] - wide["diff_mean_shift_0h"])
    return wide


def run(spark=None, output_root=None):
    """Every cohort and build; the tables under outputs/nma/analysis_11_6/<cohort>/."""
    if output_root is None:
        output_root = os.path.join(analysis_dir(), "outputs", "nma", "analysis_11_6")
    contrasts_table = load_paired_analysis().contrasts_table
    day_level = {day_shift_hours: read_build(day_shift_hours, spark) for day_shift_hours in BUILDS}
    for cohort in NMA_AGE_COHORTS:
        output_dir = os.path.join(output_root, cohort)
        shutil.rmtree(output_dir, ignore_errors=True)
        if select_nma_cohort(day_level[BUILDS[0]], cohort=cohort).empty:   # age unknown, in the synthetic data
            print(f"[day boundary sensitivity] {cohort}: no user-days in this age group, nothing written")
            continue
        os.makedirs(output_dir)
        paired, counts = [], []
        for day_shift_hours in BUILDS:
            days = select_days(day_level[day_shift_hours], cohort)
            paired.append(paired_rows(days, day_shift_hours, contrasts_table))
            counts.append(day_counts(days, day_shift_hours))
        paired = pd.concat(paired, ignore_index=True)
        paired.to_csv(os.path.join(output_dir, "table_11_6_day_boundary_paired.csv"), index=False)
        compare_builds(paired).to_csv(os.path.join(output_dir, "table_11_6_day_boundary_comparison.csv"), index=False)
        pd.concat(counts, ignore_index=True).to_csv(os.path.join(output_dir, "table_11_6_day_boundary_days.csv"), index=False)
        print(f"[day boundary sensitivity] {cohort}: three tables written to {output_dir}")


def main(spark=None):
    """The entry point the analysis drivers call."""
    run(spark)


if __name__ == "__main__":
    _parser = argparse.ArgumentParser()
    _parser.add_argument("--output_root", default=None)
    _args, _ = _parser.parse_known_args()
    try:
        _spark = spark  # type: ignore[name-defined]  # noqa: F821
    except NameError:
        _spark = None
    run(_spark, output_root=_args.output_root)
