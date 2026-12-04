"""
Independent cross-checks of the PLN-1001 and interactive-review analyses, as
test_crosscheck_nma_8_*.py are for PLN-1008.

Each test recomputes one published table cell from the analysis bundle (the staged
tables as Parquet, production_runs/export_analysis_bundle.py) with explicit pandas,
written here and importing nothing from the analysis code, and asserts it equals
what the analysis wrote. What is recomputed independently is the path from the
staged cohort and endpoint tables to the cell: the selection on the staged cohort
flag and the primary diagnosis groups, the joins, the pairing, and the statistic.
The cohort flags themselves are the staging's, and are checked by the staging tests
and by the loaders' own re-derivation.

Checked:
  Table 6.3a   the users of the final stage of the transition flow
  Table 8.1a   users, and the temp-basal mean, autobolus mean, and mean paired difference of
               time in range and of mean glucose
  Table 8.7a   eligible, discontinued, and sustained users
  Table 8.8a   users with carbohydrate data
  Table IR-2b  users and mean time in range of each guardrail group
  Table IR-6a  members, and members with glucose data, of the first category in each period

Not checked here: analyses 8-2, 8-3, 8-4, 8-5, 8-6, IR-1, IR-3, and the dose-response
episodes, and no p-value or confidence interval of any table.

Gating: the tests SKIP when there is no bundle, and when the outputs on disk were not
written from the bundle on disk by production_runs/run_local_analyses.py (the local run
manifest names the bundle it read), because a mismatch between the two would then
say nothing about the code. With a matching pair, a missing table or a differing cell FAILS.
"""

import json
import os
import sys

import pandas as pd

_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_DIR, "..")))
from offline_test_helpers import run_tests, skip  # noqa: E402

_FDA_ROOT = os.path.normpath(os.path.join(_DIR, "..", ".."))
BUNDLE = os.path.join(_FDA_ROOT, "outputs", "analysis_bundle")
BUNDLE_MANIFEST = os.path.join(BUNDLE, "bundle_manifest.json")
OUT = os.path.join(_FDA_ROOT, "analysis", "outputs")
LOCAL_RUN_MANIFEST = os.path.join(OUT, "run_manifest_local_bundle.json")

TEMP_BASAL_PERIOD, AUTOBOLUS_PERIOD = "tb_to_ab_seg1", "tb_to_ab_seg2"
WINDOW_KEY = ["_userId", "tb_to_ab_seg1_start", "segment_rank"]
# How Table IR-2b heads the column of each staged guardrail group.
GUARDRAIL_GROUP_COLUMNS = {"never_preset": "Never-preset", "compliant": "Compliant preset user", "p_only": "P-only",
                           "m_only": "M-only", "both": "Both"}
# Half of the last printed digit of each table.
TOLERANCE_TWO_DECIMALS, TOLERANCE_ONE_DECIMAL = 0.005 + 1e-9, 0.05 + 1e-9


def outputs_are_of_this_bundle():
    """True when the local run that wrote the outputs names the bundle on disk: the run's manifest
    records the bundle it read by the time the bundle was created."""
    if not os.path.exists(LOCAL_RUN_MANIFEST):
        return False
    with open(BUNDLE_MANIFEST, encoding="utf-8") as handle:
        bundle_created = json.load(handle)["created_utc"]
    with open(LOCAL_RUN_MANIFEST, encoding="utf-8") as handle:
        tables_read = json.load(handle).get("spark_version", "")
    return bundle_created in tables_read


def bundle_table(name):
    """One staged table of the bundle. Skips the test when the bundle and the outputs are not a pair."""
    if not os.path.exists(BUNDLE_MANIFEST):
        skip(f"no analysis bundle on disk: {BUNDLE}")
    if not outputs_are_of_this_bundle():
        skip("the outputs on disk were not written from the bundle on disk; run production_runs/run_local_analyses.py")
    return pd.read_parquet(os.path.join(BUNDLE, name + ".parquet"))


def output_table(relative_path):
    path = os.path.join(OUT, relative_path)
    if not os.path.exists(path):
        raise AssertionError(f"output table missing: {path}; run production_runs/run_local_analyses.py")
    return pd.read_csv(path)


def leading_number(cell):
    """The number a cell opens with: '71.69 ± 14.37' and '74.2 ± 12.9 | 76.0 [...]' give the mean."""
    return float(str(cell).replace(",", "").split("±")[0].split("|")[0].split("(")[0].strip())


def primary(frame, flag):
    """The rows a staged cohort flag admits, of the primary diagnosis groups."""
    return frame[(frame[flag] == True) & (frame["is_primary_diagnosis"] == True)]  # noqa: E712


def transition_periods(endpoint):
    """One row per user of the transition cohort with the endpoint in the temp-basal and autobolus periods."""
    cohort = primary(bundle_table("transition_cohort"), "in_transition_cohort")
    assert not cohort["_userId"].duplicated().any(), "one window per user in the transition cohort"
    endpoints = bundle_table("glycemic_endpoints_transition")
    joined = cohort[WINDOW_KEY].merge(endpoints[WINDOW_KEY + ["segment", endpoint]], on=WINDOW_KEY, how="inner")
    wide = joined.pivot(index="_userId", columns="segment", values=endpoint).astype(float)
    return wide[[TEMP_BASAL_PERIOD, AUTOBOLUS_PERIOD]].dropna()


def check_table_8_1a_row(endpoint, label):
    periods = transition_periods(endpoint)
    table = output_table("analysis_8_1/table_8_1a_parametric.csv")
    row = table[table["Endpoint"] == label]
    assert len(row) == 1, f"Table 8.1a has {len(row)} row(s) labelled {label!r}"
    row = row.iloc[0]
    recomputed = {
        "Temp Basal Mean ± SD": periods[TEMP_BASAL_PERIOD].mean(),
        "Autobolus Mean ± SD": periods[AUTOBOLUS_PERIOD].mean(),
        "Paired Diff Mean ± SD": (periods[AUTOBOLUS_PERIOD] - periods[TEMP_BASAL_PERIOD]).mean(),
    }
    for column, value in recomputed.items():
        published = leading_number(row[column])
        assert abs(value - published) < TOLERANCE_TWO_DECIMALS, f"Table 8.1a {label}, {column}: recomputed {value:.4f}, published {published}"
    assert int(row["N"]) == len(periods), f"Table 8.1a {label}, N: recomputed {len(periods)}, published {row['N']}"


def test_table_8_1a_time_in_range():
    check_table_8_1a_row("tir", "Time 70–180 mg/dL (%)")


def test_table_8_1a_mean_glucose():
    check_table_8_1a_row("mean_glucose", "Mean glucose (mg/dL)")


def test_table_6_3a_final_stage_is_the_transition_cohort():
    users = primary(bundle_table("transition_cohort"), "in_transition_cohort")["_userId"].nunique()
    flow = output_table("cohort_6_3/table_6_3a_cohort_flow.csv")
    published = int(flow["n_users"].iloc[-1])
    assert users == published, f"Table 6.3a final stage ({flow['stage'].iloc[-1]}): recomputed {users}, published {published}"


def test_table_8_7a_durability_counts():
    cohort = primary(bundle_table("autobolus_durability"), "in_durability_cohort")
    discontinued = int((cohort["is_discontinued"] == True).sum())  # noqa: E712
    recomputed = {"Total eligible users": len(cohort), "Discontinued (returned to temp basal)": discontinued,
                  "Sustained autobolus use": len(cohort) - discontinued}
    table = output_table("analysis_8_7/table_8_7a_autobolus_adoption_durability_overall.csv").set_index("Outcome")
    for outcome, value in recomputed.items():
        assert int(table.loc[outcome, "N"]) == value, f"Table 8.7a {outcome}: recomputed {value}, published {table.loc[outcome, 'N']}"


def test_table_8_8a_users_with_carbohydrate_data():
    users = primary(bundle_table("transition_cohort"), "in_carb_cohort")["_userId"].nunique()
    table = output_table("analysis_8_8/table_8_8a_carbohydrate_consumption.csv").set_index("Metric")
    for period in ("Temp Basal", "Autobolus"):
        published = int(leading_number(table.loc["Users with carb data, n", period]))
        assert users == published, f"Table 8.8a users with carb data, {period}: recomputed {users}, published {published}"


def test_table_ir_2b_users_and_time_in_range_by_guardrail_group():
    groups = primary(bundle_table("user_guardrail_groups"), "in_outcome_cohort")
    endpoints = bundle_table("glycemic_endpoints_ab_days")
    joined = groups[["_userId", "guardrail_group"]].merge(endpoints[["_userId", "tir"]], on="_userId", how="inner")
    table = output_table("analysis_ir_2/table_ir2b_outcomes_by_group.csv").set_index("Outcome")
    assert set(joined["guardrail_group"]) <= set(GUARDRAIL_GROUP_COLUMNS), sorted(set(joined["guardrail_group"]))
    for group, column in GUARDRAIL_GROUP_COLUMNS.items():
        of_group = joined[joined["guardrail_group"] == group]
        published_users = int(leading_number(table.loc["Users, n", column]))
        assert len(of_group) == published_users, f"Table IR-2b users, {column}: recomputed {len(of_group)}, published {published_users}"
        if len(of_group) == 0:
            continue
        mean = of_group["tir"].astype(float).mean()
        published = leading_number(table.loc["Time 70–180 mg/dL (%)", column])
        assert abs(mean - published) < TOLERANCE_ONE_DECIMAL, f"Table IR-2b time in range, {column}: recomputed {mean:.3f}, published {published}"


def test_table_ir_6a_members_of_the_first_category():
    cohort = bundle_table("extreme_preset_cohort")
    cohort = cohort[cohort["is_primary_diagnosis"] == True]  # noqa: E712
    table = output_table("analysis_ir_6/table_ir6a_outcomes.csv")
    first_category = table[table["category"] == table["category"].iloc[0]]
    assert first_category["category"].iloc[0].startswith("Needs ≤"), first_category["category"].iloc[0]
    periods = sorted(cohort["segment"].unique())
    assert len(first_category) == len(periods), f"{len(first_category)} row(s) for {len(periods)} period(s)"
    for (_, row), period in zip(first_category.iterrows(), periods):
        of_period = cohort[(cohort["segment"] == period) & (cohort["member_needs_le_15pct"] == True)]  # noqa: E712
        members, with_glucose = len(of_period), int((of_period["has_cgm"] == True).sum())  # noqa: E712
        assert members == int(row["n_members"]), f"Table IR-6a {row['segment']} members: recomputed {members}, published {row['n_members']}"
        assert with_glucose == int(row["n_with_cgm"]), f"Table IR-6a {row['segment']} with glucose data: recomputed {with_glucose}, published {row['n_with_cgm']}"


if __name__ == "__main__":
    run_tests([
        test_table_6_3a_final_stage_is_the_transition_cohort,
        test_table_8_1a_time_in_range,
        test_table_8_1a_mean_glucose,
        test_table_8_7a_durability_counts,
        test_table_8_8a_users_with_carbohydrate_data,
        test_table_ir_2b_users_and_time_in_range_by_guardrail_group,
        test_table_ir_6a_members_of_the_first_category,
    ], "test_crosscheck_transition_and_presets")
