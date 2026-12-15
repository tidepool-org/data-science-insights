"""Integration test for analysis 8-1 (TB vs AB performance).

Builds the synthetic BDDP fixture, runs the full staging pipeline against
it, then runs `analysis_8-1.run_analysis()` over a `RedirectingSpark`
wrapper so the analysis reads the `test_*`-prefixed tables instead of prod.

Predicted output (per archetypes.md):
- int_user_01, _02, _03 survive cohort filters; named drops 04/05/06 absent.
- int_user_08, _09 are kept (the preset archetypes carry full CBG since 2026-12-04, D40).
- Other transition-cohort archetypes (12-16) pass cohort and contribute to
  N — they're added for other analyses (8-5, 8-8) but don't perturb the
  three named TIR/hypo-event values for 01/02/03.
- int_user_01 paired diff: tir_seg1 == 50.0, tir_seg2 == 75.0
- int_user_02 paired diff: tir_seg1 == 75.0, tir_seg2 == 62.5 (decliner)
- int_user_03: hypo_events_seg1 == 1, hypo_events_seg2 == 0

Run on Databricks.
"""

import os
import shutil
import sys
import tempfile

import pandas as pd

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/integration"
sys.path.insert(0, os.path.join(_here, "..", ".."))  # for `analysis.utils`
sys.path.insert(0, os.path.join(_here, "..", "..", "analysis"))  # for `from utils...`

from testing.integration import run_pipeline  # noqa: E402
from utils import data_loading  # noqa: E402  (the module the analysis itself imports)

# Analysis filenames have a hyphen in them; can't be imported by name.
# Use importlib for the dashed module.
import importlib.util  # noqa: E402

_analysis_path = os.path.join(
    _here, "..", "..", "analysis",
    "analysis_8-1_comparative_clinical_performance_and_safety_of_autobolus_vs_temporary_basal_dosing_strategies.py",
)
_spec = importlib.util.spec_from_file_location("analysis_8_1", _analysis_path)
analysis_8_1 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(analysis_8_1)


spark = run_pipeline.get_spark()


def users_of_primary_cohort_with_no_settings_record(folder):
    """The users of the primary cohort (the primary diagnosis groups) with no settings record in
    effect, from the settings table an 8-1 run wrote to `folder`."""
    table = pd.read_csv(os.path.join(folder, analysis_8_1.SETTINGS_STATUS_FILE))
    by_status = table.set_index(analysis_8_1.SETTINGS_STATUS_COLUMN)[analysis_8_1.PRIMARY_COHORT_COLUMN]
    return int(by_status[data_loading.SETTINGS_STATUS_NO_RECORD])


def _row_for(df, user_id):
    rows = df[df["_userId"] == user_id]
    assert len(rows) == 1, f"expected 1 row for {user_id}, got {len(rows)}"
    return rows.iloc[0]


# Build/share-on-pass / teardown-on-fail: pipeline output is preserved
# across passing tests in the same session via run_pipeline's idempotency
# guard; any failure inside the session block drops the test tables so
# the next test rebuilds cleanly.
output_dir = tempfile.mkdtemp(prefix="int_test_8_1_")
try:
    with run_pipeline.session(spark):
        redirected = run_pipeline.RedirectingSpark(spark)
        result = analysis_8_1.run_analysis(redirected, output_dir=output_dir)
        df = result["df"]

        # ── Cohort assertions ─────────────────────────────────────────────
        # Containment-style: the three named survivors must be present and
        # the named drops must be absent. Other archetypes (12-16) with
        # full-TIR shape also pass — that's expected; they're added for
        # other analyses (8-5, 8-8).
        user_ids = set(df["_userId"].tolist())
        expected_survivors = {"int_user_01", "int_user_02", "int_user_03"}
        assert expected_survivors.issubset(user_ids), (
            f"expected int_user_01/02/03 in paired-diff frame; "
            f"missing {expected_survivors - user_ids}; got {sorted(user_ids)}"
        )
        print(f"PASS: 8-1 survivors include int_user_01, _02, _03 (cohort size = {len(user_ids)})")

        for dropped in ("int_user_04", "int_user_05", "int_user_06", "int_user_07"):
            assert dropped not in user_ids, f"{dropped} should be dropped; it's still in df"
        print("PASS: int_user_04 (version), _05 (cbg coverage), _06 (guardrail), _07 (age<6) dropped")

        # ── The two pump-settings sensitivity runs (MC, 2026-12-10) ───────
        # With the settings not read, the guardrail violator joins the cohort and no user
        # leaves it; with a settings record required, the cohort can only lose users. Each
        # run writes to its own folder, and every run counts its users by what the pump
        # settings in effect show.
        status_column, all_groups = analysis_8_1.SETTINGS_STATUS_COLUMN, "all"

        def settings_counts(folder):
            table = pd.read_csv(os.path.join(folder, analysis_8_1.SETTINGS_STATUS_FILE))
            return table.set_index(status_column)[all_groups]

        primary_counts = settings_counts(output_dir)
        assert primary_counts[data_loading.SETTINGS_STATUS_VIOLATION] == 0, "the cohort of the criterion holds no violation"
        assert primary_counts[analysis_8_1.ALL_WINDOWS_ROW] == len(result["df_all"])

        no_criterion_dir = os.path.join(output_dir, "no_settings_criterion")
        no_criterion = analysis_8_1.run_analysis(redirected, output_dir=no_criterion_dir,
                                                 settings_rule=data_loading.NO_SETTINGS_CRITERION)
        no_criterion_ids = set(no_criterion["df"]["_userId"])
        assert "int_user_06" in no_criterion_ids and user_ids < no_criterion_ids, \
            "the guardrail violator joins the cohort and no user leaves it"
        for dropped in ("int_user_04", "int_user_05", "int_user_07"):
            assert dropped not in no_criterion_ids, f"{dropped} fails another criterion and stays out"
        assert settings_counts(no_criterion_dir)[data_loading.SETTINGS_STATUS_VIOLATION] >= 1

        record_required_dir = os.path.join(output_dir, "settings_record_required")
        record_required = analysis_8_1.run_analysis(redirected, output_dir=record_required_dir,
                                                    settings_rule=data_loading.SETTINGS_RECORD_REQUIRED)
        record_required_ids = set(record_required["df"]["_userId"])
        assert record_required_ids <= user_ids and "int_user_06" not in record_required_ids
        required_counts = settings_counts(record_required_dir)
        assert required_counts[data_loading.SETTINGS_STATUS_NO_RECORD] == 0 and \
            required_counts[data_loading.SETTINGS_STATUS_VIOLATION] == 0, "only windows with settings read and within the guardrails"
        assert len(user_ids) - len(record_required_ids) <= users_of_primary_cohort_with_no_settings_record(output_dir), \
            "only a user whose window has no settings record in effect can leave (one with another window that has a record stays)"
        print(f"PASS: pump-settings sensitivity runs ({len(no_criterion_ids)} users with the settings not read, "
              f"{len(record_required_ids)} with a settings record required)")

        # The preset archetypes (int_user_08, _09) carry full CBG since 2026-12-04, because
        # the preset analyses use the window this comparison analyzes (NMA decision D40).
        for kept in ("int_user_08", "int_user_09"):
            assert kept in user_ids, f"{kept} carries full CBG and passes every criterion; it is missing from df"
            row = _row_for(df, kept)
            assert row["tir_seg1"] == 100.0 and row["tir_seg2"] == 100.0, (kept, row["tir_seg1"], row["tir_seg2"])
        print("PASS: int_user_08, _09 kept (the preset archetypes, full CBG at 100% time in range)")

        # ── TIR assertions ────────────────────────────────────────────────
        u1 = _row_for(df, "int_user_01")
        assert u1["tir_seg1"] == 50.0, f"int_user_01 tir_seg1 expected 50.0, got {u1['tir_seg1']}"
        assert u1["tir_seg2"] == 75.0, f"int_user_01 tir_seg2 expected 75.0, got {u1['tir_seg2']}"
        print("PASS: int_user_01 tir_seg1 = 50.0, tir_seg2 = 75.0")

        u2 = _row_for(df, "int_user_02")
        assert u2["tir_seg1"] == 75.0, f"int_user_02 tir_seg1 expected 75.0, got {u2['tir_seg1']}"
        assert u2["tir_seg2"] == 62.5, f"int_user_02 tir_seg2 expected 62.5, got {u2['tir_seg2']}"
        print("PASS: int_user_02 tir_seg1 = 75.0, tir_seg2 = 62.5 (decliner)")

        u3 = _row_for(df, "int_user_03")
        assert u3["hypo_events_seg1"] == 1, (
            f"int_user_03 hypo_events_seg1 expected 1, got {u3['hypo_events_seg1']}"
        )
        assert u3["hypo_events_seg2"] == 0, (
            f"int_user_03 hypo_events_seg2 expected 0, got {u3['hypo_events_seg2']}"
        )
        print("PASS: int_user_03 hypo_events_seg1 = 1, hypo_events_seg2 = 0")

        # ── Output artifact assertions ────────────────────────────────────
        expected_outputs = (
            "table_8_1a_parametric.csv",
            "table_8_1a_nonparametric.csv",
            "figure_8_1c_stacked_bars.png",
        )
        for f in expected_outputs:
            path = os.path.join(output_dir, f)
            assert os.path.exists(path), f"missing expected output: {f}"
        print("PASS: expected output artifacts written")

        # ── Parametric table sanity ───────────────────────────────────────
        table_p = pd.read_csv(os.path.join(output_dir, "table_8_1a_parametric.csv"))
        tir_row = table_p[table_p["Endpoint"] == "Time 70–180 mg/dL (%)"].iloc[0]
        assert tir_row["N"] >= 3, f"expected N>=3 in TIR row, got {tir_row['N']}"
        assert tir_row["N"] == len(user_ids), (
            f"parametric table N ({tir_row['N']}) should match cohort size ({len(user_ids)})"
        )
        print(f"PASS: table_8_1a_parametric Time 70-180 row N = {tir_row['N']}")

        print("\nAll integration assertions for analysis 8-1 passed.")
finally:
    shutil.rmtree(output_dir, ignore_errors=True)
