"""Offline test of Table 8.3c, the correlations of the preset parameter changes whose scatterplots
analysis 8-3 draws as Figure 8.3c. The function that draws the figure returns the table (since
2026-12-07); the figure itself carries no title and no statistic (since 2026-12-08).

An invented frame of five configurations is used: the table has one row per pair of parameters,
r and p equal scipy's Pearson correlation of the changes, n counts the configurations with both
changes, and a pair with fewer than three configurations has an empty r and p.
"""

import importlib.util
import os
import sys
import tempfile

import matplotlib
matplotlib.use("Agg")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy.stats import pearsonr  # noqa: E402

_here = os.path.dirname(os.path.abspath(__file__))
_analysis = os.path.normpath(os.path.join(_here, "..", "..", "analysis"))
sys.path.insert(0, _analysis)
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "analysis_8_3_offline", os.path.join(_analysis, "analysis_8-3_preset_parameter_changes.py"))
analysis_8_3 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(analysis_8_3)


def invented_configurations():
    """Five configurations; the glucose target is missing in the autobolus period for three."""
    return pd.DataFrame({
        "brsf_seg1":  [1.0, 0.8, 0.5, 1.2, 0.9],
        "brsf_seg2":  [0.9, 0.8, 0.7, 1.0, 1.1],
        "crisf_seg1": [1.0, 1.2, 2.0, 1.0, 1.5],
        "crisf_seg2": [1.1, 1.1, 1.6, 1.3, 1.2],
        "gtm_seg1":   [110.0, 120.0, 130.0, 140.0, 150.0],
        "gtm_seg2":   [115.0, 118.0, np.nan, np.nan, np.nan],
    })


def test_table_8_3c_holds_each_pair_with_scipys_correlation():
    frame = invented_configurations()
    with tempfile.TemporaryDirectory() as folder:
        table = analysis_8_3.create_figure_8_3c(frame, os.path.join(folder, "figure.png"))
    assert list(table.columns) == ["Parameter X", "Parameter Y", "r", "p", "n"], list(table.columns)
    assert len(table) == 3, table
    first = table.iloc[0]
    assert (first["Parameter X"], first["Parameter Y"]) == ("Basal Rate Scale Factor", "CR/ISF Scale Factor")
    expected_r, expected_p = pearsonr(frame["brsf_seg2"] - frame["brsf_seg1"], frame["crisf_seg2"] - frame["crisf_seg1"])
    assert first["n"] == 5 and abs(first["r"] - expected_r) < 1e-12 and abs(first["p"] - expected_p) < 1e-12, first


def test_a_pair_with_fewer_than_three_configurations_has_no_correlation():
    with tempfile.TemporaryDirectory() as folder:
        table = analysis_8_3.create_figure_8_3c(invented_configurations(), os.path.join(folder, "figure.png"))
    with_target = table[table["Parameter Y"] == "Glucose Target Midpoint (mg/dL)"]
    assert list(with_target["n"]) == [2, 2], with_target
    assert with_target["r"].isna().all() and with_target["p"].isna().all(), with_target


if __name__ == "__main__":
    run_tests([
        test_table_8_3c_holds_each_pair_with_scipys_correlation,
        test_a_pair_with_fewer_than_three_configurations_has_no_correlation,
    ], "test_analysis_8_3_correlations")
