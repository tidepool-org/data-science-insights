"""
Unit test for production_runs/package_run_outputs.py (no Spark).

An invented results folder is packaged, and the tests check that only the
result folders are taken; that a CSV file with an identifier column is left
out and named; that each sensitivity analysis gets its files and one with no
file is reported as not found; that the zips hold the index and the files
under their folders; and that the package folder is wiped on a second run.
"""

import datetime as dt
import os
import sys
import tempfile
import zipfile

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = ("/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/"
             "FDA_real_world_data/testing/production_runs")
sys.path.insert(0, os.path.join(_here, "..", "..", "production_runs"))
sys.path.insert(0, os.path.join(_here, ".."))

import package_run_outputs  # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402

INVENTED_FILES = {
    "analysis_8_1/table_8_1a_parametric.csv": "Endpoint,N\nTime in range,1\n",
    "analysis_8_1/figure_8_1c_stacked_bars.png": "picture",
    "analysis_8_1_box070/table_8_1a_parametric.csv": "Endpoint,N\nTime in range,1\n",
    "analysis_8_1_daily_coverage/table_8_1a_parametric.csv": "Endpoint,N\nTime in range,1\n",
    "analysis_8_1_daily_glucose_coverage_comparison/table_8_1_comparison_paired_differences.csv": "analysis,endpoint\na,b\n",
    "analysis_8_1_across_segment_quality_filters_comparison/table_8_1_comparison_paired_differences.csv": "analysis,endpoint\na,b\n",
    "analysis_8_7/table_8_7a_overall.csv": "Outcome,N\nSustained,1\n",
    "analysis_8_7/autobolus_durability_by_jaeb_id.csv": "PtID,weeks\nx,1\n",
    "analysis_8_7_allversions/table_8_7a_overall.csv": "Outcome,N\nSustained,1\n",
    "analysis_ir_6b/intermediate/episodes.csv": "_userId,hours\nx,1\n",
    "analysis_ir_6b/working.parquet": "binary",
    "cohort_6_3/table_6_3a_cohort_flow.csv": "stage,n_users\nfirst,1\n",
    "nma/analysis_11_6/all/table_11_6_day_boundary_days.csv": "build,n_days\nprimary,1\n",
    "nma/analysis_8_1/all/table_12_1a_windowed_sensitivity.csv": "classification,n\na,1\n",
    "nma/count_plausibility/profile.csv": "bucket,n\na,1\n",
    "nma/csv_to_figure_map.csv": "csv,figure\na,b\n",
    "exercise/analysis_8_1/table_8_1b_sessions_by_exposure_group.csv": "group,n_sessions\na,1\n",
    "previous_run/analysis_8_1/table_8_1a_parametric.csv": "Endpoint,N\nTime in range,1\n",
    "nma_staged_2026-11-17/analysis_8_1/table.csv": "a,b\n1,2\n",
}


def make_tree(root):
    results = os.path.join(root, "analysis", "outputs")
    for path, text in INVENTED_FILES.items():
        target = os.path.join(results, path)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "w", encoding="utf-8") as handle:
            handle.write(text)
    os.makedirs(os.path.join(root, "outputs", "nma"))
    with open(os.path.join(root, "outputs", "nma", "nma_user_day_analysis_ready.csv.gz"), "w") as handle:
        handle.write("snapshot")
    with open(os.path.join(root, "outputs", "run_manifest.json"), "w") as handle:
        handle.write("{}")
    return results


def package(root, with_bundle=False):
    results = make_tree(root) if not os.path.isdir(os.path.join(root, "analysis")) else os.path.join(root, "analysis", "outputs")
    bundle = os.path.join(root, "outputs", "analysis_bundle")
    if with_bundle:
        os.makedirs(bundle, exist_ok=True)
        with open(os.path.join(bundle, "table.parquet"), "w") as handle:
            handle.write("bundle")
    return package_run_outputs.run(
        package_folder=os.path.join(root, "outputs", "run_package"), bundle_folder=bundle,
        snapshot_folder=os.path.join(root, "outputs", "nma"), fda_root=root,
        now=dt.datetime(2026, 12, 5, 12, 0, 0, tzinfo=dt.timezone.utc))


def index_of(root):
    with open(os.path.join(root, "outputs", "run_package", "INDEX.md"), encoding="utf-8") as handle:
        return handle.read().replace(os.sep, "/")


def test_only_result_folders_are_taken():
    with tempfile.TemporaryDirectory() as root:
        outcome = package(root)
        taken = {path.replace(os.sep, "/") for path in outcome["taken"]}
        assert "analysis_8_1/table_8_1a_parametric.csv" in taken
        assert "nma/analysis_11_6/all/table_11_6_day_boundary_days.csv" in taken
        assert "nma/csv_to_figure_map.csv" in taken
        assert "exercise/analysis_8_1/table_8_1b_sessions_by_exposure_group.csv" in taken, taken
        assert not any(path.startswith(("previous_run", "nma_staged", "nma/count_plausibility")) for path in taken), taken


def test_identifier_files_and_other_extensions_are_left_out_and_named():
    with tempfile.TemporaryDirectory() as root:
        outcome = package(root)
        left_out = {path.replace(os.sep, "/"): reason for path, reason in outcome["left_out"]}
        assert "PtID" in left_out["analysis_8_7/autobolus_durability_by_jaeb_id.csv"]
        assert "_userId" in left_out["analysis_ir_6b/intermediate/episodes.csv"]
        assert "extension" in left_out["analysis_ir_6b/working.parquet"]
        taken = {path.replace(os.sep, "/") for path in outcome["taken"]}
        assert not taken & set(left_out)
        with zipfile.ZipFile(outcome["written"]["analysis_results"][0]) as archive:
            names = archive.namelist()
        assert not any("by_jaeb_id" in name or "episodes.csv" in name for name in names), names


def test_identifier_column_pattern():
    for column in ("_userId", "userid", "PtID", "jaeb_pt_id", "user_id", "user_alias", "participant_id"):
        assert package_run_outputs.IDENTIFIER_COLUMN.search(column), column
    for column in ("Endpoint", "n_users", "Users, n", "stage", "width", "period", "overridePreset"):
        assert not package_run_outputs.IDENTIFIER_COLUMN.search(column), column


def test_sensitivity_analyses_get_their_files_and_a_missing_one_is_reported():
    with tempfile.TemporaryDirectory() as root:
        outcome = package(root)
        sensitivity = {folder: [path.replace(os.sep, "/") for path in files] for folder, (_, files) in outcome["sensitivity"].items()}
        assert sensitivity["07_daily_glucose_coverage"] == [
            "analysis_8_1/table_8_1a_parametric.csv", "analysis_8_1_daily_coverage/table_8_1a_parametric.csv",
            "analysis_8_1_daily_glucose_coverage_comparison/table_8_1_comparison_paired_differences.csv"]
        # the comparison across the window builds goes with the builds it compares, and with no other analysis
        across_builds = "analysis_8_1_across_segment_quality_filters_comparison/table_8_1_comparison_paired_differences.csv"
        assert [folder for folder, files in sensitivity.items() if across_builds in files] == ["01_segment_quality_filter"]
        assert "analysis_8_1_box070/table_8_1a_parametric.csv" in sensitivity["01_segment_quality_filter"]
        assert sensitivity["08_durability_loop_version"] == [
            "analysis_8_7/table_8_7a_overall.csv", "analysis_8_7_allversions/table_8_7a_overall.csv"]
        assert sensitivity["06_day_boundary"] == ["nma/analysis_11_6/all/table_11_6_day_boundary_days.csv"]
        assert sensitivity["03_temporally_matched_comparator"] == ["nma/analysis_8_1/all/table_12_1a_windowed_sensitivity.csv"]
        assert sensitivity["10_time_zone_in_the_mitigation_check"] == []
        assert "analysis/outputs/previous_run" in index_of(root)
        with open(os.path.join(root, "outputs", "run_package", "INDEX.md"), encoding="utf-8") as handle:
            index = handle.read()
        assert "### Time Zone in the Mitigation Check" in index and "**Not found:**" in index
        assert "nma_user_day_analysis_ready.csv.gz" in index and "previous_run" in index
        with zipfile.ZipFile(outcome["written"]["sensitivity_results"][0]) as archive:
            names = archive.namelist()
        assert "INDEX.md" in names
        assert "sensitivity/06_day_boundary/nma/analysis_11_6/all/table_11_6_day_boundary_days.csv" in names, names


def test_zips_hold_results_records_and_the_bundle_and_the_folder_is_wiped():
    with tempfile.TemporaryDirectory() as root:
        first = package(root)
        assert "analysis_bundle" not in first["written"]
        stale = os.path.join(root, "outputs", "run_package", "left_from_an_earlier_run.txt")
        with open(stale, "w") as handle:
            handle.write("old")
        second = package(root, with_bundle=True)
        assert not os.path.exists(stale)
        with zipfile.ZipFile(second["written"]["analysis_results"][0]) as archive:
            names = archive.namelist()
        assert "results/analysis_8_1/figure_8_1c_stacked_bars.png" in names
        assert "run_records/outputs__run_manifest.json" in names
        with zipfile.ZipFile(second["written"]["analysis_bundle"][0]) as archive:
            assert "analysis_bundle/table.parquet" in archive.namelist()


def test_a_folder_in_two_places_is_taken_from_where_it_changed_last():
    with tempfile.TemporaryDirectory() as root:
        make_tree(root)
        driver_folder = os.path.join(root, "production_runs", "outputs", "analysis_8_1")
        os.makedirs(driver_folder)
        newer = os.path.join(driver_folder, "table_8_1a_parametric.csv")
        with open(newer, "w", encoding="utf-8") as handle:
            handle.write("Endpoint,N\nTime in range,2\n")
        later = os.path.getmtime(os.path.join(root, "analysis", "outputs", "analysis_8_1", "table_8_1a_parametric.csv")) + 100
        os.utime(newer, (later, later))
        only_there = os.path.join(root, "production_runs", "outputs", "analysis_ir_2")
        os.makedirs(only_there)
        with open(os.path.join(only_there, "table_ir2d_outcomes_by_group_time_zone_known.csv"), "w") as handle:
            handle.write("Outcome,N\na,1\n")
        outcome = package(root)
        assert outcome["places"]["analysis_8_1"] == os.path.join("production_runs", "outputs"), outcome["places"]
        assert outcome["places"]["analysis_8_7"] == os.path.join("analysis", "outputs"), outcome["places"]
        taken = {path.replace(os.sep, "/") for path in outcome["taken"]}
        assert "analysis_8_1/figure_8_1c_stacked_bars.png" not in taken, "the older copy of the folder must not be mixed in"
        with zipfile.ZipFile(outcome["written"]["analysis_results"][0]) as archive:
            assert b"Time in range,2" in archive.read("results/analysis_8_1/table_8_1a_parametric.csv")
        assert outcome["sensitivity"]["10_time_zone_in_the_mitigation_check"][1] == [
            os.path.join("analysis_ir_2", "table_ir2d_outcomes_by_group_time_zone_known.csv")]


def _random_files(folder, sizes):
    """Files of random bytes, which deflate cannot shrink, so a part's size is known in advance.
    Returns the (source path, name in the zip) entries."""
    entries = []
    for number, size in enumerate(sizes):
        source = os.path.join(folder, f"file_{number:02d}.bin")
        with open(source, "wb") as handle:
            handle.write(os.urandom(size))
        entries.append((source, os.path.join("results", f"analysis_{number:02d}", f"file_{number:02d}.bin")))
    return entries


def test_compressed_size_is_the_size_zipfile_writes():
    with tempfile.TemporaryDirectory() as folder:
        source = os.path.join(folder, "table.csv")
        with open(source, "w", encoding="utf-8") as handle:
            handle.write("".join(f"{row},{row * 7 % 13},text {row % 5}\n" for row in range(20000)))
        with zipfile.ZipFile(os.path.join(folder, "one.zip"), "w", zipfile.ZIP_DEFLATED) as archive:
            archive.write(source, "table.csv")
        with zipfile.ZipFile(os.path.join(folder, "one.zip")) as archive:
            written = archive.getinfo("table.csv").compress_size
        assert package_run_outputs.compressed_size(source) == written, (package_run_outputs.compressed_size(source), written)


def test_a_large_zip_is_written_in_parts_that_together_hold_every_file_once():
    limit = 10000
    with tempfile.TemporaryDirectory() as folder:
        entries = _random_files(folder, [3000] * 7)
        target = os.path.join(folder, "package", "analysis_results_2026-12-14T120000Z.zip")
        os.makedirs(os.path.dirname(target))
        parts = package_run_outputs.write_zip_parts(target, entries, "# index\n", part_limit=limit)
        names = [os.path.basename(path) for path, _, _ in parts]
        assert len(parts) > 1, names
        assert names == [f"analysis_results_2026-12-14T120000Z_part{number:02d}of{len(parts):02d}.zip"
                         for number in range(1, len(parts) + 1)], names
        seen = []
        unzipped = os.path.join(folder, "unzipped")
        for path, size, files in parts:
            assert size == os.path.getsize(path) and size <= limit, (path, size)
            with zipfile.ZipFile(path) as archive:
                assert archive.testzip() is None
                inside = archive.namelist()
                assert inside[0] == "INDEX.md" and archive.read("INDEX.md") == b"# index\n"
                assert len(inside) - 1 == files
                seen += inside[1:]
                archive.extractall(unzipped)
        expected = [name.replace(os.sep, "/") for _, name in entries]
        assert seen == expected, seen
        # the parts unzipped into one folder give the files one zip would, byte for byte
        for source, name in entries:
            with open(source, "rb") as original, open(os.path.join(unzipped, name), "rb") as copy:
                assert original.read() == copy.read(), name


def test_a_file_too_large_for_any_part_has_a_part_of_its_own_and_a_small_zip_keeps_its_name():
    with tempfile.TemporaryDirectory() as folder:
        entries = _random_files(folder, [2000, 15000, 2000])
        target = os.path.join(folder, "analysis_bundle_2026-12-14T120000Z.zip")
        parts = package_run_outputs.plan_parts(entries, "# index\n", part_limit=10000)
        assert [[name for _, name in part] for part in parts] == [[entries[0][1]], [entries[1][1]], [entries[2][1]]], parts
        whole = package_run_outputs.write_zip_parts(target, entries, "# index\n", part_limit=10 ** 6)
        assert [(os.path.basename(path), files) for path, _, files in whole] == [(os.path.basename(target), 3)], whole
        assert package_run_outputs.part_path(target, 1, 1) == target


def test_the_index_beside_the_zips_names_every_part():
    with tempfile.TemporaryDirectory() as root:
        outcome = package(root, with_bundle=True)
        index = index_of(root)
        assert "## Zips in this folder" in index
        for path, _, files in outcome["zips"]:
            assert f"| `{os.path.basename(path)}` | {files} |" in index, (path, index)
        assert sorted(os.listdir(os.path.join(root, "outputs", "run_package"))) == sorted(
            ["INDEX.md"] + [os.path.basename(path) for path, _, _ in outcome["zips"]])


if __name__ == "__main__":
    run_tests([
        test_compressed_size_is_the_size_zipfile_writes,
        test_a_large_zip_is_written_in_parts_that_together_hold_every_file_once,
        test_a_file_too_large_for_any_part_has_a_part_of_its_own_and_a_small_zip_keeps_its_name,
        test_the_index_beside_the_zips_names_every_part,
        test_a_folder_in_two_places_is_taken_from_where_it_changed_last,
        test_only_result_folders_are_taken,
        test_identifier_files_and_other_extensions_are_left_out_and_named,
        test_identifier_column_pattern,
        test_sensitivity_analyses_get_their_files_and_a_missing_one_is_reported,
        test_zips_hold_results_records_and_the_bundle_and_the_folder_is_wiped,
    ], "test_package_run_outputs")
