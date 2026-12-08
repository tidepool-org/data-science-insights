"""Offline test of the test catalog's build stamp (testing/integration/run_pipeline.py; no Spark).

The one-click runs rebuild the test catalog only when what it is generated from changed since
its build. Checked:
  - the source hash moves with the content of a staging script, a new staging script, and a
    fixture builder, and does not move with a test file or a file of another kind
  - the files hashed are every staging script, the harness with its fixture builders, and the
    two helper files the PLN-1008 fixture builder imports
  - no staging script, and neither fixture builder, imports project code from outside the
    folders hashed (such an import would change the catalog without changing the hash)
  - a rebuild is called for by a missing terminal table, a missing stamp, a stamp of another
    source hash, and a stamp of another Spark version, and by nothing else
  - a rebuild drops the stamp before the tables, and the one-click entry point rebuilds only
    when there is a reason
  - run_everything's step forces a rebuild only when told to

Run locally:
  python testing/integration/test_catalog_build_stamp_offline.py
"""

import ast
import os
import shutil
import sys
import tempfile

_here = os.path.dirname(os.path.abspath(__file__))
_fda_root = os.path.normpath(os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
sys.path.insert(0, os.path.join(_fda_root, "data_staging"))
sys.path.insert(0, os.path.join(_fda_root, "production_runs"))
sys.path.insert(0, _here)

import run_everything  # type: ignore # noqa: E402
import run_pipeline  # type: ignore # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402


def _write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(text)


def _invented_tree():
    root = tempfile.mkdtemp()
    _write(os.path.join(root, "data_staging", "export_a.py"), "A = 1\n")
    _write(os.path.join(root, "data_staging", "cohort_constants.py"), "B = 2\n")
    _write(os.path.join(root, "testing", "integration", "run_pipeline.py"), "C = 3\n")
    _write(os.path.join(root, "testing", "integration", "build_synthetic_bddp.py"), "D = 4\n")
    _write(os.path.join(root, "testing", "integration", "test_analysis_8_1.py"), "E = 5\n")
    return root


def test_the_hash_moves_with_what_the_catalog_is_generated_from_and_nothing_else():
    root = _invented_tree()
    first = run_pipeline.catalog_source_hash(root)
    assert first == run_pipeline.catalog_source_hash(root)
    # not with a test file, a note, or an analysis
    _write(os.path.join(root, "testing", "integration", "test_analysis_8_1.py"), "E = 6\n")
    _write(os.path.join(root, "data_staging", "notes.md"), "a note\n")
    _write(os.path.join(root, "analysis", "analysis_8-1.py"), "F = 1\n")
    assert run_pipeline.catalog_source_hash(root) == first
    seen = {first}
    for path, text in ((os.path.join("data_staging", "export_a.py"), "A = 10\n"),
                       (os.path.join("data_staging", "export_new.py"), "N = 1\n"),
                       (os.path.join("data_staging", "query.sql"), "SELECT 1\n"),
                       (os.path.join("testing", "integration", "build_synthetic_bddp.py"), "D = 40\n"),
                       (os.path.join("testing", "integration", "run_pipeline.py"), "C = 30\n")):
        _write(os.path.join(root, path), text)
        changed = run_pipeline.catalog_source_hash(root)
        assert changed not in seen, path
        seen.add(changed)
    shutil.rmtree(root)


def test_the_files_hashed_are_the_staging_scripts_and_the_harness():
    files = run_pipeline.catalog_source_files()
    staging = sorted(os.path.join("data_staging", name) for name in os.listdir(os.path.join(_fda_root, "data_staging"))
                     if name.endswith(".py"))
    harness = [os.path.join("testing", "integration", name)
               for name in ("build_synthetic_bddp.py", "build_synthetic_nma_bddp.py", "run_pipeline.py")]
    harness += [os.path.join("testing", "nma_test_helpers.py"), os.path.join("testing", "staging_test_helpers.py")]
    assert files == sorted(staging + harness), files
    assert os.path.join("data_staging", "export_exercise_sessions.py") in files
    assert not any(os.path.basename(path).startswith("test_") for path in files), files


def _project_modules():
    """{module name: folder from FDA_real_world_data} for every .py file of the project."""
    found = {}
    for folder, subfolders, names in os.walk(_fda_root):
        subfolders[:] = [name for name in subfolders if name not in ("outputs", "__pycache__")]
        for name in names:
            if name.endswith(".py"):
                found.setdefault(name[:-3], set()).add(os.path.relpath(folder, _fda_root))
    return found


def test_nothing_hashed_imports_project_code_from_outside_the_folders_hashed():
    project = _project_modules()
    hashed = {os.path.basename(path)[:-3] for path in run_pipeline.catalog_source_files()}
    # run_progress times the rebuild and writes no table
    allowed = hashed | {"run_progress"}
    offenders = []
    for path in run_pipeline.catalog_source_files():
        with open(os.path.join(_fda_root, path)) as handle:
            tree = ast.parse(handle.read())
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [alias.name.split(".")[0] for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                names = [node.module.split(".")[0]]
            offenders += [(path, name) for name in names if name in project and name not in allowed]
    assert offenders == [], f"imports of project code that the catalog's source hash does not cover: {offenders}"


class FakeCatalog:
    def __init__(self, tables):
        self.tables = tables

    def tableExists(self, name):
        return name in self.tables


class FakeSpark:
    """A catalog of table names, a stamp, and a record of the statements run."""

    def __init__(self, stamp_rows, version="15.4", missing=()):
        tables = {run_pipeline.TABLES[key] for key in run_pipeline.TERMINAL_TABLES} - set(missing)
        if stamp_rows is not None:
            tables.add(run_pipeline.BUILD_STAMP_TABLE)
        self.catalog = FakeCatalog(tables)
        self.version = version
        self.stamp_rows = stamp_rows or []
        self.statements = []

    def sql(self, statement):
        self.statements.append(" ".join(statement.split()))
        rows = self.stamp_rows
        return type("Result", (), {"collect": staticmethod(lambda: rows)})()


def _stamp(source=None, version="15.4"):
    return [{"source_sha256": run_pipeline.catalog_source_hash() if source is None else source, "spark_version": version}]


def test_a_rebuild_is_called_for_by_a_change_and_by_nothing_else():
    assert run_pipeline.rebuild_reason(FakeSpark(_stamp())) is None
    one_terminal = run_pipeline.TABLES[run_pipeline.TERMINAL_TABLES[0]]
    assert "terminal table" in run_pipeline.rebuild_reason(FakeSpark(_stamp(), missing=[one_terminal]))
    assert "no build stamp" in run_pipeline.rebuild_reason(FakeSpark(None))
    assert "0 rows" in run_pipeline.rebuild_reason(FakeSpark([]))
    assert "changed since the build" in run_pipeline.rebuild_reason(FakeSpark(_stamp(source="0" * 64)))
    assert "Spark 14.3" in run_pipeline.rebuild_reason(FakeSpark(_stamp(version="14.3")))


def test_a_rebuild_drops_the_stamp_first_and_writes_the_current_hash():
    spark = FakeSpark(_stamp())
    run_pipeline._drop_all(spark)
    assert spark.statements[0] == f"DROP TABLE IF EXISTS {run_pipeline.BUILD_STAMP_TABLE}", spark.statements[0]
    assert len(spark.statements) == 1 + len(run_pipeline.TABLES)
    assert run_pipeline.BUILD_STAMP_TABLE not in run_pipeline.TABLES.values()
    spark = FakeSpark(None)
    run_pipeline._write_build_stamp(spark)
    assert run_pipeline.catalog_source_hash() in spark.statements[0] and "'15.4' AS spark_version" in spark.statements[0]


def test_the_one_click_entry_point_rebuilds_only_when_there_is_a_reason():
    built = []
    original = run_pipeline.main
    run_pipeline.main = lambda spark=None, force=True: built.append(force)
    try:
        assert run_pipeline.build_when_changed(FakeSpark(_stamp())) is None
        assert built == []
        assert "changed" in run_pipeline.build_when_changed(FakeSpark(_stamp(source="0" * 64)))
        assert built == [True]
    finally:
        run_pipeline.main = original


def test_the_run_step_forces_a_rebuild_only_when_told_to():
    calls = []
    held = sys.modules.get("run_pipeline")
    stand_in = type(sys)("run_pipeline")
    stand_in.main = lambda spark, force=True: calls.append(("main", force))
    stand_in.build_when_changed = lambda spark: calls.append(("when changed",))
    sys.modules["run_pipeline"] = stand_in
    try:
        assert run_everything.FORCE_TEST_CATALOG_REBUILD is False
        assert run_everything.run_test_catalog(None) is True
        assert run_everything.run_test_catalog(None, force=True) is True
    finally:
        sys.modules["run_pipeline"] = held
    assert calls == [("when changed",), ("main", True)], calls


if __name__ == "__main__":
    run_tests([
        test_the_hash_moves_with_what_the_catalog_is_generated_from_and_nothing_else,
        test_the_files_hashed_are_the_staging_scripts_and_the_harness,
        test_nothing_hashed_imports_project_code_from_outside_the_folders_hashed,
        test_a_rebuild_is_called_for_by_a_change_and_by_nothing_else,
        test_a_rebuild_drops_the_stamp_first_and_writes_the_current_hash,
        test_the_one_click_entry_point_rebuilds_only_when_there_is_a_reason,
        test_the_run_step_forces_a_rebuild_only_when_told_to,
    ], "test_catalog_build_stamp_offline")
