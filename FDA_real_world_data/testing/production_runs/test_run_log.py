"""Tests of production_runs/run_log.py: the console text and the warnings of a run are kept,
saved to outputs/run_log/ of the root given, and packaged with the run records. Every root is
a temp folder; nothing is written under the project.

Run: python testing/production_runs/test_run_log.py
"""
import csv
import os
import sys
import tempfile
import warnings

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, ".."))
sys.path.insert(0, os.path.join(_HERE, "..", "..", "production_runs"))

from offline_test_helpers import raises, run_tests  # noqa: E402
import run_log  # noqa: E402


def _read(root, name):
    with open(os.path.join(root, run_log.LOG_FOLDER, name), encoding="utf-8") as handle:
        return handle.read()


def _warning_rows(root):
    with open(os.path.join(root, run_log.LOG_FOLDER, run_log.WARNINGS_FILE), newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_console_text_of_both_streams_is_kept_and_still_printed():
    root = tempfile.mkdtemp()
    before = (sys.stdout, sys.stderr)
    with run_log.recording(root, "a run") as log:
        assert log is not None and run_log.active() is log
        print("a line on the console")
        sys.stderr.write("a line on the error stream\n")
        assert sys.stdout.encoding == before[0].encoding, "the copy answers for the stream it copies"
    assert (sys.stdout, sys.stderr) == before and run_log.active() is None
    text = _read(root, run_log.LOG_FILE)
    assert text.splitlines()[0].startswith("run log: a run, started ")
    assert "a line on the console\n" in text and "a line on the error stream\n" in text
    assert text.splitlines()[-1].startswith("run log: a run, ended ")


def test_each_distinct_warning_is_one_row_with_its_count():
    root = tempfile.mkdtemp()
    with warnings.catch_warnings():
        warnings.simplefilter("always")
        shown_before = warnings.showwarning
        with run_log.recording(root, "a run"):
            for _ in range(3):
                warnings.warn_explicit("a slow legend", UserWarning, os.path.join(root, "analysis", "one.py"), 12)
            warnings.warn_explicit("something else", RuntimeWarning, "/elsewhere/two.py", 7)
        shown_after = warnings.showwarning
    rows = _warning_rows(root)
    assert [row["message"] for row in rows] == ["a slow legend", "something else"], rows   # most frequent first
    assert rows[0]["count"] == "3" and rows[0]["category"] == "UserWarning" and rows[0]["line"] == "12"
    assert rows[0]["file"] == os.path.join("analysis", "one.py"), "a file under the root is named from the root"
    assert rows[1]["file"] == "/elsewhere/two.py" and rows[1]["count"] == "1"
    assert list(rows[0]) == run_log.WARNING_COLUMNS
    assert shown_after == shown_before, "the warnings are shown as before once the run ends"
    # the warning's own text reached the console and so the log
    assert "a slow legend" in _read(root, run_log.LOG_FILE)


def test_a_run_with_no_warning_writes_the_header_only():
    root = tempfile.mkdtemp()
    with run_log.recording(root, "a run"):
        print("quiet")
    assert _warning_rows(root) == []


def test_saved_before_the_end_holds_the_log_so_far():
    """The packager saves the log before it gathers the results."""
    root = tempfile.mkdtemp()
    assert run_log.save_active() is None, "nothing to save outside a recording"
    with run_log.recording(root, "a run"):
        print("before the package")
        written = run_log.save_active()
        assert [os.path.basename(path) for path in written] == [run_log.LOG_FILE, run_log.WARNINGS_FILE]
        so_far = _read(root, run_log.LOG_FILE)
        assert "before the package" in so_far and "ended" not in so_far
        print("after the package")
    assert "after the package" in _read(root, run_log.LOG_FILE)


def test_a_failure_passes_through_with_its_traceback_in_the_log():
    root = tempfile.mkdtemp()

    def failing_run():
        with run_log.recording(root, "a run"):
            raise ValueError("the staging stopped")

    raises(ValueError, "the staging stopped", failing_run)
    text = _read(root, run_log.LOG_FILE)
    assert "Traceback" in text and "ValueError: the staging stopped" in text
    assert run_log.active() is None


def test_a_recording_inside_another_is_the_outer_one():
    root, inner_root = tempfile.mkdtemp(), tempfile.mkdtemp()
    with run_log.recording(root, "outer") as outer:
        with run_log.recording(inner_root, "inner") as inner:
            assert inner is None and run_log.active() is outer
            print("printed inside both")
        assert run_log.active() is outer, "the inner one ends nothing"
    assert "printed inside both" in _read(root, run_log.LOG_FILE)
    assert not os.path.exists(os.path.join(inner_root, run_log.LOG_FOLDER))


def test_an_older_log_is_removed_when_a_recording_starts():
    root = tempfile.mkdtemp()
    with run_log.recording(root, "first"):
        print("the first run")
    with run_log.recording(root, "second"):
        assert not os.path.exists(os.path.join(root, run_log.LOG_FOLDER)), "emptied until the new log is saved"
        print("the second run")
    text = _read(root, run_log.LOG_FILE)
    assert "the second run" in text and "the first run" not in text


def test_switched_off_keeps_nothing():
    root = tempfile.mkdtemp()
    run_log.RECORD_RUN_LOG = False
    try:
        with run_log.recording(root, "a run") as log:
            assert log is None
            print("not kept")
    finally:
        run_log.RECORD_RUN_LOG = True
    assert not os.path.exists(os.path.join(root, run_log.LOG_FOLDER))


def test_a_log_that_cannot_be_saved_stops_nothing():
    root = tempfile.mkdtemp()
    blocked = os.path.join(root, "outputs")
    with open(blocked, "w") as handle:                      # a file where the folder would go
        handle.write("")
    with run_log.recording(root, "a run") as log:
        print("the run goes on")
        assert log.save() is None
    assert os.path.isfile(blocked)


def test_a_stream_replaced_during_the_run_is_left_to_its_owner():
    root = tempfile.mkdtemp()
    console = sys.stdout
    replacement = open(os.devnull, "w")
    try:
        with run_log.recording(root, "a run"):
            sys.stdout = replacement
        assert sys.stdout is replacement
    finally:
        sys.stdout = console
        replacement.close()


def test_the_packager_takes_the_log_with_the_run_records():
    import package_run_outputs as packager
    for path in run_log.LOG_FILES:
        assert path in packager.RUN_RECORD_FILES, path


if __name__ == "__main__":
    # Inside a one-click run this file runs while that run's own recording is in progress. It is
    # set aside for the length of the tests, which each start their own on a temp folder, and put
    # back afterwards; what the tests print still reaches it through the console. Its warnings hook is
    # set aside too, so the warnings these tests raise on purpose are not counted in the run's summary.
    _outer = run_log.active()
    _outer_warning_hook = warnings.showwarning
    if _outer is not None:
        delattr(sys, run_log.ACTIVE_ATTRIBUTE)
        warnings.showwarning = _outer._showwarning
    try:
        run_tests([
            test_console_text_of_both_streams_is_kept_and_still_printed,
            test_each_distinct_warning_is_one_row_with_its_count,
            test_a_run_with_no_warning_writes_the_header_only,
            test_saved_before_the_end_holds_the_log_so_far,
            test_a_failure_passes_through_with_its_traceback_in_the_log,
            test_a_recording_inside_another_is_the_outer_one,
            test_an_older_log_is_removed_when_a_recording_starts,
            test_switched_off_keeps_nothing,
            test_a_log_that_cannot_be_saved_stops_nothing,
            test_a_stream_replaced_during_the_run_is_left_to_its_owner,
            test_the_packager_takes_the_log_with_the_run_records,
        ], "run_log")
    finally:
        if _outer is not None:
            setattr(sys, run_log.ACTIVE_ATTRIBUTE, _outer)
            warnings.showwarning = _outer_warning_hook
