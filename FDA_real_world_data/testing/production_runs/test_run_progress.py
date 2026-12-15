"""Offline test of production_runs/run_progress.py on a fake clock: the status line, the
estimate from the mean and from the recorded history, repeated step names, the file the
runs append to, and the summary over time; the device-data source a staging run records
(rows written before the marker existed read the raw table), and the comparison of a run's
build times with the latest earlier builds that read the raw table."""

import datetime as dt
import os
import sys
import tempfile

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_HERE, "..", "..", "production_runs")))

import run_progress  # noqa: E402


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def _at(hour):
    return dt.datetime(2026, 11, 17, hour, 0, 0, tzinfo=dt.timezone.utc)


def test_format_duration():
    assert [run_progress.format_duration(s) for s in (0, 42, 185, 3725)] == ["0s", "42s", "3m05s", "1h02m"]
    print("PASS: durations read as seconds, minutes, hours")


def test_status_estimate_history_and_summary():
    with tempfile.TemporaryDirectory() as folder:
        history = os.path.join(folder, "times", "run_times.csv")
        clock, lines = FakeClock(), []
        run = run_progress.RunProgress("demo: a,b", total=3, clock=clock, history=history, emit=lines.append, now=_at(9))
        run.step("first")
        assert lines[-1] == "first  (1/3, 0s elapsed)", lines[-1]          # nothing to estimate from yet
        clock.now = 60
        run.step("second", line="[demo] second")
        assert lines[-2] == "    took 1m00s"
        assert lines[-1] == "[demo] second  (2/3, 1m00s elapsed, about 2m00s left)", lines[-1]   # the mean times two left
        clock.now = 90
        run.step("second")                                                  # a repeated name is numbered
        clock.now = 100
        summary = run.finish()
        assert [name for name, _, _ in summary["steps"]] == ["first", "second", "second #2"]
        assert summary["total_seconds"] == 100 and summary["slowest"][0] == ("first", 60)
        assert summary["recorded_at"] == history and summary["previous_total_seconds"] is None
        assert lines[-5] == "[demo: a,b] 3 step(s) in 1m40s", lines[-5]
        assert lines[-1] == f"  times recorded in {history}"

        # the file: a header and one row per step
        rows = run_progress.read_history(history)
        assert [(r["step_number"], r["step"], r["seconds"], r["passed"]) for r in rows] == [
            ("1", "first", 60.0, True), ("2", "second", 30.0, True), ("3", "second #2", 10.0, True)], rows
        assert rows[0]["run_started_utc"] == "2026-11-17T09:00:00+00:00" and rows[0]["steps_in_run"] == "3"

        # the next run of the same label estimates from the file, with no total given
        clock2, lines2 = FakeClock(), []
        again = run_progress.RunProgress("demo: a,b", clock=clock2, history=history, emit=lines2.append, now=_at(10))
        assert again.total == 3, "the number of steps comes from the recorded run"
        again.step("first")
        assert lines2[-1] == "first  (1/3, 0s elapsed, about 1m40s left)", lines2[-1]
        clock2.now = 30                                                     # half-way through a 60 s step
        assert again.status() == "1/3, 30s elapsed, about 1m10s left", again.status()
        again.step("second", announce=False)
        assert len(lines2) == 2 and lines2[-1] == "    took 30s", "an unannounced step prints nothing"
        clock2.now = 55
        assert again.end_step(ok=False) == 25
        assert again.status() == "2/3, 55s elapsed, about 10s left", again.status()
        table = again.finish()
        assert table["steps"][1] == ("second", 25, False) and table["previous_total_seconds"] == 100
        assert lines2[-4] == "[demo: a,b] 2 step(s) in 55s (the previous run: 1m40s)", lines2[-4]

        # the record over time: both runs, appended, and the summary
        rows = run_progress.read_history(history)
        assert len(rows) == 5 and {r["run_started_utc"][11:13] for r in rows} == {"09", "10"}
        text = run_progress.summarize(rows)
        assert text[0] == "demo: a,b: 2 run(s), latest 55s on 2026-11-17T10:00:00+00:00, median 1m18s", text[0]
        assert text[1] == "  last totals: 2026-11-17T09:00 1m40s, 2026-11-17T10:00 55s (a step failed)", text[1]
        assert "  first: 30s against a median of 1m00s (-30s)" in text, text

        # another label has no earlier run and no total: elapsed only
        other = run_progress.RunProgress("other", clock=FakeClock(), history=history, emit=lambda _: None)
        other.step("x")
        assert other.status() == "step 1, 0s elapsed"
        assert run_progress.read_history(os.path.join(folder, "absent.csv")) == []
    print("PASS: status, estimates, repeated names, the appended file, the summary over time")


def test_the_latest_duration_of_each_step_across_the_runs_of_a_driver():
    def row(started, label, step, seconds):
        return {"run_started_utc": started, "run_label": label, "step": step, "seconds": seconds, "passed": True}
    rows = [
        row("2026-01-01T00:00:00+00:00", "production_staging:base,nma", "base | a", 10.0),
        row("2026-01-01T00:00:00+00:00", "production_staging:base,nma", "nma | b", 20.0),
        row("2026-01-02T00:00:00+00:00", "production_staging:base", "base | a", 12.0),
        row("2026-01-03T00:00:00+00:00", "production_analyses:8-1", "base | a", 99.0),
    ]
    latest = run_progress.latest_step_seconds(rows, "production_staging:")
    assert latest == {"base | a": 12.0, "nma | b": 20.0}, latest
    print("PASS: the latest duration of each step across the runs of one driver")


def test_a_step_kept_in_the_earlier_run_is_taken_off_the_time_left_when_it_is_done():
    """The earlier run records a step it kept as "<name> (kept)". In this run the same step is
    done, and counted against the time of the open step, whether it is built or kept."""
    with tempfile.TemporaryDirectory() as folder:
        history = os.path.join(folder, "run_times.csv")
        then = [0.0]
        earlier = run_progress.RunProgress("driver:x", clock=lambda: then[0], history=history, emit=lambda line: None)
        earlier.step("a")
        earlier.mark_open_step_kept()
        then[0] = 4.0                                         # a took 4 seconds, kept
        earlier.step("b")
        then[0] = 34.0                                        # b took 30 seconds, built
        earlier.finish(announce=False)
        assert [row["step"] for row in run_progress.read_history(history)] == ["a" + run_progress.KEPT_SUFFIX, "b"]
        now = [0.0]
        run = run_progress.RunProgress("driver:x", clock=lambda: now[0], history=history, emit=lambda line: None)
        assert run._remaining_seconds() == 34.0
        run.step("a")
        now[0] = 1.0
        assert run._remaining_seconds() == 33.0               # the open step counts against its earlier time
        run.mark_open_step_kept()
        assert run._remaining_seconds() == 33.0               # and still does once it is marked kept
        run.step("b")
        assert run._remaining_seconds() == 30.0               # a is done: its 4 seconds are off, whatever a took
        now[0] = 11.0
        assert run._remaining_seconds() == 20.0
    print("PASS: a step kept in the earlier run is taken off the time left when it is done")


OLD_HEADER = "run_started_utc,run_label,step_number,step,seconds,passed,steps_in_run"


def test_the_source_marker_is_recorded_and_rows_without_one_read_the_raw_table():
    with tempfile.TemporaryDirectory() as folder:
        # a file begun before the marker existed: seven columns, no marker
        old_file = os.path.join(folder, "old.csv")
        with open(old_file, "w") as handle:
            handle.write(OLD_HEADER + "\n2026-11-18T09:00:00+00:00,production_staging:base,1,base | a,100.0,1,1\n")
        assert [row["device_data_source"] for row in run_progress.read_history(old_file)] == [run_progress.SOURCE_RAW]

        # a staging run appends to it with its marker; the old row still reads, and the old header stays
        clock = FakeClock()
        run = run_progress.RunProgress("production_staging:base", clock=clock, history=old_file, emit=lambda _: None,
                                       now=_at(10), device_data_source=run_progress.SOURCE_LOOP_USER_RECORDS)
        run.step("base | a")
        clock.now = 40
        timing = run.finish()
        assert timing["run_started_utc"] == "2026-11-17T10:00:00+00:00", timing
        rows = run_progress.read_history(old_file)
        assert [(row["step"], row["seconds"], row["device_data_source"]) for row in rows] == [
            ("base | a", 100.0, run_progress.SOURCE_RAW), ("base | a", 40.0, run_progress.SOURCE_LOOP_USER_RECORDS)], rows
        assert all(None not in row for row in rows), "the field past the old header is folded into the marker"
        with open(old_file) as handle:
            assert handle.readline().strip() == OLD_HEADER

        # a run that reads no device data (the test suite) leaves the marker empty, read as the raw table
        other = run_progress.RunProgress("test_suite:all", clock=FakeClock(), history=old_file, emit=lambda _: None, now=_at(11))
        other.step("t")
        other.finish()
        assert run_progress.read_history(old_file)[-1]["device_data_source"] == run_progress.SOURCE_RAW

        # a new file carries the marker under its own column
        new_file = os.path.join(folder, "new.csv")
        fresh = run_progress.RunProgress("production_staging:base", clock=FakeClock(), history=new_file, emit=lambda _: None,
                                         now=_at(12), device_data_source=run_progress.SOURCE_RAW)
        fresh.step("base | a")
        fresh.finish()
        with open(new_file) as handle:
            assert handle.readline().strip() == ",".join(run_progress.HISTORY_COLUMNS)
        assert run_progress.HISTORY_COLUMNS[-1] == run_progress.DEVICE_DATA_SOURCE_COLUMN == "device_data_source"
        assert run_progress.read_history(new_file)[0]["device_data_source"] == run_progress.SOURCE_RAW
    print("PASS: the source marker, old rows without one, an old header, a new file")


def _history_row(started, label, step, seconds, source=None, passed=True):
    row = {"run_started_utc": started, "run_label": label, "step": step, "seconds": seconds, "passed": passed}
    if source is not None:
        row["device_data_source"] = source
    return row


EARLIER_ROWS = [
    # the oldest raw-source build of table a, written before the marker existed (no marker at all)
    _history_row("2026-11-01T00:00:00+00:00", "production_staging:base", "base | a", 900.0),
    # the latest raw-source builds: a without a marker, b with the raw marker
    _history_row("2026-11-10T00:00:00+00:00", "production_staging:base,nma", "base | a", 600.0),
    _history_row("2026-11-10T00:00:00+00:00", "production_staging:base,nma", "nma | b", 300.0, run_progress.SOURCE_RAW),
    # a later build that read the copy is not a raw-source build
    _history_row("2026-11-20T00:00:00+00:00", "production_staging:base", "base | a", 50.0, run_progress.SOURCE_LOOP_USER_RECORDS),
    # a failed raw-source build is no build, and another driver's step of the same name is not this table
    _history_row("2026-11-21T00:00:00+00:00", "production_staging:base", "base | a", 5.0, run_progress.SOURCE_RAW, passed=False),
    _history_row("2026-11-22T00:00:00+00:00", "production_analyses:8-1", "base | a", 7.0),
    # a run that started after this one is not earlier
    _history_row("2026-12-09T00:00:00+00:00", "production_staging:base", "base | a", 1.0, run_progress.SOURCE_RAW),
]
THIS_RUN_STARTED = "2026-12-04T00:00:00+00:00"
THIS_RUN_STEPS = [("loop_user_records | loop_user_records", 1000.0, True), ("loop_user_records | jaeb_user_link", 50.0, True),
                  ("base | a", 200.0, True), ("nma | b", 100.0, True), ("nma | c", 30.0, True)]


def _compare(steps=THIS_RUN_STEPS, source=run_progress.SOURCE_LOOP_USER_RECORDS, built=True, rows=EARLIER_ROWS):
    return run_progress.compare_with_raw_source_builds(
        rows, steps, THIS_RUN_STARTED, "production_staging:", device_data_source=source,
        extract_step_prefix="loop_user_records | ", extract_built=built)


def test_each_table_is_set_beside_its_latest_earlier_raw_source_build():
    comparison = _compare()
    assert [(t["table"], t["seconds"], t["earlier_seconds"], t["difference_seconds"]) for t in comparison["tables"]] == [
        ("base | a", 200.0, 600.0, -400.0), ("nma | b", 100.0, 300.0, -200.0), ("nma | c", 30.0, None, None)], comparison["tables"]
    assert comparison["tables"][0]["earlier_run_started_utc"] == "2026-11-10T00:00:00+00:00"
    assert (comparison["compared_tables"], comparison["compared_seconds"], comparison["compared_earlier_seconds"],
            comparison["compared_difference_seconds"]) == (2, 300.0, 900.0, -600.0), comparison
    assert comparison["all_tables_seconds"] == 330.0, "the copy's own step is outside the totals"
    assert comparison["extract_step_ran"] and comparison["extract_seconds"] == 1050.0 and comparison["extract_built"]
    # 1050 s of build over 600 s saved a run: paid back on the second run
    assert comparison["runs_to_pay_back"] == 2, comparison["runs_to_pay_back"]
    print("PASS: each table beside its latest earlier raw-source build, the totals, the runs to pay back")


def test_the_runs_to_pay_back_are_computed_only_when_they_can_be():
    assert _compare(built=False)["runs_to_pay_back"] is None, "the copy was kept, so this run has no build time"
    assert _compare(source=run_progress.SOURCE_RAW)["runs_to_pay_back"] is None, "a raw-source run builds no copy to pay back"
    assert _compare(rows=[])["runs_to_pay_back"] is None and _compare(rows=[])["compared_tables"] == 0
    slower = [("loop_user_records | loop_user_records", 1000.0, True), ("base | a", 700.0, True)]
    assert _compare(steps=slower)["runs_to_pay_back"] is None, "a run that was not faster pays nothing back"
    quick_build = [("loop_user_records | loop_user_records", 10.0, True), ("base | a", 200.0, True)]
    assert _compare(steps=quick_build)["runs_to_pay_back"] == 1
    without_the_step = [("base | a", 200.0, True)]
    assert not _compare(steps=without_the_step, built=False)["extract_step_ran"]
    print("PASS: no payback for a kept copy, a raw-source run, no earlier build, or a slower run")


def test_the_comparison_prints_every_table_the_totals_and_the_payback():
    lines = []
    run_progress.print_source_comparison(_compare(), emit=lines.append)
    text = "\n".join(lines)
    assert "which read the copy of the Loop users' records" in lines[0], lines[0]
    a_line = next(line for line in lines if line.strip().startswith("base | a"))
    assert a_line.split()[3:] == ["3m20s", "10m00s", "-6m40s", "(built", "2026-11-10)"], a_line
    assert next(line for line in lines if line.strip().startswith("nma | c")).endswith("no earlier build recorded")
    assert any("total of the tables with an earlier build" in line and "5m00s" in line and "15m00s" in line and "-10m00s" in line
               for line in lines), text
    assert any("total of every table of this run" in line and "5m30s" in line for line in lines), text
    assert any("the loop_user_records step, outside the totals" in line and "17m30s" in line and "built in this run" in line
               for line in lines), text
    assert lines[-1].endswith("is paid back after 2 run(s) of these tables") and "10m00s less" in lines[-1], lines[-1]

    # a raw-source run prints the table and stops there
    lines.clear()
    run_progress.print_source_comparison(_compare(source=run_progress.SOURCE_RAW), emit=lines.append)
    assert "which read the raw device-data table" in lines[0] and "total of every table" in lines[-1], lines
    # a kept copy, and a run with no earlier build at all
    lines.clear()
    run_progress.print_source_comparison(_compare(built=False), emit=lines.append)
    assert "kept in this run" in lines[-2] and "not computed here" in lines[-1], lines[-2:]
    lines.clear()
    run_progress.print_source_comparison(_compare(rows=[]), emit=lines.append)
    assert sum("no earlier build recorded" in line for line in lines) == 4 and "cannot be computed" in lines[-1], lines
    print("PASS: the printed comparison")


if __name__ == "__main__":
    test_format_duration()
    test_status_estimate_history_and_summary()
    test_the_latest_duration_of_each_step_across_the_runs_of_a_driver()
    test_a_step_kept_in_the_earlier_run_is_taken_off_the_time_left_when_it_is_done()
    test_the_source_marker_is_recorded_and_rows_without_one_read_the_raw_table()
    test_each_table_is_set_beside_its_latest_earlier_raw_source_build()
    test_the_runs_to_pay_back_are_computed_only_when_they_can_be()
    test_the_comparison_prints_every_table_the_totals_and_the_payback()
    print("test_run_progress: all checks passed")
