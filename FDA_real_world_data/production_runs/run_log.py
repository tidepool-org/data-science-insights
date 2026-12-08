"""The console text of a one-click run, kept beside the results and packaged with them.

MC, 2026-12-08: "Do you save the pipeline output in the zip so you can review for warnings etc?"
Until then a run's printed lines and warnings lived only in the Databricks cell.

What is read: everything Python writes to the console during the run (sys.stdout and
sys.stderr), and every warning Python shows (warnings.showwarning).

What is done: each one-click driver runs inside `recording(...)`. For its length the two
console streams are passed through to the console unchanged and copied to a file, and each
warning shown is counted by its category, file, line, and message. The file is written on the
cluster's local disk and copied to the Workspace when the log is saved, because the Workspace
does not take every kind of write. The log is saved twice: by the packager just before it
gathers the results (`save_active`), so the zip holds the log up to the packaging step, and
when the run ends, so the folder holds the whole run, a failure's traceback included.

What is produced, in FDA_real_world_data/outputs/run_log/ (emptied when a recording starts, so
a zip never holds an older run's log as this run's):
  run_log.txt        the console text, opened by a line naming the run and its start
  run_warnings.csv   one row per distinct warning (WARNING_COLUMNS), most frequent first
Both are in the packager's RUN_RECORD_FILES and reach each zip under run_records/.

Not captured: what Spark's own processes write (the Databricks driver log holds it).

The printed lines carry counts of users, so the log is a result file like any other: it goes
to the zip and to Drive and is never committed.

RECORD_RUN_LOG = False turns the whole thing off. Nothing here may stop a run: a failure to
keep or save the log is reported in one line and the run goes on.
"""
import collections
import contextlib
import csv
import datetime as dt
import os
import shutil
import sys
import tempfile
import traceback
import warnings

# Set to False to run with no log kept.
RECORD_RUN_LOG = True
# Where the log is saved, by path from FDA_real_world_data.
LOG_FOLDER = os.path.join("outputs", "run_log")
LOG_FILE = "run_log.txt"
WARNINGS_FILE = "run_warnings.csv"
LOG_FILES = [os.path.join(LOG_FOLDER, LOG_FILE), os.path.join(LOG_FOLDER, WARNINGS_FILE)]
WARNING_COLUMNS = ["count", "category", "file", "line", "message", "first_shown_utc"]
# The recording in progress is held on `sys` under this name, not on this module: a one-click
# run forgets and re-imports the project's modules between its steps (run_everything.
# forget_project_modules), and the recording has to be found by the re-imported copy.
ACTIVE_ATTRIBUTE = "_fda_run_log"
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def _now_utc():
    return dt.datetime.now(dt.timezone.utc).strftime(TIME_FORMAT)


class CopiedStream:
    """A console stream that passes every write through and hands a copy to the log. Every
    other attribute is the stream's own, so code that asks for its encoding or flushes it
    sees no difference."""

    def __init__(self, stream, log):
        self._stream = stream
        self._log = log

    def write(self, text):
        written = self._stream.write(text)
        self._log.keep(text)
        return written

    def writelines(self, lines):
        for line in lines:
            self.write(line)

    def flush(self):
        self._stream.flush()

    def __getattr__(self, name):
        return getattr(self._stream, name)


class RunLog:
    """One run's log: the console text in a local file and the count of each warning shown."""

    def __init__(self, fda_root, label):
        self.fda_root = fda_root
        self.folder = os.path.join(fda_root, LOG_FOLDER)
        self.label = label
        self.warning_counts = collections.OrderedDict()   # (category, file, line, message) -> [count, first shown]
        self.failure = None                               # why the log stopped being kept, when it did
        handle, self._local_path = tempfile.mkstemp(prefix="run_log_", suffix=".txt")
        self._local_file = os.fdopen(handle, "w", encoding="utf-8", errors="replace")
        self._console = None
        self._copied = None
        self._showwarning = None

    def keep(self, text):
        """Add console text to the local file. Never raises: a log that cannot be written is
        dropped and the run goes on."""
        if self.failure is not None:
            return
        try:
            self._local_file.write(text if isinstance(text, str) else str(text))
        except Exception as error:  # noqa: BLE001 - the log must never stop a run
            self.failure = f"{type(error).__name__}: {error}"

    def _file_as_written(self, filename):
        """A warning's file by path from FDA_real_world_data when it is under it."""
        filename = str(filename)
        root = self.fda_root.rstrip(os.sep) + os.sep
        return filename[len(root):] if filename.startswith(root) else filename

    def _count_warning(self, message, category, filename, lineno, file=None, line=None):
        try:
            key = (getattr(category, "__name__", str(category)), self._file_as_written(filename), int(lineno),
                   str(message))
            if key not in self.warning_counts:
                self.warning_counts[key] = [0, _now_utc()]
            self.warning_counts[key][0] += 1
        except Exception:  # noqa: BLE001 - counting must never stop a warning from being shown
            pass
        return self._showwarning(message, category, filename, lineno, file, line)

    def start(self):
        """Empty the log folder, open the log with a line naming the run, and begin copying."""
        shutil.rmtree(self.folder, ignore_errors=True)
        self.keep(f"run log: {self.label}, started {_now_utc()}\n")
        self._console = (sys.stdout, sys.stderr)
        self._copied = (CopiedStream(sys.stdout, self), CopiedStream(sys.stderr, self))
        sys.stdout, sys.stderr = self._copied
        self._showwarning = warnings.showwarning
        warnings.showwarning = self._count_warning
        setattr(sys, ACTIVE_ATTRIBUTE, self)

    def warning_rows(self):
        rows = [dict(zip(WARNING_COLUMNS, (count, category, file, line, message, first_shown)))
                for (category, file, line, message), (count, first_shown) in self.warning_counts.items()]
        return sorted(rows, key=lambda row: -row["count"])

    def save(self):
        """Copy the log so far to the log folder. Returns the paths written, or None when the
        log could not be saved (one line says why, on the console)."""
        try:
            if self.failure is not None:
                raise OSError(f"the log stopped being kept ({self.failure})")
            self._local_file.flush()
            os.makedirs(self.folder, exist_ok=True)
            log_path = os.path.join(self.folder, LOG_FILE)
            shutil.copyfile(self._local_path, log_path)
            warnings_path = os.path.join(self.folder, WARNINGS_FILE)
            with tempfile.TemporaryDirectory() as scratch:
                local_csv = os.path.join(scratch, WARNINGS_FILE)
                with open(local_csv, "w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=WARNING_COLUMNS)
                    writer.writeheader()
                    writer.writerows(self.warning_rows())
                shutil.copyfile(local_csv, warnings_path)
            return [log_path, warnings_path]
        except Exception as error:  # noqa: BLE001 - the log must never stop a run
            console = self._console[1] if self._console else sys.__stderr__
            console.write(f"[run log] not saved: {type(error).__name__}: {error}\n")
            return None

    def stop(self):
        """Stop copying, put the console and the warnings back as they were, and save the log."""
        if getattr(sys, ACTIVE_ATTRIBUTE, None) is self:
            delattr(sys, ACTIVE_ATTRIBUTE)
        if self._showwarning is not None and warnings.showwarning == self._count_warning:
            warnings.showwarning = self._showwarning
        # a stream is put back only when it is still the copy: code that replaced it since owns it
        if self._copied is not None:
            if sys.stdout is self._copied[0]:
                sys.stdout = self._console[0]
            if sys.stderr is self._copied[1]:
                sys.stderr = self._console[1]
        self.keep(f"run log: {self.label}, ended {_now_utc()}\n")
        written = self.save()
        with contextlib.suppress(Exception):
            self._local_file.close()
            os.remove(self._local_path)
        return written


def active():
    """The recording in progress, or None."""
    return getattr(sys, ACTIVE_ATTRIBUTE, None)


def save_active():
    """Save the log of the recording in progress, when there is one (the packager calls this
    before it gathers the results). Returns the paths written or None."""
    log = active()
    return log.save() if log is not None else None


@contextlib.contextmanager
def recording(fda_root, label):
    """Keep the console text and the warnings of everything run inside. Yields the RunLog, or
    None when RECORD_RUN_LOG is off or a recording is already in progress (the outer one keeps
    everything). An exception passes through, with its traceback added to the log first."""
    if not RECORD_RUN_LOG or active() is not None:
        yield None
        return
    try:
        log = RunLog(fda_root, label)
        log.start()
    except Exception as error:  # noqa: BLE001 - the log must never stop a run
        sys.__stderr__.write(f"[run log] not started: {type(error).__name__}: {error}\n")
        yield None
        return
    try:
        yield log
    except BaseException:
        log.keep(traceback.format_exc())
        raise
    finally:
        written = log.stop()
        if written:
            print(f"[run log] saved: {os.path.join(LOG_FOLDER, LOG_FILE)} and {WARNINGS_FILE} "
                  f"({len(log.warning_counts)} distinct warning(s))")
