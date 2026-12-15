"""Local test of production_runs/run_reuse.py: a build runs again only when something it depends on changed. No Spark.

Checked, on small invented projects written to a temp folder and a stand-in Spark session that
only notes the statements it is sent and keeps a version number per table:
  - the tables a statement writes and reads: literals and comments removed first, named
    subqueries and temporary views not taken for tables, FROM inside an expression not taken
    for a query, a dotted name that is not catalog.schema.table reported as not followed
  - the code parts of a call: a comment, a blank line, or a docstring changes nothing; a
    constant the code names changes its own part only; a constant it does not name is not a
    part; a function body, a default argument, a module-level statement, and a module imported
    inside a function are each seen; a container filled at run time is not read for its contents
  - the parts of every staging run() and every analysis of this project can be read, and are
    the same in two processes started with different hash seeds
  - the decision: each reason a build runs, and the one case it is kept
  - a call: the first run builds and records, the second keeps and does not call the function;
    a changed constant, a new version of a table read, a table or file written since, a changed
    file read, each build again; a rebuilt table rebuilds what reads it and nothing else
  - a build that cannot be watched in full is recorded as not reusable: an unwatched part of
    the Spark session, a two-part table name, a table with no readable history, nothing written
  - a failed build leaves no record; a forced run builds everything and records it; with reuse
    off nothing is read or recorded
  - a staging file's run() is called through the record under every name a module holds it by,
    a call made inside a build is part of that build, and the functions are put back afterwards
  - a project file loaded while a build runs is recorded as a file it read
  - the driver's timing: a step is marked kept only when every build since the mark was kept
  - the staging driver itself, every step, on the stand-in session: every statement its
    staging files send can be followed, no table is written by two different calls, and a
    second run keeps every build the first could record (the builds that compute in pandas
    stop on the stand-in and are the only ones not recorded as reusable)
  - the analyses driver: a second run keeps every analysis, says so in the manifest with the
    run that built it, and records the step's time as kept; a new version of one table runs
    the one analysis that reads it

The two tests that start a second Python process or run the whole staging driver are local
checks and are skipped on Databricks.

Every table name, constant, and value is invented.
"""

import importlib
import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile

_WROTE_BYTECODE = sys.dont_write_bytecode
sys.dont_write_bytecode = True      # the invented projects are edited within one second of being loaded

_here = os.path.dirname(os.path.abspath(__file__))
_FDA_ROOT = os.path.normpath(os.path.join(_here, "..", ".."))
sys.path.insert(0, os.path.join(_FDA_ROOT, "production_runs"))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import raises, run_tests, skip  # noqa: E402
import run_reuse  # noqa: E402

_PROJECTS = 0


class Project:
    """An invented project in a temp folder. In a source text `@` stands for a number that
    makes each project's module names its own."""

    def __init__(self, **sources):
        global _PROJECTS
        _PROJECTS += 1
        self.tag = f"_{_PROJECTS}"
        self.root = tempfile.mkdtemp()
        sys.path.insert(0, self.root)
        self.modules = {}
        for name, source in sources.items():
            self.write(name, source)

    def path(self, name):
        return os.path.join(self.root, f"{name}{self.tag}.py")

    def write(self, name, source):
        with open(self.path(name), "w") as handle:
            handle.write(source.replace("@", self.tag))
        importlib.invalidate_caches()
        if f"{name}{self.tag}" in sys.modules:      # loaded by the test or by another file of the project
            self.modules[name] = importlib.reload(sys.modules[f"{name}{self.tag}"])

    def load(self, name):
        if name not in self.modules:
            self.modules[name] = importlib.import_module(f"{name}{self.tag}")
        return self.modules[name]

    def parts(self, name, function="run", arguments=None):
        reader = run_reuse.CodeReader(self.root)
        return reader.parts_of(getattr(self.load(name), function), arguments if arguments is not None else [[], {}])

    def part(self, parts, name, item):
        return parts[f"{name}{self.tag}.py:{item}"]


class StandInFrame:
    """What the stand-in session returns. It stands for any frame, row, column, or value:
    every use of it gives another one, and saving it as a table is noted."""

    def __init__(self, spark):
        self._spark = spark

    @property
    def write(self):
        return StandInWriter(self._spark)

    @property
    def columns(self):
        return []

    def count(self):
        return 0

    def createOrReplaceTempView(self, name):  # noqa: N802  (the Spark name)
        return None

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return self

    def __call__(self, *arguments, **keywords):
        return self

    def __getitem__(self, key):
        return self

    def __setitem__(self, key, value):
        pass

    def __iter__(self):
        return iter(())

    def __len__(self):
        return 0

    def __bool__(self):
        return False

    def __format__(self, specification):
        return "0"

    def __int__(self):
        return 0

    def __float__(self):
        return 0.0

    def __contains__(self, item):
        return True

    def _itself(self, *others):
        return self

    __add__ = __radd__ = __sub__ = __rsub__ = __mul__ = __rmul__ = __truediv__ = __and__ = __or__ = __invert__ = _itself

    def __lt__(self, other):
        return False

    __gt__ = __le__ = __ge__ = __lt__

    def __eq__(self, other):
        return False

    def __hash__(self):
        return 0


class StandInWriter:
    def __init__(self, spark):
        self._spark = spark

    def mode(self, mode):
        return self

    def option(self, name, value):
        return self

    def saveAsTable(self, name):  # noqa: N802  (the Spark name)
        self._spark.wrote(name)


class StandInSpark:
    """Notes each statement, and keeps one version number per table: a table written is at a new version."""

    version = "stand-in"

    def __init__(self, tables=()):
        self.versions = {table: 1 for table in tables}
        self.contents = {}        # table -> the fingerprint stand_in_content gives for it
        self.statements = []
        self.catalog = self
        self.read = self          # spark.read, an unwatched part of the session

    def wrote(self, table):
        self.versions[table] = self.versions.get(table, 0) + 1

    def sql(self, text):
        self.statements.append(text)
        for table in run_reuse.tables_of_statement(text)[0]:
            self.wrote(table)
        return StandInFrame(self)

    def table(self, name):
        return StandInFrame(self)

    def tableExists(self, name):  # noqa: N802  (the Spark name)
        return name in self.versions

    def createDataFrame(self, rows, schema=None):  # noqa: N802
        return StandInFrame(self)

    # spark.udf, for the staging files that register a function
    @property
    def udf(self):
        return StandInFrame(self)


def stand_in_version(spark, table):
    if table in spark.versions:
        return spark.versions[table], None
    return None, f"the history of {table} cannot be read"


def stand_in_content(spark, table):
    if table in spark.contents:
        return spark.contents[table], None
    return None, f"the content of {table} cannot be read"


def a_run(project, spark, record, **switches):
    """One run's Reuse on a project, as a driver makes it: its own reader of the code."""
    lines = []
    reuse = run_reuse.Reuse(spark, project.root, record, stand_in_version, "a test run", emit=lines.append,
                            content_of=stand_in_content, **switches)
    reuse.lines = lines
    return reuse


def built(reuse):
    return [outcome["built"] for outcome in reuse.outcomes]


# ---------------------------------------------------------------------------
# The tables of a statement
# ---------------------------------------------------------------------------

def test_the_tables_a_statement_writes_and_reads():
    written, read, not_followed = run_reuse.tables_of_statement("""
    --begin-sql
    CREATE OR REPLACE TABLE dev.invented.days AS
    WITH doses AS (
        SELECT * FROM dev.invented.doses d   -- not dev.invented.in_a_comment
        WHERE d.kind IS DISTINCT FROM 'dev.invented.in_a_literal' AND d.note <> '--' AND EXTRACT(HOUR FROM d.time) > 2
    )
    SELECT doses.*, dev.invented.users.age, u.payload.com.loopkit AS origin
    FROM doses JOIN `dev`.`invented`.`users` u ON u.id = doses.id
    LEFT JOIN prod.default.device_data raw ON raw.id = doses.id
    LEFT JOIN a_temporary_view v ON v.id = doses.id
    /* FROM dev.invented.in_a_block_comment */
    """)
    assert written == {"dev.invented.days"}, written
    assert read == {"dev.invented.doses", "dev.invented.users", "prod.default.device_data"}, read
    assert not_followed == set(), not_followed


def test_other_writes_and_names_that_cannot_be_followed():
    tables = run_reuse.tables_of_statement
    assert tables("CREATE OR REPLACE TEMP VIEW recent AS SELECT * FROM dev.a.b") == (set(), {"dev.a.b"}, set())
    assert tables("INSERT INTO dev.a.log SELECT * FROM dev.a.b")[:2] == ({"dev.a.log"}, {"dev.a.b"})
    assert tables("DROP TABLE IF EXISTS dev.a.old")[0] == {"dev.a.old"}
    # a view dropped by a name with no dot is a temporary view of the build
    assert tables("DROP VIEW IF EXISTS recent") == (set(), set(), set())
    assert tables("DROP VIEW IF EXISTS dev.a.a_view")[0] == {"dev.a.a_view"}
    assert tables("ALTER TABLE dev.a.b SET TBLPROPERTIES ('k' = 'v')")[0] == {"dev.a.b"}
    # a table read and written by one statement is written
    assert tables("INSERT OVERWRITE dev.a.b SELECT * FROM dev.a.b WHERE keep")[:2] == ({"dev.a.b"}, set())
    # a two-part name, and a catalog that is not known, cannot be followed
    assert tables("SELECT * FROM invented.days")[2] == {"invented.days"}
    assert tables("SELECT * FROM other.invented.days JOIN dev.a.b USING (id)")[1:] == ({"dev.a.b"}, {"other.invented.days"})
    assert tables("CREATE TABLE days AS SELECT 1")[2] == {"days"}
    # FROM inside an expression is not a query's FROM
    assert tables("SELECT TRIM(BOTH FROM t.name), SUBSTRING(t.name FROM 2) FROM dev.a.b t")[2] == set()


# ---------------------------------------------------------------------------
# The code parts of a call
# ---------------------------------------------------------------------------

CONSTANTS = '''
THRESHOLD = 70
UNUSED = "first"
LABELS = {"low": 1, "high": 2}


def window_sql(days):
    return f"SELECT {days} AS days, {THRESHOLD} AS threshold"
'''

STAGING = '''
"""An invented staging file."""
import os
import constants@
from constants@ import LABELS

OUTPUT_TABLE = "dev.invented.days"
_PULLS = {}


def helper(value):
    # a comment
    return value + 1


def run(spark, output_table=OUTPUT_TABLE, days=14):
    """Build the table."""
    _PULLS["latest"] = object()
    spark.sql(f"CREATE OR REPLACE TABLE {output_table} AS {constants@.window_sql(days)} -- {sorted(LABELS)} {helper(1)}")
'''


def test_comments_blank_lines_and_docstrings_change_nothing():
    project = Project(constants=CONSTANTS, staging=STAGING)
    before = project.parts("staging")
    project.write("staging", STAGING.replace("# a comment", "# another comment, and a blank line\n")
                  .replace('"""Build the table."""', '"""Build the table, described at more length."""')
                  .replace('"""An invented staging file."""', '"""A different description."""'))
    project.write("constants", CONSTANTS.replace("THRESHOLD = 70", "THRESHOLD = 70   # a note"))
    assert project.parts("staging") == before
    names = {name.split(":", 1)[-1] for name in before}
    assert names >= {"run", "helper", "LABELS", "window_sql", "THRESHOLD", "_PULLS",
                     run_reuse.ARGUMENTS_PART, run_reuse.MODULE_LEVEL_PART}, names
    assert "UNUSED" not in names and "os" not in names, names


def test_each_change_is_seen_in_its_own_part():
    project = Project(constants=CONSTANTS, staging=STAGING)
    before = project.parts("staging")

    def changed_after(name, old, new, sources={"constants": CONSTANTS, "staging": STAGING}):  # noqa: B006
        project.write(name, sources[name].replace(old, new))
        after = project.parts("staging")
        project.write(name, sources[name])
        return {part.split(":", 1)[-1] for part in run_reuse.changed_parts(before, after)}

    assert changed_after("constants", "THRESHOLD = 70", "THRESHOLD = 54") == {"THRESHOLD"}
    assert changed_after("constants", '"high": 2', '"high": 3') == {"LABELS"}
    assert changed_after("constants", 'UNUSED = "first"', 'UNUSED = "second"\nNEW = 1') == set()
    assert changed_after("constants", "AS threshold", "AS limit") == {"window_sql"}
    assert changed_after("staging", "return value + 1", "return value + 2") == {"helper"}
    assert changed_after("staging", "days=14", "days=10") == {"run"}
    # a constant used only as a default argument is part of the function, by its value
    assert changed_after("staging", '"dev.invented.days"', '"dev.invented.days_2"') == {"run"}
    # a statement at module level that is neither a definition nor a plain assignment
    assert changed_after("staging", "_PULLS = {}", "_PULLS = {}\nos.environ.setdefault('INVENTED', '1')") == {
        run_reuse.MODULE_LEVEL_PART}
    # a new function nothing calls
    assert changed_after("staging", "def helper(value):", "def other():\n    return 0\n\n\ndef helper(value):") == set()
    assert project.parts("staging") == before
    # the arguments of the call
    assert run_reuse.changed_parts(before, project.parts("staging", arguments=[[], {"days": 10}])) == [run_reuse.ARGUMENTS_PART]


def test_a_container_filled_at_run_time_is_not_read_for_its_contents():
    project = Project(constants=CONSTANTS, staging=STAGING)
    before = project.parts("staging")
    assert project.part(before, "staging", "_PULLS") == run_reuse.RUN_TIME_CONTAINER
    project.load("staging").run(StandInSpark())      # fills _PULLS with an object that has no stable text
    assert project.parts("staging") == before


IMPORTS_INSIDE = '''
def run(spark):
    from constants@ import window_sql
    spark.sql("CREATE OR REPLACE TABLE dev.invented.late AS " + window_sql(3))
'''


def test_a_module_imported_inside_a_function_is_read():
    project = Project(constants=CONSTANTS, late=IMPORTS_INSIDE)
    before = project.parts("late")
    assert {name.split(":", 1)[-1] for name in before} >= {"window_sql", "THRESHOLD"}, sorted(before)
    project.write("constants", CONSTANTS.replace("THRESHOLD = 70", "THRESHOLD = 54"))
    assert [part.split(":", 1)[-1] for part in run_reuse.changed_parts(before, project.parts("late"))] == ["THRESHOLD"]
    missing = Project(late="def run(spark):\n    import a_module_that_is_nowhere\n")
    raises(ValueError, "cannot be found before the build", lambda: missing.parts("late"))


CLASSES_AND_LAMBDAS = '''
import re

PATTERN = re.compile(r"^[a-z]+$")
ORDER = frozenset({"b", "a", "c"})
PICK = lambda row: row["value"] * 2


class Check:
    LIMIT = 5

    def passes(self, value):
        return value < self.LIMIT


CHECK = Check()


def run(spark):
    return PATTERN, ORDER, PICK, CHECK.passes(3)
'''


def test_classes_lambdas_and_other_constants_are_read():
    project = Project(shapes=CLASSES_AND_LAMBDAS)
    before = project.parts("shapes")
    names = {name.split(":", 1)[-1].split("#")[0] for name in before}
    assert names >= {"PATTERN", "ORDER", "<lambda>", "Check", "Check.passes", "CHECK"}, names

    def changed(old, new):
        project.write("shapes", CLASSES_AND_LAMBDAS.replace(old, new))
        after = project.parts("shapes")
        project.write("shapes", CLASSES_AND_LAMBDAS)
        return {part.split(":", 1)[-1].split("#")[0] for part in run_reuse.changed_parts(before, after)}

    assert changed("^[a-z]+$", "^[a-z0-9]+$") == {"PATTERN"}
    assert changed('{"b", "a", "c"}', '{"b", "a", "d"}') == {"ORDER"}
    assert changed("* 2", "* 3") >= {"<lambda>"}
    assert changed("LIMIT = 5", "LIMIT = 6") >= {"Check"}
    assert changed("value < self.LIMIT", "value <= self.LIMIT") >= {"Check.passes"}


def test_a_function_outside_the_project_is_refused():
    project = Project(staging=STAGING.replace("import constants@\nfrom constants@ import LABELS", "LABELS = {}")
                      .replace("constants@.window_sql(days)", "days"))
    reader = run_reuse.CodeReader(project.root)
    raises(ValueError, "not a function of this project", lambda: reader.parts_of(os.path.join, [[], {}]))


# The two whole-project checks below are local: on Databricks the suite runs inside the notebook's process.
ON_DATABRICKS = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))

_READ_ALL_PARTS = '''
import json, os, sys, types
root = sys.argv[1]
sys.path.insert(0, os.path.join(root, "production_runs"))
import run_reuse
import run_production_staging as staging
import run_production_analyses as analyses
reader = run_reuse.CodeReader(root)
parts = {}
for build in staging.staging_builds():
    parts["staging " + build.__module__] = reader.parts_of(build, [[], {}])
listed = (analyses.TRANSITION_ANALYSES + [(name, file) for name, file, _ in analyses.TRANSITION_SENSITIVITY_ANALYSES]
          + [analyses.DURABILITY_ANALYSIS, analyses.STABLE_ANALYSIS] + analyses.INTERACTIVE_REVIEW_ANALYSES
          + analyses.NMA_ANALYSES + analyses.RFAI_ANALYSES + analyses.EXERCISE_ANALYSES)
for name, file in listed:
    module = analyses.load_analysis(file)
    parts["analysis " + name] = reader.parts_of(getattr(module, "run_in_databricks", None) or module.main, [[], {}])
print("PARTS" + json.dumps(parts, sort_keys=True))
'''


def test_every_staging_file_and_analysis_reads_the_same_in_two_processes():
    if ON_DATABRICKS:
        skip("a second Python process is a local check")
    readings = []
    for seed in ("1", "4242"):
        environment = dict(os.environ, PYTHONHASHSEED=seed, PYTHONDONTWRITEBYTECODE="1")
        done = subprocess.run([sys.executable, "-c", _READ_ALL_PARTS, _FDA_ROOT], capture_output=True, text=True, env=environment)
        assert done.returncode == 0, done.stderr[-2000:]
        readings.append(json.loads(done.stdout.split("PARTS", 1)[1]))
    first, second = readings
    assert first == second, [unit for unit in first if first[unit] != second.get(unit)]
    assert sum(unit.startswith("staging ") for unit in first) >= 40 and sum(unit.startswith("analysis ") for unit in first) >= 20
    # a constant of cohort_constants.py is a part only of the builds whose code names it: the
    # builds differ in which of its constants they hold, and no constant is held by every build
    constants_of = {unit: frozenset(part for part in parts if "cohort_constants.py:" in part and "<" not in part)
                    for unit, parts in first.items()}
    assert len(set(constants_of.values())) > 20, len(set(constants_of.values()))
    assert not frozenset.intersection(*constants_of.values())


# ---------------------------------------------------------------------------
# The decision
# ---------------------------------------------------------------------------

def _recorded(**changes):
    row = {"parts": json.dumps({"a.py:run": "h1", "a.py:LIMIT": "h2"}),
           "inputs": json.dumps({"tables": {"dev.a.in": 3}, "files": {"outputs/in.csv": "f1"}}),
           "outputs": json.dumps({"tables": {"dev.a.out": 8}, "files": {"outputs/out.csv": "f2"}}),
           "built_at_utc": "2026-01-01T00:00:00+00:00", "run": "an earlier run", "not_reusable": ""}
    row.update(changes)
    return row


def _decide(recorded=None, parts=None, versions=None, missing=(), hashes=None, force=False):
    recorded = _recorded() if recorded is None else recorded
    parts = {"a.py:run": "h1", "a.py:LIMIT": "h2"} if parts is None else parts
    versions = {"dev.a.in": 3, "dev.a.out": 8, **(versions or {})}
    hashes = {"outputs/in.csv": "f1", "outputs/out.csv": "f2", **(hashes or {})}

    def version(table):
        return (versions[table], None) if versions[table] is not None else (None, f"the history of {table} cannot be read")

    return run_reuse.decide(recorded, parts, version, lambda table: table not in missing, hashes.get, force=force)


def test_the_decision_keeps_only_an_unchanged_build_and_says_why_it_builds():
    kept, reason = _decide()
    assert kept is False and "an earlier run" in reason and "2 input(s)" in reason, reason
    for expected, arguments in (
        ("forced", {"force": True}),
        ("no earlier build", {"recorded": False}),
        ("cannot be reused: it uses spark.read", {"recorded": _recorded(not_reusable="it uses spark.read")}),
        ("changed since the earlier build: a.py:LIMIT", {"parts": {"a.py:run": "h1", "a.py:LIMIT": "other"}}),
        ("changed since the earlier build: a.py:NEW", {"parts": {"a.py:run": "h1", "a.py:LIMIT": "h2", "a.py:NEW": "h"}}),
        ("dev.a.in is at version 4, and the earlier build read version 3", {"versions": {"dev.a.in": 4}}),
        ("the history of dev.a.in cannot be read", {"versions": {"dev.a.in": None}}),
        ("outputs/in.csv, which the earlier build read, has changed", {"hashes": {"outputs/in.csv": "other"}}),
        ("dev.a.out, which the earlier build wrote, does not exist", {"missing": ("dev.a.out",)}),
        ("dev.a.out was written after the earlier build", {"versions": {"dev.a.out": 9}}),
        ("outputs/out.csv, which the earlier build wrote, has changed or is gone", {"hashes": {"outputs/out.csv": None}}),
    ):
        if arguments.get("recorded") is False:
            build, reason = run_reuse.decide(None, {}, None, None, None)
        else:
            build, reason = _decide(**arguments)
        assert build is True and expected in reason, (expected, reason)
    many = {f"a.py:C{index}": "h" for index in range(9)}
    assert "and 4 more" in _decide(parts={"a.py:run": "h1", "a.py:LIMIT": "h2", **many})[1]


# ---------------------------------------------------------------------------
# A call, and a chain of calls
# ---------------------------------------------------------------------------

CHAIN_CONSTANTS = '''
FIRST_LIMIT = 1
SECOND_LIMIT = 2
'''

CHAIN = '''
import os
import chain_constants@ as constants

CALLS = []
HERE = os.path.dirname(os.path.abspath(__file__))


def first(spark):
    CALLS.append("first")
    spark.sql(f"CREATE OR REPLACE TABLE dev.invented.first AS SELECT * FROM dev.invented.source WHERE x > {constants.FIRST_LIMIT}")


def second(spark, suffix=""):
    CALLS.append("second" + suffix)
    spark.table("dev.invented.first").where(f"x > {constants.SECOND_LIMIT}").write.mode("overwrite").saveAsTable(
        "dev.invented.second" + suffix)


def report(spark):
    CALLS.append("report")
    rows = spark.table("dev.invented.second").collect()
    os.makedirs(os.path.join(HERE, "outputs"), exist_ok=True)
    with open(os.path.join(HERE, "outputs", "report.csv"), "w") as handle:
        handle.write("a,b\\n1,2\\n")


def reader_of_the_report(spark):
    CALLS.append("reader")
    with open(os.path.join(HERE, "outputs", "report.csv")) as handle:
        text = handle.read()
    with open(os.path.join(HERE, "outputs", "second_report.csv"), "w") as handle:
        handle.write(text)
'''

# The stand-in frame's writer is watched like pyspark's own.
_WRITER_CLASSES = run_reuse._table_writer_classes
run_reuse._table_writer_classes = lambda: _WRITER_CLASSES() + [StandInWriter]


def _chain():
    project = Project(chain_constants=CHAIN_CONSTANTS, chain=CHAIN)
    return project, StandInSpark(tables=["dev.invented.source"]), run_reuse.MemoryRecord()


def _run_chain(project, spark, record, **switches):
    module = project.load("chain")
    del module.CALLS[:]
    reuse = a_run(project, spark, record, **switches)
    for function in (module.first, module.second, module.report, module.reader_of_the_report):
        reuse.call(function, spark)
    return reuse, list(module.CALLS)


def test_the_first_run_builds_and_records_and_the_second_keeps():
    project, spark, record = _chain()
    reuse, calls = _run_chain(project, spark, record)
    assert calls == ["first", "second", "report", "reader"] and built(reuse) == [True] * 4
    assert all("no earlier build" in outcome["reason"] for outcome in reuse.outcomes)
    rows = {unit.split(":")[1]: row for unit, row in record.rows.items()}
    assert set(rows) == {"first()", "second()", "report()", "reader_of_the_report()"}, set(rows)
    assert all(row["not_reusable"] == "" for row in rows.values()), [row["not_reusable"] for row in rows.values()]
    assert json.loads(rows["first()"]["inputs"])["tables"] == {"dev.invented.source": 1}
    assert json.loads(rows["first()"]["outputs"])["tables"] == {"dev.invented.first": 1}
    # the table saved from a frame is seen, with the table the frame was read from
    assert json.loads(rows["second()"]["inputs"])["tables"] == {"dev.invented.first": 1}
    assert json.loads(rows["second()"]["outputs"])["tables"] == {"dev.invented.second": 1}
    # the files of the project a build writes and reads
    assert list(json.loads(rows["report()"]["outputs"])["files"]) == ["outputs/report.csv"]
    assert list(json.loads(rows["reader_of_the_report()"]["inputs"])["files"]) == ["outputs/report.csv"]
    assert list(json.loads(rows["reader_of_the_report()"]["outputs"])["files"]) == ["outputs/second_report.csv"]

    statements = len(spark.statements)
    reuse, calls = _run_chain(project, spark, record)
    assert calls == [] and built(reuse) == [False] * 4 and len(spark.statements) == statements
    assert all("a test run" in outcome["reason"] for outcome in reuse.outcomes)
    assert any("kept:" in line for line in reuse.lines)


def test_a_change_rebuilds_what_depends_on_it_and_nothing_else():
    project, spark, record = _chain()
    _run_chain(project, spark, record)
    # a constant only the second build names: the first is kept; the report reads the second's table
    project.write("chain_constants", CHAIN_CONSTANTS.replace("SECOND_LIMIT = 2", "SECOND_LIMIT = 3"))
    reuse, calls = _run_chain(project, spark, record)
    assert calls == ["second", "report"], calls
    assert "SECOND_LIMIT" in reuse.outcomes[1]["reason"] and "dev.invented.second is at version 2" in reuse.outcomes[2]["reason"]
    # the report wrote the same bytes, so the build that reads the file is kept
    assert reuse.outcomes[3]["built"] is False
    # a new version of the source table: everything downstream, in order
    spark.wrote("dev.invented.source")
    reuse, calls = _run_chain(project, spark, record)
    assert calls == ["first", "second", "report"] and "dev.invented.source is at version 2" in reuse.outcomes[0]["reason"]
    assert _run_chain(project, spark, record)[1] == []


def test_a_table_or_file_written_since_is_built_again():
    project, spark, record = _chain()
    _run_chain(project, spark, record)
    spark.wrote("dev.invented.first")                 # someone ran the staging file by hand
    reuse, calls = _run_chain(project, spark, record)
    assert calls[0] == "first" and "was written after the earlier build" in reuse.outcomes[0]["reason"]
    _run_chain(project, spark, record)
    with open(os.path.join(project.root, "outputs", "report.csv"), "a") as handle:
        handle.write("3,4\n")
    # the build that only reads the edited file, decided before its writer puts it right
    module = project.load("chain")
    reuse = a_run(project, spark, record)
    reuse.call(module.reader_of_the_report, spark)
    assert built(reuse) == [True] and "which the earlier build read, has changed" in reuse.outcomes[0]["reason"]
    # in a whole run the writer runs first and writes the bytes on record again, so the reader runs once more
    reuse, calls = _run_chain(project, spark, record)
    assert calls == ["report", "reader"], calls
    assert "which the earlier build wrote, has changed" in reuse.outcomes[2]["reason"]
    assert _run_chain(project, spark, record)[1] == []
    os.remove(os.path.join(project.root, "outputs", "second_report.csv"))
    assert _run_chain(project, spark, record)[1] == ["reader"]
    del spark.versions["dev.invented.second"]
    reuse, calls = _run_chain(project, spark, record)
    assert calls == ["second", "report"] and "does not exist" in reuse.outcomes[1]["reason"]


def test_the_arguments_of_a_call_make_it_its_own_build():
    project, spark, record = _chain()
    module = project.load("chain")
    reuse = a_run(project, spark, record)
    reuse.call(module.first, spark)
    reuse.call(module.second, spark)
    reuse.call(module.second, spark, suffix="_box070")
    assert module.CALLS == ["first", "second", "second_box070"]
    assert {unit.split(":")[1] for unit in record.rows} == {"first()", "second()", "second(suffix='_box070')"}
    reuse = a_run(project, spark, record)
    reuse.call(module.second, spark, suffix="_box070")
    reuse.call(module.second, spark, suffix="_box090")
    assert built(reuse) == [False, True]


NOT_WATCHABLE = '''
def unwatched_session(spark):
    spark.read.table("dev.invented.source")
    spark.sql("CREATE OR REPLACE TABLE dev.invented.a AS SELECT 1")


def two_part_name(spark):
    spark.sql("CREATE OR REPLACE TABLE dev.invented.b AS SELECT * FROM invented.source")


def no_history(spark):
    spark.sql("CREATE OR REPLACE TABLE dev.invented.c AS SELECT * FROM dev.invented.a_view")


def writes_nothing(spark):
    spark.sql("SELECT * FROM dev.invented.source")


def reads_what_it_writes(spark):
    spark.table("dev.invented.source").count()
    spark.sql("INSERT INTO dev.invented.source SELECT 1")


def fails(spark):
    spark.sql("CREATE OR REPLACE TABLE dev.invented.d AS SELECT 1")
    raise RuntimeError("the build failed")
'''


def test_a_build_that_cannot_be_watched_in_full_is_not_reused():
    project = Project(odd=NOT_WATCHABLE)
    spark, record = StandInSpark(tables=["dev.invented.source"]), run_reuse.MemoryRecord()
    module = project.load("odd")
    expected = {"unwatched_session": "spark.read, which is not watched",
                "two_part_name": "invented.source, which is not a catalog.schema.table name",
                "no_history": "the history of dev.invented.a_view cannot be read",
                "writes_nothing": "it wrote no table and no file",
                "reads_what_it_writes": "it reads dev.invented.source and then writes it"}
    for run_number in (1, 2):
        reuse = a_run(project, spark, record)
        for name in expected:
            reuse.call(getattr(module, name), spark)
        assert built(reuse) == [True] * len(expected), (run_number, built(reuse))
    for name, why in expected.items():
        row = record.rows[f"odd{project.tag}.py:{name}()"]
        assert why in row["not_reusable"], (name, row["not_reusable"])
        assert any(why in outcome["reason"] for outcome in reuse.outcomes), name


# ---------------------------------------------------------------------------
# A build that cannot be kept, and the builds that read its table
# ---------------------------------------------------------------------------

NEVER_KEPT = '''
import os

CALLS = []
HERE = os.path.dirname(os.path.abspath(__file__))


def diagnosis(spark):
    CALLS.append("diagnosis")
    spark.sql("CREATE OR REPLACE TABLE dev.invented.diagnosis AS SELECT * FROM dev.invented.a_view")


def cohort(spark):
    CALLS.append("cohort")
    spark.sql("CREATE OR REPLACE TABLE dev.invented.cohort AS SELECT * FROM dev.invented.diagnosis")


def analysis(spark):
    CALLS.append("analysis")
    spark.table("dev.invented.cohort").collect()
    os.makedirs(os.path.join(HERE, "outputs"), exist_ok=True)
    with open(os.path.join(HERE, "outputs", "table.csv"), "w") as handle:
        handle.write("a\\n1\\n")
'''
DIAGNOSIS = "dev.invented.diagnosis"


def _run_never_kept(project, spark, record):
    module = project.load("never_kept")
    del module.CALLS[:]
    reuse = a_run(project, spark, record)
    for function in (module.diagnosis, module.cohort, module.analysis):
        reuse.call(function, spark)
    return reuse, list(module.CALLS)


def test_a_build_that_cannot_be_kept_does_not_disturb_its_readers_when_its_content_is_unchanged():
    project = Project(never_kept=NEVER_KEPT)
    spark, record = StandInSpark(), run_reuse.MemoryRecord()
    spark.contents[DIAGNOSIS] = "the same rows"
    reuse, calls = _run_never_kept(project, spark, record)
    assert calls == ["diagnosis", "cohort", "analysis"], calls
    row = record.rows[f"never_kept{project.tag}.py:diagnosis()"]
    assert "the history of dev.invented.a_view cannot be read" in row["not_reusable"]
    assert json.loads(row["outputs"])["content"] == {DIAGNOSIS: {"fingerprint": "the same rows", "since": 1}}
    # a build that can be kept takes no fingerprint
    assert "content" not in json.loads(record.rows[f"never_kept{project.tag}.py:cohort()"]["outputs"])

    # the table is rebuilt at a new version with the same content, run after run: its readers are kept
    for version in (2, 3):
        reuse, calls = _run_never_kept(project, spark, record)
        assert calls == ["diagnosis"] and spark.versions[DIAGNOSIS] == version, (calls, spark.versions)
        assert built(reuse) == [True, False, False]
        assert f"{DIAGNOSIS} was rebuilt with the same content (read at version 1, now at {version})" in reuse.outcomes[1]["reason"]
        assert any(f"{DIAGNOSIS} holds the same content as since version 1" in line for line in reuse.lines), reuse.lines
        assert json.loads(record.rows[f"never_kept{project.tag}.py:diagnosis()"]["outputs"])["content"][DIAGNOSIS]["since"] == 1

    # new content: every build below it runs, and the next run keeps them again
    spark.contents[DIAGNOSIS] = "other rows"
    reuse, calls = _run_never_kept(project, spark, record)
    assert calls == ["diagnosis", "cohort", "analysis"], calls
    assert f"{DIAGNOSIS} is at version 4, and the earlier build read version 1" in reuse.outcomes[1]["reason"]
    assert any(f"{DIAGNOSIS} holds new content" in line for line in reuse.lines)
    assert _run_never_kept(project, spark, record)[1] == ["diagnosis"]

    # the table written by something else since its build: the content on record no longer vouches for it
    spark.wrote(DIAGNOSIS)
    reuse, calls = _run_never_kept(project, spark, record)
    assert calls == ["diagnosis", "cohort", "analysis"], calls
    assert _run_never_kept(project, spark, record)[1] == ["diagnosis"]

    # no fingerprint can be taken: as before this rule, the readers are built on every run
    del spark.contents[DIAGNOSIS]
    for _ in (1, 2):
        assert _run_never_kept(project, spark, record)[1] == ["diagnosis", "cohort", "analysis"]
    assert json.loads(record.rows[f"never_kept{project.tag}.py:diagnosis()"]["outputs"])["content"] == {}


def test_the_decision_keeps_a_reader_only_within_the_versions_of_the_same_content():
    for content, kept in (((4, 3), True),       # the table holds at 4 what it has held since 3, read at 3
                          ((4, 2), True),       # the same content since before the read
                          ((4, 4), False),      # new content at 4
                          ((5, 3), False),      # the record is of another version than the table is at
                          (None, False)):       # no fingerprint on record
        build, reason = run_reuse.decide(_recorded(), {"a.py:run": "h1", "a.py:LIMIT": "h2"},
                                         lambda table: ({"dev.a.in": 4, "dev.a.out": 8}[table], None), lambda table: True,
                                         {"outputs/in.csv": "f1", "outputs/out.csv": "f2"}.get,
                                         same_content_since=lambda table: content if table == "dev.a.in" else None)
        assert build is not kept, (content, reason)
        if kept:
            assert "dev.a.in was rebuilt with the same content (read at version 3, now at 4)" in reason, reason
        else:
            assert "dev.a.in is at version 4, and the earlier build read version 3" in reason, reason


class _ColumnType:
    def __init__(self, text):
        self._text = text

    def simpleString(self):  # noqa: N802  (the Spark name)
        return self._text


class _Column:
    def __init__(self, name, type_text):
        self.name, self.dataType = name, _ColumnType(type_text)


class _TableOfRows:
    """A session that answers the two things table_content asks: the columns, and the three numbers of the rows."""

    def __init__(self, columns, numbers):
        self.schema = self
        self.fields = [_Column(name, type_text) for name, type_text in columns]
        self._numbers = dict(zip(("n_rows", "hash_sum", "hash_xor"), numbers))
        self.statements = []

    def table(self, name):
        return self

    def sql(self, text):
        self.statements.append(text)
        return self

    def collect(self):
        return [self._numbers]


def test_the_fingerprint_of_a_table_follows_its_columns_and_its_rows():
    columns = [("user", "string"), ("odd`name", "int")]
    session = _TableOfRows(columns, (3, "123456789012345678901", -42))
    fingerprint, why = run_reuse.table_content(session, "dev.a.t")
    assert why is None and len(fingerprint) == run_reuse.HASH_CHARACTERS
    assert session.statements == ["SELECT COUNT(*) AS n_rows, SUM(CAST(xxhash64(`user`, `odd``name`) AS DECIMAL(38, 0))) AS hash_sum, "
                                  "BIT_XOR(xxhash64(`user`, `odd``name`)) AS hash_xor FROM dev.a.t"], session.statements
    assert run_reuse.table_content(_TableOfRows(columns, (3, "123456789012345678901", -42)), "dev.a.t")[0] == fingerprint
    for other_columns, numbers in ((columns, (4, "123456789012345678901", -42)),
                                   (columns, (3, "123456789012345678902", -42)),
                                   (columns, (3, "123456789012345678901", -41)),
                                   ([("user", "string"), ("odd`name", "bigint")], (3, "123456789012345678901", -42)),
                                   ([("user", "string")], (3, "123456789012345678901", -42))):
        assert run_reuse.table_content(_TableOfRows(other_columns, numbers), "dev.a.t")[0] != fingerprint, (other_columns, numbers)
    assert run_reuse.table_content(_TableOfRows([], (0, "0", 0)), "dev.a.t") == (None, "the columns of dev.a.t cannot be read")

    class Refuses:
        def table(self, name):
            raise PermissionError("no")

    assert run_reuse.table_content(Refuses(), "dev.a.t") == (None, "the content of dev.a.t cannot be read (PermissionError)")


HIDDEN_WRITE = '''
CALLS = []


def hidden_writer(spark):
    CALLS.append("hidden_writer")
    spark.read.wrote("dev.invented.hidden")       # written through a part of the session that is not watched


def reader(spark):
    CALLS.append("reader")
    spark.sql("CREATE OR REPLACE TABLE dev.invented.read_it AS SELECT * FROM dev.invented.hidden")
'''


def test_a_build_that_could_not_be_watched_makes_every_table_version_be_read_again():
    """A build recorded as not reusable may have written a table the watch did not see. A
    version of that table read before the build (by an earlier decision, or by the estimate of
    run_forecast.py, which reads every recorded table's version before the first build) must not
    decide a later build."""
    project = Project(hidden_write=HIDDEN_WRITE)
    spark, record = StandInSpark(tables=["dev.invented.hidden"]), run_reuse.MemoryRecord()
    module = project.load("hidden_write")

    def a_run_of_both(before=None):
        del module.CALLS[:]
        reuse = a_run(project, spark, record)
        if before is not None:
            before(reuse)
        for function in (module.hidden_writer, module.reader):
            reuse.call(function, spark)
        return list(module.CALLS)

    assert a_run_of_both() == ["hidden_writer", "reader"]
    reader_row = record.rows[f"hidden_write{project.tag}.py:reader()"]
    assert "not watched" in record.rows[f"hidden_write{project.tag}.py:hidden_writer()"]["not_reusable"]
    assert not reader_row["not_reusable"] and json.loads(reader_row["inputs"])["tables"] == {"dev.invented.hidden": 2}

    def decide_the_reader_first(reuse):
        # the reader is decided before the run's first build, as the estimate does: kept, on the version of that moment
        build, _ = reuse.before_the_run()["decide"](reader_row, json.loads(reader_row["parts"]))
        assert not build

    # the writer runs again and writes the table unseen: the reader, decided afterwards, is built
    assert a_run_of_both(before=decide_the_reader_first) == ["hidden_writer", "reader"]
    assert json.loads(record.rows[f"hidden_write{project.tag}.py:reader()"]["inputs"])["tables"] == {"dev.invented.hidden": 3}


def test_a_failed_build_leaves_no_record():
    project = Project(odd=NOT_WATCHABLE)
    spark, record = StandInSpark(), run_reuse.MemoryRecord()
    reuse = a_run(project, spark, record)
    raises(RuntimeError, "the build failed", lambda: reuse.call(project.load("odd").fails, spark))
    assert record.rows == {} and reuse.outcomes == []
    assert run_reuse._WATCHED is None, "the watch ends with the build"


def test_a_forced_run_builds_and_records_and_reuse_off_does_neither():
    project, spark, record = _chain()
    _run_chain(project, spark, record)
    reuse, calls = _run_chain(project, spark, record, force=True)
    assert calls == ["first", "second", "report", "reader"] and all("forced" in outcome["reason"] for outcome in reuse.outcomes)
    assert _run_chain(project, spark, record)[1] == [], "the forced run's builds are on record"

    class NoRecord:
        table = "none"

        def read(self):
            raise AssertionError("the record is not read when reuse is off")

        append = read

    reuse, calls = _run_chain(project, StandInSpark(), NoRecord(), enabled=False)
    assert calls == ["first", "second", "report", "reader"] and built(reuse) == [True] * 4
    reuse.print_summary()
    assert "off" in reuse.lines[-1]


CALLERS = '''
import chain@
from chain@ import first as build_first


def variant(spark):
    build_first(spark)
    chain@.second(spark, suffix="_variant")


def outer(spark):
    chain@.CALLS.append("outer")
    chain@.first(spark)
'''


def test_run_functions_are_called_through_the_record_wherever_they_are_held():
    project, spark, record = _chain()
    project.write("callers", CALLERS)
    chain, callers = project.load("chain"), project.load("callers")
    originals = (chain.first, chain.second, callers.build_first)
    reuse = a_run(project, spark, record)
    with reuse.calling_through([chain.first, chain.second]):
        assert callers.build_first is not originals[2] and chain.second is not originals[1]
        callers.variant(spark)
        callers.variant(spark)
    assert (chain.first, chain.second, callers.build_first) == originals, "the functions are put back"
    assert chain.CALLS == ["first", "second_variant"] and built(reuse) == [True, True, False, False]
    # the parts of a caller are those of the function it calls, not of the stand-in
    with reuse.calling_through([chain.first, chain.second]):
        through = run_reuse.CodeReader(project.root).parts_of(callers.variant, [[], {}])
    assert through == run_reuse.CodeReader(project.root).parts_of(callers.variant, [[], {}])
    # a call made inside a build is part of that build: one record, and the inner function runs
    del chain.CALLS[:]
    reuse = a_run(project, spark, run_reuse.MemoryRecord())
    with reuse.calling_through([chain.first, callers.outer]):
        callers.outer(spark)
    assert chain.CALLS == ["outer", "first"] and len(reuse.outcomes) == 1
    assert "dev.invented.first" in reuse._record.rows[f"callers{project.tag}.py:outer()"]["outputs"]


LOADS_A_FILE = '''
import importlib.util
import os

HERE = os.path.dirname(os.path.abspath(__file__))


def run(spark):
    found = importlib.util.spec_from_file_location("loaded_while_running@", os.path.join(HERE, "helper@.py"))
    module = importlib.util.module_from_spec(found)
    found.loader.exec_module(module)
    spark.sql(f"CREATE OR REPLACE TABLE dev.invented.loaded AS SELECT {module.VALUE}")
'''


def test_a_project_file_loaded_while_a_build_runs_is_a_file_it_read():
    project = Project(helper="VALUE = 1\n", loader=LOADS_A_FILE)
    spark, record = StandInSpark(), run_reuse.MemoryRecord()
    module = project.load("loader")
    a_run(project, spark, record).call(module.run, spark)
    row = record.rows[f"loader{project.tag}.py:run()"]
    assert list(json.loads(row["inputs"])["files"]) == [f"helper{project.tag}.py"], row["inputs"]
    reuse = a_run(project, spark, record)
    reuse.call(module.run, spark)
    assert built(reuse) == [False]
    project.write("helper", "VALUE = 2\n")
    reuse = a_run(project, spark, record)
    reuse.call(module.run, spark)
    assert built(reuse) == [True] and "which the earlier build read, has changed" in reuse.outcomes[0]["reason"]
    assert "SELECT 2" in spark.statements[-1]


def test_a_step_is_kept_only_when_every_build_since_the_mark_was_kept():
    project, spark, record = _chain()
    module = project.load("chain")
    reuse = a_run(project, spark, record)
    reuse.mark()
    assert not reuse.all_kept_since_mark(), "no build was decided"
    reuse.call(module.first, spark)
    assert not reuse.all_kept_since_mark()
    reuse = a_run(project, spark, record)
    reuse.call(module.second, spark)                  # built: not on record yet
    reuse.mark()
    reuse.call(module.first, spark)                   # kept
    assert reuse.all_kept_since_mark()
    reuse.call(module.report, spark)                  # built
    assert not reuse.all_kept_since_mark()
    reuse.print_summary()
    assert "2 built, 1 kept" in "\n".join(reuse.lines)


# ---------------------------------------------------------------------------
# The two drivers
# ---------------------------------------------------------------------------

class ToleratesTheStandIn(run_reuse.Reuse):
    """A build that stops on the stand-in session after sending its statements still leaves
    its record; `stops` names it."""

    stops = None

    def call(self, function, spark, *arguments, **keywords):
        def tolerant(session, *given, **named):
            try:
                return function(session, *given, **named)
            except Exception as error:  # noqa: BLE001  (the stand-in holds no data to compute on)
                self.stops[run_reuse.unit_name(self._code_reader, function, given, named)] = type(error).__name__

        setattr(tolerant, run_reuse.REUSE_ORIGINAL, run_reuse.original_of(function))
        return super().call(tolerant, spark, *arguments, **keywords)


def test_the_staging_driver_keeps_every_build_on_a_second_run():
    if ON_DATABRICKS:
        skip("the whole staging driver on a stand-in session is a local check")
    import run_progress
    import run_production_staging as driver
    run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
    spark, record, stops = StandInSpark(), run_reuse.MemoryRecord(), {}
    steps = [name for name, _ in driver.STEPS if name != driver.EXTRACT_STEP]
    runs = []
    for number in (1, 2):
        lines = []
        reuse = ToleratesTheStandIn(spark, _FDA_ROOT, record, lambda session, table: (session.versions.setdefault(table, 1), None),
                                    f"stand-in run {number}", emit=lines.append)
        reuse.stops = stops
        with contextlib.redirect_stdout(io.StringIO()):
            driver.run(spark, steps=steps, boxes=driver.ALL_TOKEN, coverages=driver.ALL_TOKEN, reuse=reuse)
        runs.append((reuse, lines))
    assert len(record.rows) >= 80, len(record.rows)
    # every statement can be followed, and every build that ran to its end is reusable
    not_reusable = {unit: row["not_reusable"] for unit, row in record.rows.items() if row["not_reusable"]}
    assert all("it wrote no table" in why and "catalog.schema.table" not in why and "not watched" not in why
               for why in not_reusable.values()), not_reusable
    assert set(not_reusable) <= set(stops), sorted(set(not_reusable) - set(stops))
    # no table is written by two different calls
    assert not [line for _, lines in runs for line in lines if "is also written by" in line]
    # the second run builds only what the first could not record
    second = runs[1][0]
    assert {outcome["unit"] for outcome in second.outcomes if outcome["built"]} == set(not_reusable)
    assert sum(not outcome["built"] for outcome in second.outcomes) >= 80
    kept_steps = [row["step"] for row in run_progress.read_history() if row["step"].endswith(run_progress.KEPT_SUFFIX)]
    assert len(kept_steps) >= 40, len(kept_steps)


ANALYSIS = '''
import os

HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = []


def run_in_databricks(spark, suffix="", **arguments):
    RUNS.append(suffix)
    spark.table("dev.invented.cohort" + suffix).toPandas()
    os.makedirs(os.path.join(HERE, "outputs"), exist_ok=True)
    name = "table" + suffix + "".join(sorted(arguments)) + ".csv"
    with open(os.path.join(HERE, "outputs", name), "w") as handle:
        handle.write("a\\n1\\n")
'''


def test_the_analyses_driver_keeps_an_unchanged_analysis_and_says_so():
    import run_progress
    import run_production_analyses as driver
    run_progress.HISTORY_PATH = os.path.join(tempfile.mkdtemp(), "run_times.csv")
    project = Project(analysis=ANALYSIS)
    module = project.load("analysis")
    spark, record = StandInSpark(tables=["dev.invented.cohort", "dev.invented.cohort_box070"]), run_reuse.MemoryRecord()
    manifest_path = os.path.join(tempfile.mkdtemp(), "outputs", "run_manifest.json")

    def run_the_driver():
        del module.RUNS[:]
        with contextlib.redirect_stdout(io.StringIO()):
            manifest = driver.run(spark, boxes=["", "_box070"], coverages=[""], analyses=["8-1", "8-7"], load=lambda filename: module,
                                  manifest_path=manifest_path, is_staged=lambda session, suffix: True,
                                  reuse=a_run(project, spark, record))
        return manifest["runs"], list(module.RUNS)

    lines, ran = run_the_driver()
    assert ran == ["", "_box070", ""] and not any("kept" in line for line in lines), (ran, lines)
    lines, ran = run_the_driver()
    assert ran == [] and [line["analysis"] for line in lines] == ["8-1", "8-1", "8-7"]
    assert all(line["kept"] and line["built_by_run"] == "a test run" and line["built_at_utc"] for line in lines), lines
    steps = [row["step"] for row in run_progress.read_history()]
    assert sum(step.endswith(run_progress.KEPT_SUFFIX) for step in steps) == 3 and len(steps) == 6, steps
    spark.wrote("dev.invented.cohort_box070")
    lines, ran = run_the_driver()
    assert ran == ["_box070"] and ["kept" in line for line in lines] == [True, False, True], lines


def _forget_the_invented_projects():
    """Take the invented projects off the import path and out of the loaded modules, and put
    back what this file set for its own length."""
    temp = tempfile.gettempdir()
    sys.path[:] = [path for path in sys.path if not (os.path.realpath(path).startswith(os.path.realpath(temp)))]
    for name, module in list(sys.modules.items()):
        if os.path.realpath(getattr(module, "__file__", None) or "").startswith(os.path.realpath(temp) + os.sep):
            del sys.modules[name]
    run_reuse._table_writer_classes = _WRITER_CLASSES
    sys.dont_write_bytecode = _WROTE_BYTECODE


if __name__ == "__main__":
    try:
        run_tests([
            test_the_tables_a_statement_writes_and_reads,
            test_other_writes_and_names_that_cannot_be_followed,
            test_comments_blank_lines_and_docstrings_change_nothing,
            test_each_change_is_seen_in_its_own_part,
            test_a_container_filled_at_run_time_is_not_read_for_its_contents,
            test_a_module_imported_inside_a_function_is_read,
            test_classes_lambdas_and_other_constants_are_read,
            test_a_function_outside_the_project_is_refused,
            test_every_staging_file_and_analysis_reads_the_same_in_two_processes,
            test_the_decision_keeps_only_an_unchanged_build_and_says_why_it_builds,
            test_the_first_run_builds_and_records_and_the_second_keeps,
            test_a_change_rebuilds_what_depends_on_it_and_nothing_else,
            test_a_table_or_file_written_since_is_built_again,
            test_the_arguments_of_a_call_make_it_its_own_build,
            test_a_build_that_cannot_be_watched_in_full_is_not_reused,
            test_a_build_that_cannot_be_kept_does_not_disturb_its_readers_when_its_content_is_unchanged,
            test_the_decision_keeps_a_reader_only_within_the_versions_of_the_same_content,
            test_the_fingerprint_of_a_table_follows_its_columns_and_its_rows,
            test_a_build_that_could_not_be_watched_makes_every_table_version_be_read_again,
            test_a_failed_build_leaves_no_record,
            test_a_forced_run_builds_and_records_and_reuse_off_does_neither,
            test_run_functions_are_called_through_the_record_wherever_they_are_held,
            test_a_project_file_loaded_while_a_build_runs_is_a_file_it_read,
            test_a_step_is_kept_only_when_every_build_since_the_mark_was_kept,
            test_the_staging_driver_keeps_every_build_on_a_second_run,
            test_the_analyses_driver_keeps_an_unchanged_analysis_and_says_so,
        ], "test_run_reuse")
    finally:
        _forget_the_invented_projects()
