"""Offline test of data_staging/export_loop_user_records.py and of the user-set SQL in
cohort_constants.py (no Spark).

A fake spark serves DESCRIBE HISTORY rows (with a user name the script must never read)
and SHOW TBLPROPERTIES rows, and keeps the properties a CREATE statement writes, so a
build followed by a second run is a round trip. The tests check when a table is kept and
when it is rebuilt, the text of the user-set SQL and of the copy's query, that the dose
classifier and the total daily dose export read their users through the same functions,
and that no staging script names the raw table itself.

The same rules on real rows (who is copied, every row and column kept, the link table
equal to cohort_constants.jaeb_link_sql's result) are tested on Databricks by
test_export_loop_user_records.py.

Run locally:
  python testing/data_staging/test_export_loop_user_records_offline.py
"""

import glob
import os
import re
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_STAGING = os.path.normpath(os.path.join(_HERE, "..", "..", "data_staging"))
sys.path.insert(0, _STAGING)
sys.path.insert(0, os.path.join(_HERE, ".."))

import cohort_constants  # noqa: E402
import export_loop_dose_classification  # noqa: E402
import export_loop_user_records as extract  # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402

RAW = "dev.s.raw"
JAEB = "dev.s.jaeb"
COPY = "dev.s.copy"
LINK = "dev.s.link"
WRITE = "CREATE OR REPLACE TABLE AS SELECT"


def _commit(version, operation):
    return {"version": version, "operation": operation, "userName": "someone@example.org"}


class FakeFrame:
    def __init__(self, rows, selected):
        self.rows, self.selected = rows, selected

    def select(self, *columns):
        self.selected.append(columns)
        return FakeFrame([{column: row[column] for column in columns} for row in self.rows], self.selected)

    def collect(self):
        return self.rows


class FakeCatalog:
    def __init__(self, properties):
        self._properties = properties

    def tableExists(self, name):  # noqa: N802  (Spark's name)
        return name in self._properties


class FakeSpark:
    """Serves each table's history (a list of commits, or an exception to raise) and the
    properties of the tables built so far; records every CREATE statement."""

    def __init__(self, histories):
        self.histories = histories
        self.properties = {}
        self.created = []
        self.selected = []
        self.catalog = FakeCatalog(self.properties)

    def sql(self, statement):
        statement = statement.strip()
        if statement.startswith("DESCRIBE HISTORY "):
            history = self.histories[statement[len("DESCRIBE HISTORY "):]]
            if isinstance(history, Exception):
                raise history
            return FakeFrame(history, self.selected)
        if statement.startswith("SHOW TBLPROPERTIES "):
            table = statement[len("SHOW TBLPROPERTIES "):]
            return FakeFrame([{"key": key, "value": value} for key, value in self.properties[table].items()], [])
        created = re.search(r"CREATE OR REPLACE TABLE (\S+)\s+TBLPROPERTIES \((.*?)\)\s+AS ", statement, re.S)
        assert created, statement
        self.created.append(created.group(1))
        self.properties[created.group(1)] = dict(re.findall(r"'([^']+)' = '([^']*)'", created.group(2)))
        return None


def _built_once(histories):
    """A fake spark on which the copy has been built once from `histories`."""
    spark = FakeSpark(histories)
    first = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
    assert first["built"] and spark.created == [COPY], (first, spark.created)
    spark.created.clear()
    return spark, first


def test_first_run_builds_and_records_the_version_and_the_hash():
    spark, first = _built_once({RAW: [_commit(4, WRITE), _commit(5, "WRITE")]})
    assert first["source_version"] == 5 and first["reason"] == "the table does not exist yet", first
    recorded = spark.properties[COPY]
    assert recorded[extract.source_version_property("raw")] == "5", recorded
    assert recorded[extract.DEFINITION_HASH_PROPERTY] == extract.definition_hash(extract.loop_user_records_select_sql(RAW))
    assert all(columns == extract.HISTORY_COLUMNS for columns in spark.selected), "only the version and the operation are read"


def test_unchanged_version_and_hash_keeps_the_table():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    again = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
    assert again == {"built": False, "source_version": 5, "reason": f"{RAW} is unchanged at version 5"}, again
    assert spark.created == [], "a kept table is not rewritten"


def test_changed_version_rebuilds():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    spark.histories[RAW].append(_commit(6, "MERGE"))
    again = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
    assert again["built"] and again["source_version"] == 6 and spark.created == [COPY], again
    assert "version 6" in again["reason"] and "version 5" in again["reason"], again["reason"]
    assert spark.properties[COPY][extract.source_version_property("raw")] == "6"


def test_changed_hash_rebuilds():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    spark.properties[COPY][extract.DEFINITION_HASH_PROPERTY] = "the hash of an earlier query"
    again = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
    assert again["built"] and again["reason"] == "the query that builds the table has changed", again
    assert spark.created == [COPY]


def test_maintenance_only_entries_keep_the_table():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    for version, operation in enumerate(extract.MAINTENANCE_OPERATIONS, 6):
        spark.histories[RAW].append(_commit(version, operation))
    again = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
    assert not again["built"] and again["source_version"] == 5 and spark.created == [], again
    assert set(extract.MAINTENANCE_OPERATIONS) >= {"OPTIMIZE", "VACUUM START", "VACUUM END", "ANALYZE", "SET TBLPROPERTIES"}


def test_an_unfamiliar_operation_counts_as_a_change():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    spark.histories[RAW].append(_commit(6, "AN OPERATION NOT ON THE LIST"))
    assert extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)["built"]


def test_force_rebuilds():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    again = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW, force=True)
    assert again == {"built": True, "source_version": 5, "reason": "a rebuild was forced"}, again
    assert spark.created == [COPY]


def test_unreadable_history_rebuilds_every_time():
    spark = FakeSpark({RAW: RuntimeError("not a Delta table")})
    for _ in range(2):
        result = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
        assert result["built"] and result["source_version"] is None, result
        assert result["reason"] == f"the history of {RAW} cannot be read (RuntimeError)", result
    assert spark.created == [COPY, COPY]
    assert spark.properties[COPY][extract.source_version_property("raw")] == extract.UNKNOWN_VERSION


def test_history_with_no_data_change_retained_rebuilds():
    spark, _ = _built_once({RAW: [_commit(5, WRITE)]})
    spark.histories[RAW] = [_commit(8, "OPTIMIZE"), _commit(9, "VACUUM END")]
    again = extract.build_loop_user_records(spark, output_table=COPY, input_table=RAW)
    assert again["built"] and "holds no data-changing operation" in again["reason"], again


def test_the_link_table_follows_both_of_its_sources():
    spark = FakeSpark({RAW: [_commit(5, WRITE)], JAEB: [_commit(2, WRITE)]})
    first = extract.build_jaeb_user_link(spark, output_table=LINK, input_table=RAW, jaeb_table=JAEB)
    assert first["built"] and spark.properties[LINK] == {
        extract.DEFINITION_HASH_PROPERTY: extract.definition_hash(cohort_constants.jaeb_link_sql(JAEB, RAW)),
        extract.source_version_property("raw"): "5",
        extract.source_version_property("jaeb"): "2",
    }, spark.properties[LINK]
    assert not extract.build_jaeb_user_link(spark, output_table=LINK, input_table=RAW, jaeb_table=JAEB)["built"]
    spark.histories[JAEB].append(_commit(3, "WRITE"))
    again = extract.build_jaeb_user_link(spark, output_table=LINK, input_table=RAW, jaeb_table=JAEB)
    assert again["built"] and JAEB in again["reason"], again
    spark.histories[RAW].append(_commit(6, "WRITE"))
    assert extract.build_jaeb_user_link(spark, output_table=LINK, input_table=RAW, jaeb_table=JAEB)["built"]


def test_run_builds_both_tables_and_returns_both_results():
    spark = FakeSpark({RAW: [_commit(5, WRITE)], JAEB: [_commit(2, WRITE)]})
    result = extract.run(spark, output_table=COPY, input_table=RAW, jaeb_link_table=LINK, jaeb_table=JAEB)
    assert spark.created == [COPY, LINK] and result["built"] and result["jaeb_user_link"]["built"], result
    assert set(result) == {"built", "source_version", "reason", "jaeb_user_link"}, result
    spark.created.clear()
    kept = extract.run(spark, output_table=COPY, input_table=RAW, jaeb_link_table=LINK, jaeb_table=JAEB)
    assert spark.created == [] and not kept["built"] and not kept["jaeb_user_link"]["built"], kept
    assert extract.FORCE_EXTRACT is False, "the committed switch does not force a rebuild"


def test_decide_is_pure_and_reads_every_condition():
    current_hash = "h"
    recorded = {extract.DEFINITION_HASH_PROPERTY: "h", extract.source_version_property("raw"): "5"}
    known = {"raw": (RAW, 5, None)}
    assert extract.decide(recorded, known, current_hash) == (False, f"{RAW} is unchanged at version 5")
    assert extract.decide(None, known, current_hash) == (True, "the table does not exist yet")
    assert extract.decide(recorded, {"raw": (RAW, 6, None)}, current_hash)[0]
    assert extract.decide(recorded, known, "another hash")[0]
    assert extract.decide(recorded, known, current_hash, force=True)[0]
    assert extract.decide(recorded, {"raw": (RAW, None, "why")}, current_hash) == (True, "why")
    # a table recorded with an unknown version never matches a version
    unknown = dict(recorded, **{extract.source_version_property("raw"): extract.UNKNOWN_VERSION})
    assert extract.decide(unknown, known, current_hash)[0]


def test_the_user_set_is_the_classifier_routes_and_the_two_dose_markers():
    classifier = cohort_constants.dose_classifier_users_sql("t")
    wide = cohort_constants.loop_user_records_users_sql("t")
    assert wide.startswith(classifier), "the copy's users begin with the dose classifier's, word for word"
    assert classifier.count("SELECT _userId FROM t") == 3 and wide.count("SELECT _userId FROM t") == 5
    assert classifier.count("UNION") == 2 and wide.count("UNION") == 4 and "UNION ALL" not in wide
    for route in ("type = 'dosingDecision' AND reason = 'loop'",
                  "get_json_object(origin, '$.version') IS NOT NULL",
                  "COALESCE(get_json_object(origin, '$.name'), '') <> 'com.apple.HealthKit'",
                  "get_json_object(origin, '$.name') = 'com.apple.HealthKit'",
                  "payload LIKE '%com.loopkit.InsulinKit.%'"):
        assert route in classifier, route
    added = wide[len(classifier):]
    assert "get_json_object(origin, '$.payload.sourceRevision.source.name') = 'Loop'" in added, added
    assert "get_json_object(origin, '$.name') = 'com.loopkit.Loop'" in added, added
    assert added.count("type IN ('bolus', 'basal')") == 2, added


def test_the_total_daily_dose_export_reads_the_markers_the_user_set_takes_in():
    with open(os.path.join(_STAGING, "export_nma_user_day_tdd.py")) as handle:
        source = handle.read()
    assert 'HK_LOOP_PREDICATE = loop_health_source_sql("origin")' in source
    assert 'LOOP_DIRECT_PREDICATE = loop_app_identifier_sql("origin")' in source
    wide = cohort_constants.loop_user_records_users_sql("t")
    assert cohort_constants.loop_health_source_sql("origin") in wide
    assert cohort_constants.loop_app_identifier_sql("origin") in wide
    # every read of the device data in that export is under one of the two markers
    reads = re.findall(r"FROM \{input_table\}\s+WHERE type = '(?:basal|bolus)'\s+AND \{(\w+)\}", source)
    assert sorted(reads) == ["HK_LOOP_PREDICATE"] * 2 + ["LOOP_DIRECT_PREDICATE"] * 2, reads
    assert source.count("{input_table}") == 4, "a new read of the device data needs a route in the user set"


def test_the_dose_classifier_sends_the_shared_user_query():
    statements = []

    class Recorder:
        def sql(self, statement):
            statements.append(statement)

    export_loop_dose_classification.run(Recorder(), output_table="out", input_table="t")
    assert len(statements) == 1
    assert f"loop_users AS ({cohort_constants.dose_classifier_users_sql('t')}" in statements[0]
    assert "source.name') = 'Loop'\n      UNION" not in statements[0], "the classifier's users are its own three routes"


def test_the_copy_keeps_every_row_and_column():
    select = extract.loop_user_records_select_sql("t")
    assert "SELECT device_data.*" in select and "FROM t device_data" in select, select
    assert "LEFT SEMI JOIN" in select and "device_data._userId <=> loop_users._userId" in select, select
    outside_the_user_query = select.replace(cohort_constants.loop_user_records_users_sql("t"), "")
    for word in ("DISTINCT", "GROUP BY", "WHERE", "CAST", "ROW_NUMBER"):
        assert word not in outside_the_user_query, f"the copy must not {word} the raw rows"


def test_one_switch_decides_the_table_every_script_reads():
    assert cohort_constants.RAW_DEVICE_DATA_TABLE == "dev.default.bddp_sample_all_2"
    assert cohort_constants.LOOP_USER_RECORDS_TABLE == "dev.fda_510k_rwd.loop_user_records"
    assert cohort_constants.JAEB_USER_LINK_TABLE == "dev.fda_510k_rwd.jaeb_user_link"
    expected = (cohort_constants.LOOP_USER_RECORDS_TABLE if cohort_constants.READ_LOOP_USER_RECORDS
                else cohort_constants.RAW_DEVICE_DATA_TABLE)
    assert cohort_constants.DEVICE_DATA_TABLE == expected
    for path in sorted(glob.glob(os.path.join(_STAGING, "*.py"))):
        name = os.path.basename(path)
        with open(path) as handle:
            source = handle.read()
        if name != "cohort_constants.py":
            assert "bddp_sample_all_2" not in source, f"{name} names the raw table; it reads DEVICE_DATA_TABLE"
        if name not in ("cohort_constants.py", "export_loop_user_records.py"):
            assert "RAW_DEVICE_DATA_TABLE" not in source, f"{name} reads the raw table past the switch"
            assert "jaeb_link_sql(" not in source, f"{name} computes the link itself; it reads JAEB_USER_LINK_TABLE"
    for name in ("export_stable_cohort.py", "export_autobolus_durability.py"):
        with open(os.path.join(_STAGING, name)) as handle:
            source = handle.read()
        assert "jaeb_link_table=JAEB_USER_LINK_TABLE" in source, name
        assert "SELECT _userId, jaeb_pt_id FROM {jaeb_link_table}" in source, name


if __name__ == "__main__":
    run_tests([
        test_first_run_builds_and_records_the_version_and_the_hash,
        test_unchanged_version_and_hash_keeps_the_table,
        test_changed_version_rebuilds,
        test_changed_hash_rebuilds,
        test_maintenance_only_entries_keep_the_table,
        test_an_unfamiliar_operation_counts_as_a_change,
        test_force_rebuilds,
        test_unreadable_history_rebuilds_every_time,
        test_history_with_no_data_change_retained_rebuilds,
        test_the_link_table_follows_both_of_its_sources,
        test_run_builds_both_tables_and_returns_both_results,
        test_decide_is_pure_and_reads_every_condition,
        test_the_user_set_is_the_classifier_routes_and_the_two_dose_markers,
        test_the_total_daily_dose_export_reads_the_markers_the_user_set_takes_in,
        test_the_dose_classifier_sends_the_shared_user_query,
        test_the_copy_keeps_every_row_and_column,
        test_one_switch_decides_the_table_every_script_reads,
    ], "test_export_loop_user_records_offline")
