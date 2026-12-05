"""
Unit test for export_loop_user_records.py on real rows.

One user per route into the user set, each with records of other types beside
the record that brings the user in:
- a Loop dosing decision;
- a bolus the Tidepool plugin uploaded, with the same record three times;
- an Apple Health bolus carrying a LoopKit key, from a source under another name;
- a basal whose Apple Health source is named Loop and nothing else (the first
  of the two markers the total daily dose export reads);
- a bolus under Loop's app identifier with no origin version (the second);
- a user of another system, with boluses, glucose readings, and pump settings:
  not copied;
- records with no user id: not copied while none of them satisfies a route,
  and all copied once one does.

Checked: who is copied; every column with its type; every row of a copied
user, duplicates included, and no other row; the dose classifier and the total
daily dose export give the same table from the copy as from the raw table;
the link table equals cohort_constants.jaeb_link_sql's result on the raw table
(and differs from the same query on the copy, where the user who wins a shared
partner identifier is missing); and, on the tables' real Delta history, that a
second run keeps both tables, a write to the raw table rebuilds, maintenance on
the raw table keeps, and force rebuilds.

Run on Databricks.
"""

import json
import os
import sys

from pyspark.sql import SparkSession  # type: ignore
from pyspark.sql import functions as F  # type: ignore

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _here = "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data/testing/data_staging"
sys.path.insert(0, os.path.join(_here, "..", "..", "data_staging"))
sys.path.insert(0, os.path.join(_here, ".."))
import export_loop_dose_classification  # type: ignore # noqa: E402
import export_loop_user_records as extract  # type: ignore # noqa: E402
import export_nma_user_day_tdd  # type: ignore # noqa: E402
from cohort_constants import jaeb_link_sql  # type: ignore # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402
from staging_test_helpers import TEST_SCHEMA, teardown_test_tables  # noqa: E402

spark = SparkSession.builder.getOrCreate()

RAW_TABLE = f"{TEST_SCHEMA}._test_lur_raw"
JAEB_TABLE = f"{TEST_SCHEMA}._test_lur_jaeb"
COPY_TABLE = f"{TEST_SCHEMA}._test_lur_copy"
LINK_TABLE = f"{TEST_SCHEMA}._test_lur_link"
DOSES_FROM_RAW = f"{TEST_SCHEMA}._test_lur_doses_from_raw"
DOSES_FROM_COPY = f"{TEST_SCHEMA}._test_lur_doses_from_copy"
TDD_FROM_RAW = f"{TEST_SCHEMA}._test_lur_tdd_from_raw"
TDD_FROM_COPY = f"{TEST_SCHEMA}._test_lur_tdd_from_copy"
ALL_TABLES = [RAW_TABLE, JAEB_TABLE, COPY_TABLE, LINK_TABLE, DOSES_FROM_RAW, DOSES_FROM_COPY, TDD_FROM_RAW, TDD_FROM_COPY]

RAW_SCHEMA = (
    "_userId STRING, uploadID STRING, time_string STRING, created_timestamp STRING, type STRING, subType STRING, "
    "deliveryType STRING, reason STRING, origin STRING, payload STRING, normal STRING, rate STRING, duration STRING, "
    "suppressed STRING, insulinFormulation STRING, value DOUBLE, activeSchedule STRING"
)
COLUMNS = [column.split()[0] for column in RAW_SCHEMA.split(", ")]

LOOPKIT_KEY = "com.loopkit.InsulinKit.MetadataKeyAutomaticallyIssued"
HOUR_IN_MILLISECONDS = "3600000"

# The users, named so that the user of another system sorts first: it wins the
# partner identifier it shares with a Loop user.
OTHER_SYSTEM = "a_other_system"
BY_DECISION = "u_decision"
BY_PLUGIN = "u_plugin"
BY_HEALTH_KEY = "u_health_key"
BY_HEALTH_SOURCE_NAMED_LOOP = "u_health_source_named_loop"
BY_LOOP_APP_IDENTIFIER = "u_loop_app_identifier"
LOOP_USERS = {BY_DECISION, BY_PLUGIN, BY_HEALTH_KEY, BY_HEALTH_SOURCE_NAMED_LOOP, BY_LOOP_APP_IDENTIFIER}


def row(user, time_string, type_, **fields):
    values = {"_userId": user, "uploadID": f"upload_{user}", "time_string": time_string,
              "created_timestamp": time_string, "type": type_}
    values.update(fields)
    return tuple(values.get(column) for column in COLUMNS)


def other_records(user):
    """Records that bring no one into the user set: a glucose reading and a pump-settings record."""
    return [row(user, "2025-03-01T06:00:00Z", "cbg", value=6.1),
            row(user, "2025-03-01T05:00:00Z", "pumpSettings", activeSchedule="Default")]


PLUGIN_BOLUS = row(BY_PLUGIN, "2025-03-01T10:00:03Z", "bolus", subType="normal", normal="1.5",
                   origin=json.dumps({"id": "0f3a9c:bolus/normal", "name": "org.tidepool.Loop", "version": "3.4.0"}))

RAW_ROWS = (
    # a Loop dosing decision
    [row(BY_DECISION, "2025-03-01T10:00:00Z", "dosingDecision", reason="loop", origin=json.dumps({"version": "3.4.0"}))]
    + other_records(BY_DECISION)
    # a plugin bolus, the same record three times: all three are copied
    + [PLUGIN_BOLUS, PLUGIN_BOLUS, PLUGIN_BOLUS] + other_records(BY_PLUGIN)
    # an Apple Health bolus with a LoopKit key, its source under another name
    + [row(BY_HEALTH_KEY, "2025-03-01T08:00:00Z", "bolus", normal="0.2", payload=json.dumps({LOOPKIT_KEY: 1}),
           origin=json.dumps({"name": "com.apple.HealthKit",
                              "payload": {"sourceRevision": {"source": {"name": "Another name"}}}}))]
    + other_records(BY_HEALTH_KEY)
    # a basal whose Apple Health source is named Loop: no origin name, no version, no LoopKit key
    + [row(BY_HEALTH_SOURCE_NAMED_LOOP, "2025-03-01T00:00:00Z", "basal", deliveryType="temp", rate="1.0",
           duration=HOUR_IN_MILLISECONDS,
           origin=json.dumps({"payload": {"sourceRevision": {"source": {"name": "Loop"}}}}))]
    + other_records(BY_HEALTH_SOURCE_NAMED_LOOP)
    # a bolus under Loop's app identifier, with no origin version
    + [row(BY_LOOP_APP_IDENTIFIER, "2025-03-01T09:00:00Z", "bolus", normal="0.7",
           origin=json.dumps({"name": "com.loopkit.Loop"}))]
    + other_records(BY_LOOP_APP_IDENTIFIER)
    # another system's user: a bolus with no Loop marker, a bolus decision of the user's own
    + [row(OTHER_SYSTEM, "2025-03-01T09:00:00Z", "bolus", normal="2.0", origin=json.dumps({"name": "another.pump"})),
       row(OTHER_SYSTEM, "2025-03-01T09:00:00Z", "dosingDecision", reason="normalBolus")]
    + other_records(OTHER_SYSTEM)
    # records with no user id, none of which satisfies a route
    + other_records(None)
)

# The partner study's upload table: one identifier shared by the other system's
# user and a Loop user (the lowest user id keeps it), and one of a Loop user's own.
JAEB_ROWS = [("upload_" + OTHER_SYSTEM, "pt_shared"), ("upload_" + BY_PLUGIN, "pt_shared"),
             ("upload_" + BY_DECISION, "pt_own")]


def _write(table, rows, schema):
    spark.createDataFrame(rows, schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def _build(force=False):
    return extract.run(spark, output_table=COPY_TABLE, input_table=RAW_TABLE, force=force,
                       jaeb_link_table=LINK_TABLE, jaeb_table=JAEB_TABLE)


def _same_rows(left, right):
    """True when the two frames hold the same rows the same number of times."""
    return left.exceptAll(right).count() == 0 and right.exceptAll(left).count() == 0


def test_a_user_by_each_route_is_copied_and_no_other():
    copied = {r["_userId"] for r in spark.table(COPY_TABLE).select("_userId").distinct().collect()}
    assert copied == LOOP_USERS, copied


def test_every_column_keeps_its_name_and_type():
    assert spark.table(COPY_TABLE).dtypes == spark.table(RAW_TABLE).dtypes, spark.table(COPY_TABLE).dtypes


def test_every_row_of_a_copied_user_is_kept_duplicates_included():
    # The column is named, not taken from a second reading of the table: Spark Connect
    # cannot resolve a column of one DataFrame against another.
    raw_rows_of_the_loop_users = spark.table(RAW_TABLE).where(F.col("_userId").isin(sorted(LOOP_USERS)))
    assert _same_rows(raw_rows_of_the_loop_users, spark.table(COPY_TABLE))
    assert spark.table(COPY_TABLE).count() == sum(1 for r in RAW_ROWS if r[0] in LOOP_USERS)
    plugin_boluses = spark.table(COPY_TABLE).where(f"_userId = '{BY_PLUGIN}' AND type = 'bolus'").count()
    assert plugin_boluses == 3, "the three copies of one record are three rows in the copy"


def test_the_dose_classifier_gives_the_same_table_from_either_source():
    export_loop_dose_classification.run(spark, output_table=DOSES_FROM_RAW, input_table=RAW_TABLE)
    export_loop_dose_classification.run(spark, output_table=DOSES_FROM_COPY, input_table=COPY_TABLE)
    assert spark.table(DOSES_FROM_RAW).count() > 0
    assert _same_rows(spark.table(DOSES_FROM_RAW), spark.table(DOSES_FROM_COPY))


def test_the_total_daily_dose_export_gives_the_same_table_from_either_source():
    export_nma_user_day_tdd.run(spark, input_table=RAW_TABLE, output_table=TDD_FROM_RAW)
    export_nma_user_day_tdd.run(spark, input_table=COPY_TABLE, output_table=TDD_FROM_COPY)
    users = {r["_userId"] for r in spark.table(TDD_FROM_RAW).select("_userId").collect()}
    assert users == {BY_HEALTH_SOURCE_NAMED_LOOP, BY_LOOP_APP_IDENTIFIER}, users
    assert _same_rows(spark.table(TDD_FROM_RAW), spark.table(TDD_FROM_COPY))


def test_the_link_table_is_the_link_query_on_the_raw_table():
    link = spark.table(LINK_TABLE)
    assert link.columns == ["_userId", "jaeb_pt_id"], link.columns
    assert _same_rows(link, spark.sql(jaeb_link_sql(JAEB_TABLE, RAW_TABLE)))
    by_user = {r["_userId"]: r["jaeb_pt_id"] for r in link.collect()}
    assert by_user == {OTHER_SYSTEM: "pt_shared", BY_DECISION: "pt_own"}, by_user
    # from the copy the other system's user is missing and the Loop user would keep the shared
    # identifier, which is why the link table is built from the raw table
    from_the_copy = {r["_userId"]: r["jaeb_pt_id"] for r in spark.sql(jaeb_link_sql(JAEB_TABLE, COPY_TABLE)).collect()}
    assert from_the_copy == {BY_PLUGIN: "pt_shared", BY_DECISION: "pt_own"}, from_the_copy


def test_a_second_run_keeps_both_tables():
    result = _build()
    assert not result["built"] and not result["jaeb_user_link"]["built"], result
    assert "unchanged at version" in result["reason"], result


def test_maintenance_on_the_raw_table_keeps_both_tables():
    spark.sql(f"OPTIMIZE {RAW_TABLE}")
    spark.sql(f"ALTER TABLE {RAW_TABLE} SET TBLPROPERTIES ('fda_510k_rwd.test_note' = 'maintenance')")
    result = _build()
    assert not result["built"] and not result["jaeb_user_link"]["built"], result


def test_force_rebuilds_both_tables():
    result = _build(force=True)
    assert result["built"] and result["jaeb_user_link"]["built"], result
    assert not _build()["built"], "the forced build records the versions, so the next run keeps the table"


def test_a_write_to_the_raw_table_rebuilds_and_copies_the_records_with_no_user_id_once_one_is_loop():
    spark.createDataFrame(
        [row(None, "2025-03-02T10:00:00Z", "dosingDecision", reason="loop")], RAW_SCHEMA
    ).write.mode("append").saveAsTable(RAW_TABLE)
    result = _build()
    assert result["built"] and result["jaeb_user_link"]["built"], result
    with_no_user = spark.table(COPY_TABLE).where("_userId IS NULL").count()
    assert with_no_user == len(other_records(None)) + 1, with_no_user
    assert not _build()["built"]


def test_a_write_to_the_partner_table_rebuilds_the_link_table_alone():
    spark.createDataFrame([("upload_" + BY_HEALTH_KEY, "pt_new")], "uploadID STRING, PtID STRING") \
        .write.mode("append").saveAsTable(JAEB_TABLE)
    result = _build()
    assert not result["built"] and result["jaeb_user_link"]["built"], result
    assert _same_rows(spark.table(LINK_TABLE), spark.sql(jaeb_link_sql(JAEB_TABLE, RAW_TABLE)))


if __name__ == "__main__":
    try:
        _write(RAW_TABLE, RAW_ROWS, RAW_SCHEMA)
        _write(JAEB_TABLE, JAEB_ROWS, "uploadID STRING, PtID STRING")
        first = _build()
        assert first["built"] and first["jaeb_user_link"]["built"], first
        # In order: the tests after the first six write to the source tables.
        run_tests([
            test_a_user_by_each_route_is_copied_and_no_other,
            test_every_column_keeps_its_name_and_type,
            test_every_row_of_a_copied_user_is_kept_duplicates_included,
            test_the_dose_classifier_gives_the_same_table_from_either_source,
            test_the_total_daily_dose_export_gives_the_same_table_from_either_source,
            test_the_link_table_is_the_link_query_on_the_raw_table,
            test_a_second_run_keeps_both_tables,
            test_maintenance_on_the_raw_table_keeps_both_tables,
            test_force_rebuilds_both_tables,
            test_a_write_to_the_raw_table_rebuilds_and_copies_the_records_with_no_user_id_once_one_is_loop,
            test_a_write_to_the_partner_table_rebuilds_the_link_table_alone,
        ], "test_export_loop_user_records")
    finally:
        teardown_test_tables(spark, *ALL_TABLES)
