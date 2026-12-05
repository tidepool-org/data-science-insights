"""Copy every record of every Loop user out of the raw device-data table, once.

Why: the raw device-data table holds every donor's records, and sixteen
staging scripts each scanned the whole of it, though the analyses concern the
users of Loop only. This script reads the raw table once and writes the Loop
users' records to one table; every staging script then reads that table
(cohort_constants.DEVICE_DATA_TABLE). MC approved the design on 2026-12-04.

What is read
  The raw device-data table (cohort_constants.RAW_DEVICE_DATA_TABLE) and, for
  the link table, the partner study's upload table (JAEB_UPLOAD_TABLE).

What is done
  1. loop_user_records. The Loop users are found with
     cohort_constants.loop_user_records_users_sql: the widest set any staging
     script reads (the dose classifier's three routes and the two source
     markers the total daily dose export reads on its own). Every row of the
     raw table whose user is in that set is copied with every column, as it
     is: no deduplication, no column left out, no type changed. A staging
     script therefore reads from the copy exactly the rows it read from the
     raw table for those users. The join is null-safe, so the records with no
     user id are copied when one of them satisfies a route, as a script with
     no join to the day table would have read them.
  2. jaeb_user_link. One partner identifier per user, with exactly the query
     cohort_constants.jaeb_link_sql gives, on the RAW table: its tie-break
     ranks the users of a partner identifier across every donor, so it cannot
     be computed from the copy. export_stable_cohort.py and
     export_autobolus_durability.py read this table.

Built only when something changed
  Each table carries, as table properties, the version of each source table it
  was built from and a hash of the query that built it. A source table's
  version is the version of its latest data-changing operation in the Delta
  history (DESCRIBE HISTORY); the maintenance Databricks runs on its own
  schedule (MAINTENANCE_OPERATIONS) leaves the rows as they are and is passed
  over, and any operation not on that list counts as a change. On a later run
  a table is kept when it exists and every recorded value matches, and is
  rebuilt otherwise. It is also rebuilt when a history cannot be read (the
  source is not a Delta table, or the reader lacks the privilege), when the
  retained history holds no data-changing operation to name a version by, and
  when `force` is true. FORCE_EXTRACT is the same switch for the staging
  driver and the Run button.

What is produced
  dev.fda_510k_rwd.loop_user_records   the raw table's rows and columns, for the Loop users
  dev.fda_510k_rwd.jaeb_user_link      _userId, jaeb_pt_id

run() returns {"built", "source_version", "reason"} for loop_user_records,
with the same facts for the link table under "jaeb_user_link".

Run (Databricks Run button):
  data_staging/export_loop_user_records.py
"""

import argparse
import hashlib
import os
import sys

try:
    _HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook-view of a .py file doesn't define __file__.
    _HERE = os.path.join(
        os.environ.get(
            "FDA_RWD_ROOT",
            "/Workspace/Users/mark.connolly@tidepool.org/data-science-insights/FDA_real_world_data",
        ),
        "data_staging",
    )
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from cohort_constants import (  # noqa: E402
    JAEB_USER_LINK_TABLE,
    LOOP_USER_RECORDS_TABLE,
    RAW_DEVICE_DATA_TABLE,
    jaeb_link_sql,
    loop_user_records_users_sql,
)

# The partner study's table of upload ids and participant ids, the link
# table's second source.
JAEB_UPLOAD_TABLE = "dev.default.jaeb_upload_to_userid"

# Set to True to rebuild both tables whatever the source versions say (MC,
# 2026-12-04). The staging driver and the Run button read it.
FORCE_EXTRACT = False

# Delta history operations that rewrite or describe a table's files and leave
# its rows as they are: file compaction and clean-up, statistics, and table
# properties. The list of production_runs/vintage_history.py with the
# statistics and property operations added. An operation not listed here
# counts as a change to the data, so an unfamiliar one rebuilds the copy.
MAINTENANCE_OPERATIONS = (
    "OPTIMIZE",
    "VACUUM START",
    "VACUUM END",
    "ANALYZE",
    "SET TBLPROPERTIES",
)

# The only DESCRIBE HISTORY columns read; who made a commit is never read.
HISTORY_COLUMNS = ("version", "operation")

# The table properties a built table carries: the hash of the query that
# built it, and one source version per source table, named by the source's
# role ("raw", "jaeb").
PROPERTY_PREFIX = "fda_510k_rwd"
DEFINITION_HASH_PROPERTY = f"{PROPERTY_PREFIX}.definition_hash"
# Written in place of a version that could not be read; it matches no version.
UNKNOWN_VERSION = "unknown"

LOG_LABEL = "[loop user records]"


def source_version_property(role):
    """The table property that records the version of the source in `role`."""
    return f"{PROPERTY_PREFIX}.{role}_source_version"


def definition_hash(select_sql):
    """A hash of the query that builds a table, so a change to the query (the
    user-set definition, a source table's name) rebuilds the table."""
    return hashlib.sha256(select_sql.encode("utf-8")).hexdigest()


def loop_user_records_select_sql(raw_device_data_table):
    """The query of loop_user_records: every row and every column of the raw
    table whose user is a Loop user. The semi join keeps each raw row once
    however many routes its user satisfies, and `<=>` matches a missing user
    id to a missing user id."""
    return f"""
    SELECT device_data.*
    FROM {raw_device_data_table} device_data
    LEFT SEMI JOIN ({loop_user_records_users_sql(raw_device_data_table)}
    ) loop_users
      ON device_data._userId <=> loop_users._userId
    """


def latest_data_version(spark, table):
    """The version of `table`'s latest data-changing operation, from its Delta
    history, as (version, why). The version is None when it cannot be named,
    and `why` then says so: the history cannot be read, or it retains no
    data-changing operation."""
    try:
        commits = spark.sql(f"DESCRIBE HISTORY {table}").select(*HISTORY_COLUMNS).collect()
    except Exception as error:  # noqa: BLE001  (any failure to read the history means: rebuild)
        return None, f"the history of {table} cannot be read ({type(error).__name__})"
    data_versions = [int(commit["version"]) for commit in commits if commit["operation"] not in MAINTENANCE_OPERATIONS]
    if not data_versions:
        return None, f"the retained history of {table} holds no data-changing operation"
    return max(data_versions), None


def read_recorded_properties(spark, table):
    """The table properties of `table` as {key: value}, or None when the table
    does not exist or its properties cannot be read."""
    try:
        if not spark.catalog.tableExists(table):
            return None
        return {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    except Exception:  # noqa: BLE001  (unreadable properties mean: rebuild)
        return None


def decide(recorded_properties, source_versions, current_definition_hash, force=False):
    """Whether a table is rebuilt, as (build, reason). Pure: no Spark.

    `recorded_properties` is the existing table's properties, None when the
    table does not exist. `source_versions` is {role: (table, version, why)}
    as latest_data_version gives them. The table is kept only when it exists,
    every source's version is known and equals the recorded one, and the
    query's hash equals the recorded one."""
    if force:
        return True, "a rebuild was forced"
    for role, (table, version, why) in source_versions.items():
        if version is None:
            return True, why
    if recorded_properties is None:
        return True, "the table does not exist yet"
    if recorded_properties.get(DEFINITION_HASH_PROPERTY) != current_definition_hash:
        return True, "the query that builds the table has changed"
    for role, (table, version, why) in source_versions.items():
        recorded_version = recorded_properties.get(source_version_property(role))
        if recorded_version != str(version):
            return True, f"{table} is at version {version} and the table was built from version {recorded_version}"
    unchanged = " and ".join(f"{table} is unchanged at version {version}" for table, version, _ in source_versions.values())
    return False, unchanged


def build_if_changed(spark, output_table, select_sql, source_tables, force=False):
    """Build `output_table` from `select_sql` unless it is up to date.

    `source_tables` is {role: table}; the first role is the one whose version
    the result reports. The versions are read before the build, so a write to
    a source during the build leaves the recorded version behind the source's
    and the next run rebuilds. Returns {"built", "source_version", "reason"}."""
    source_versions = {role: (table, *latest_data_version(spark, table)) for role, table in source_tables.items()}
    current_hash = definition_hash(select_sql)
    build, reason = decide(read_recorded_properties(spark, output_table), source_versions, current_hash, force)
    first_version = next(iter(source_versions.values()))[1]
    if not build:
        print(f"{LOG_LABEL} {reason}; {output_table} is kept")
        return {"built": False, "source_version": first_version, "reason": reason}

    print(f"{LOG_LABEL} building {output_table}: {reason}")
    properties = {DEFINITION_HASH_PROPERTY: current_hash}
    for role, (table, version, why) in source_versions.items():
        properties[source_version_property(role)] = UNKNOWN_VERSION if version is None else str(version)
    property_list = ", ".join(f"'{key}' = '{value}'" for key, value in properties.items())
    spark.sql(f"""
    --begin-sql
    CREATE OR REPLACE TABLE {output_table}
    TBLPROPERTIES ({property_list})
    AS {select_sql}
    ;
    """)
    print(f"{LOG_LABEL} {output_table} written")
    return {"built": True, "source_version": first_version, "reason": reason}


def build_loop_user_records(spark, output_table=LOOP_USER_RECORDS_TABLE, input_table=RAW_DEVICE_DATA_TABLE, force=False):
    """Stage 1: every record of every Loop user, from the raw table."""
    return build_if_changed(spark, output_table, loop_user_records_select_sql(input_table), {"raw": input_table}, force)


def build_jaeb_user_link(
    spark,
    output_table=JAEB_USER_LINK_TABLE,
    input_table=RAW_DEVICE_DATA_TABLE,
    jaeb_table=JAEB_UPLOAD_TABLE,
    force=False,
):
    """Stage 2: one partner identifier per user, from the raw table and the
    partner study's upload table, with cohort_constants.jaeb_link_sql as it
    is. Rebuilt when either source has changed."""
    return build_if_changed(spark, output_table, jaeb_link_sql(jaeb_table, input_table),
                            {"raw": input_table, "jaeb": jaeb_table}, force)


def run(
    spark,
    output_table=LOOP_USER_RECORDS_TABLE,
    input_table=RAW_DEVICE_DATA_TABLE,
    force=False,
    jaeb_link_table=JAEB_USER_LINK_TABLE,
    jaeb_table=JAEB_UPLOAD_TABLE,
):
    """Build both tables, each only when its sources or its query changed
    (always with `force`). Returns the loop_user_records result with the link
    table's under "jaeb_user_link"."""
    result = build_loop_user_records(spark, output_table=output_table, input_table=input_table, force=force)
    result["jaeb_user_link"] = build_jaeb_user_link(
        spark, output_table=jaeb_link_table, input_table=input_table, jaeb_table=jaeb_table, force=force)
    return result


if __name__ == "__main__":
    spark = spark  # type: ignore[name-defined]  # noqa: F841

    _parser = argparse.ArgumentParser()
    _parser.add_argument("--input_table", default=RAW_DEVICE_DATA_TABLE)
    _parser.add_argument("--output_table", default=LOOP_USER_RECORDS_TABLE)
    _parser.add_argument("--jaeb_table", default=JAEB_UPLOAD_TABLE)
    _parser.add_argument("--jaeb_link_table", default=JAEB_USER_LINK_TABLE)
    _parser.add_argument("--force", action="store_true", default=FORCE_EXTRACT)
    _args, _ = _parser.parse_known_args()
    run(
        spark,
        output_table=_args.output_table,
        input_table=_args.input_table,
        force=_args.force,
        jaeb_link_table=_args.jaeb_link_table,
        jaeb_table=_args.jaeb_table,
    )
