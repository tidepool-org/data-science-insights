"""Offline test of the test catalog's redirect map (testing/integration/run_pipeline.py; no Spark).

RedirectingSpark sends a query's production table names to the test tables by
plain text substitution, one name at a time, so a production name that occurs
inside another name could be rewritten in the wrong place. The tests check
that no name of the map can be half-replaced, that the check itself catches a
name that could be, and that the copy of the Loop users' records, the link
table, and the raw table each go to their own test table whatever stands
beside them in the query.

Run locally:
  python testing/integration/test_redirect_map_offline.py
"""

import os
import sys

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "data_staging")))
sys.path.insert(0, _here)

import cohort_constants  # type: ignore # noqa: E402
import run_pipeline  # type: ignore # noqa: E402
from offline_test_helpers import run_tests  # noqa: E402


class EchoSpark:
    """Returns the query it is given, so a test reads what the redirect sent."""

    def sql(self, query):
        return query

    def table(self, name):
        return name


def test_no_name_of_the_map_can_be_half_replaced():
    assert run_pipeline.half_replaced_names(run_pipeline.PROD_TO_TEST) == []


def test_the_check_catches_a_name_inside_another():
    inside_a_production_name = {"dev.s.loop_user": "dev.s.test_loop_user",
                                "dev.s.loop_user_records": "dev.s.test_loop_user_records"}
    assert run_pipeline.half_replaced_names(inside_a_production_name) == [("dev.s.loop_user", "dev.s.loop_user_records")]
    inside_a_test_name = {"dev.s.records": "dev.t.records", "dev.s.raw": "dev.s.records_of_the_test"}
    assert run_pipeline.half_replaced_names(inside_a_test_name) == [("dev.s.records", "dev.s.records_of_the_test")]


def test_the_new_tables_and_the_raw_table_go_to_their_own_test_tables():
    redirected = run_pipeline.RedirectingSpark(EchoSpark())
    tables = run_pipeline.TABLES
    assert redirected.table(cohort_constants.LOOP_USER_RECORDS_TABLE) == tables["loop_user_records"]
    assert redirected.table(cohort_constants.JAEB_USER_LINK_TABLE) == tables["jaeb_user_link"]
    assert redirected.table(cohort_constants.RAW_DEVICE_DATA_TABLE) == tables["bddp"]
    assert redirected.table(cohort_constants.DEVICE_DATA_TABLE) in (tables["loop_user_records"], tables["bddp"])
    query = (f"SELECT * FROM {cohort_constants.LOOP_USER_RECORDS_TABLE} a "
             f"JOIN {cohort_constants.JAEB_USER_LINK_TABLE} b JOIN dev.default.jaeb_upload_to_userid c "
             f"JOIN {cohort_constants.RAW_DEVICE_DATA_TABLE} d JOIN dev.fda_510k_rwd.loop_recommendations e")
    assert redirected.sql(query) == (
        f"SELECT * FROM {tables['loop_user_records']} a JOIN {tables['jaeb_user_link']} b "
        f"JOIN {tables['jaeb_link']} c JOIN {tables['bddp']} d JOIN {tables['loop_recommendations']} e")
    # each test name is distinct, so the two link tables and the two device-data tables stay apart
    assert len({tables["loop_user_records"], tables["bddp"], tables["jaeb_user_link"], tables["jaeb_link"]}) == 4


def test_the_harness_builds_the_copy_and_reads_it_where_the_staging_does():
    with open(os.path.join(_here, "run_pipeline.py")) as handle:
        source = handle.read()
    assert "export_loop_user_records.run(" in source and "force=True" in source
    assert 'device_data = TABLES["loop_user_records"] if cohort_constants.READ_LOOP_USER_RECORDS else TABLES["bddp"]' in source
    # the raw fixture is read by its builder and by the copy's build, and by nothing else
    assert source.count('input_table=TABLES["bddp"]') == 1 and 'bddp_table=TABLES["bddp"]' not in source
    assert source.count('jaeb_link_table=TABLES["jaeb_user_link"]') == 3, "the copy's build, the stable cohort, the durability table"
    assert {"loop_user_records", "jaeb_user_link"} <= set(run_pipeline.TERMINAL_TABLES)


if __name__ == "__main__":
    run_tests([
        test_no_name_of_the_map_can_be_half_replaced,
        test_the_check_catches_a_name_inside_another,
        test_the_new_tables_and_the_raw_table_go_to_their_own_test_tables,
        test_the_harness_builds_the_copy_and_reads_it_where_the_staging_does,
    ], "test_redirect_map_offline")
