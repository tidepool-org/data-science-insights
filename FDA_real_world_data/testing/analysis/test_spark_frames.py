"""Offline test of utils.spark_frames.to_pandas: a Spark table's pandas form carries no attrs.

A stand-in for a Spark DataFrame returns, from toPandas, a frame whose attrs hold metrics, as Spark
Connect's does. to_pandas must return the same rows with an empty attrs, so that a selection or a
column taken from it has none to copy.
"""

import os
import sys

import pandas as pd

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..", "..", "analysis")))
sys.path.insert(0, os.path.normpath(os.path.join(_here, "..")))
from offline_test_helpers import run_tests  # noqa: E402
from utils.spark_frames import to_pandas  # noqa: E402


class SparkConnectFrameStandIn:
    """Answers toPandas as Spark Connect does: the rows, with the query's metrics in attrs."""

    def toPandas(self):
        frame = pd.DataFrame({"_userId": ["a", "a", "b"], "tir": [70.0, 80.0, 60.0]})
        frame.attrs["metrics"] = [{"name": "rows", "value": 3}]
        frame.attrs["observed_metrics"] = []
        return frame


def test_the_frame_keeps_its_rows_and_loses_its_attrs():
    frame = to_pandas(SparkConnectFrameStandIn())
    assert frame.attrs == {}, frame.attrs
    assert list(frame["tir"]) == [70.0, 80.0, 60.0], frame


def test_a_selection_and_a_column_carry_no_attrs():
    frame = to_pandas(SparkConnectFrameStandIn())
    one_user = frame[frame["_userId"] == "a"]
    assert one_user.attrs == {} and one_user["tir"].attrs == {}, (one_user.attrs, one_user["tir"].attrs)


if __name__ == "__main__":
    run_tests([
        test_the_frame_keeps_its_rows_and_loses_its_attrs,
        test_a_selection_and_a_column_carry_no_attrs,
    ], "test_spark_frames")
