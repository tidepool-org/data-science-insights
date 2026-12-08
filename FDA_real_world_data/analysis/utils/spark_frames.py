"""Spark tables to pandas frames, without the metadata Spark Connect attaches.

On Databricks serverless the Spark session is a Spark Connect client, and its toPandas puts the
query's execution metrics on the frame as `frame.attrs["metrics"]` and
`frame.attrs["observed_metrics"]` (pyspark/sql/connect/client/core.py). Since pandas 2.1, every
frame, column, and selection derived from a frame receives a deep copy of its attrs. An analysis
that builds many small objects, such as a loop over the users that selects each user's rows, then
spends most of its time copying the metrics: the windowed comparison of the PLN-1008 analysis 8.1
took 383 s on Databricks and 4 s on the laptop, and 9 s on Databricks once the same rows were
written to a CSV file and read back, which drops the attrs (time_nma_8_1_stages.py, 2026-12-07).
No analysis reads the attrs, so every conversion whose frame an analysis works on goes through
to_pandas. A conversion whose frame is only written to a file (the vintage snapshot, the analysis
bundle, the SQL exporter) keeps toPandas: one write copies the attrs once.
"""


def to_pandas(spark_frame):
    """The pandas form of a Spark DataFrame, with an empty attrs."""
    frame = spark_frame.toPandas()
    frame.attrs = {}
    return frame
