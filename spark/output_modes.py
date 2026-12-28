"""
Part 4: try the output modes and sinks on the three windowed counts.

1. Console sink: every window type with append, update and complete.
2. Parquet sink: every window type with append, then the two other modes once.

Each query reads the "events" topic from the start, processes what is already
there, and stops. A summary at the end shows how many rows were written in each
micro-batch, or the error when Spark rejects a combination.
"""

import os
import tempfile
from datetime import datetime

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame

from streaming_app import (
    add_rejection_reason,
    count_per_window,
    create_spark_session,
    parse_events,
    read_events,
    select_valid,
    window_types,
)

OUTPUT_MODES = ["append", "update", "complete"]
CONSOLE_ROWS = 3

# A new folder for each run: files and checkpoints of two runs must not be mixed.
RUN_ID = datetime.now().strftime("run_%Y%m%d_%H%M%S")
OUTPUT_DIR = os.path.join(os.getenv("OUTPUT_ROOT", "output"), RUN_ID)


def run_query(counts: DataFrame, name: str, output_mode: str, sink: str, options: dict) -> str:
    """Run one query until all available data is processed, and describe the result."""
    print(f"\n===== {name}: sink={sink}, mode={output_mode} =====")
    try:
        query = (
            counts.writeStream.queryName(name)
            .format(sink)
            .outputMode(output_mode)
            .options(**options)
            # Every query is distinct, so every query has its own checkpoint.
            .option("checkpointLocation", tempfile.mkdtemp(prefix=f"{name}_"))
            # Process the existing messages in several micro-batches, then stop.
            .trigger(availableNow=True)
            .start()
        )
    except AnalysisException as error:
        message = str(error).splitlines()[0]
        print(message)
        return f"REJECTED: {message}"

    query.awaitTermination()
    if sink == "console":
        rows = [progress["sink"]["numOutputRows"] for progress in query.recentProgress]
        return f"OK, rows per batch: {rows}"
    return "OK"


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    valid_events = select_valid(add_rejection_reason(parse_events(read_events(spark))))
    counts = {
        name: count_per_window(valid_events, window) for name, window in window_types().items()
    }
    summary = []

    for window_name, windowed_counts in counts.items():
        for mode in OUTPUT_MODES:
            result = run_query(
                windowed_counts,
                f"{window_name}_{mode}_console",
                mode,
                "console",
                {"numRows": CONSOLE_ROWS, "truncate": False},
            )
            summary.append((window_name, "console", mode, result))

    parquet_runs = [(window_name, "append") for window_name in counts]
    parquet_runs += [("tumbling", "update"), ("tumbling", "complete")]
    for window_name, mode in parquet_runs:
        path = os.path.join(OUTPUT_DIR, f"{window_name}_{mode}")
        result = run_query(
            counts[window_name], f"{window_name}_{mode}_parquet", mode, "parquet", {"path": path}
        )
        if result == "OK":
            # Read the files back with a normal (non-streaming) query.
            written = spark.read.parquet(path)
            written.orderBy("window_start", "device_id").show(CONSOLE_ROWS, truncate=False)
            result = f"OK, {written.count()} rows in {path}"
        summary.append((window_name, "parquet", mode, result))

    print("\n===== Summary =====")
    for window_name, sink, mode, result in summary:
        print(f"{window_name:<9} {sink:<8} {mode:<9} {result}")

    spark.stop()


if __name__ == "__main__":
    main()
