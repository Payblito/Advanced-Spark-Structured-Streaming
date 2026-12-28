"""
Part 1: read JSON events from Kafka, validate them, and split them into
a valid stream and an invalid stream.
Part 2: count valid events per device in event-time windows, with a watermark.
Part 3: compare tumbling, sliding and session windows on the same events.

    events (Kafka) -> parse -> validate -+-> events_valid   (Kafka)
                                         +-> events_invalid (Kafka)
                                         +-> valid events -> watermark
                                             -> windowed count
                                             -> counts_tumbling, counts_sliding,
                                                counts_session (Kafka)
"""

import os

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from schema import CORRUPT_RECORD_COLUMN, RAW_EVENT_SCHEMA

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", "checkpoints")

INPUT_TOPIC = "events"
VALID_TOPIC = "events_valid"
INVALID_TOPIC = "events_invalid"
TUMBLING_TOPIC = "counts_tumbling"
SLIDING_TOPIC = "counts_sliding"
SESSION_TOPIC = "counts_session"

# At most this many Kafka messages per micro-batch. The watermark only moves
# between batches, so fixed batches make the late-event experiment repeatable.
MAX_EVENTS_PER_BATCH = 100

WATERMARK_DELAY = "10 minutes"
WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"
# After changing the gap, start from new checkpoints: the saved sessions were
# built with the old one.
SESSION_GAP = os.getenv("SESSION_GAP", "2 minutes")

# Plausible range in degrees Celsius. It also excludes -999, a common
# "sensor error" code found in the dataset.
MIN_TEMPERATURE = -50.0
MAX_TEMPERATURE = 100.0

# By default, to_json() cuts timestamps to milliseconds. Keep the microseconds.
JSON_OPTIONS = {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"}


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("advanced-structured-streaming")
        # Timestamps in the dataset have no time zone: we treat them as UTC.
        .config("spark.sql.session.timeZone", "UTC")
        # The default (200) creates far too many tiny tasks for this dataset.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_events(spark: SparkSession) -> DataFrame:
    """Read the raw Kafka messages as an unbounded DataFrame."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        # Only used on the first run; later runs resume from the checkpoint.
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_EVENTS_PER_BATCH)
        .load()
    )


def parse_events(kafka_events: DataFrame) -> DataFrame:
    """Decode the JSON payload and convert each field to its final type."""
    raw = kafka_events.select(
        F.col("value").cast("string").alias("raw_payload"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    decoded = raw.withColumn(
        "json",
        F.from_json(
            "raw_payload",
            RAW_EVENT_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN,
            },
        ),
    )
    return decoded.select(
        "raw_payload",
        "kafka_offset",
        "kafka_timestamp",
        (F.col("json").isNull() | F.col(f"json.{CORRUPT_RECORD_COLUMN}").isNotNull()).alias(
            "is_malformed"
        ),
        F.col("json.device_id").alias("device_id"),
        F.col("json.event_time").alias("raw_event_time"),
        F.col("json.temperature").alias("raw_temperature"),
        F.col("json.country").alias("country"),
        # An impossible conversion gives null instead of stopping the query.
        F.expr("try_cast(json.event_time AS TIMESTAMP)").alias("event_time"),
        F.expr("try_cast(json.temperature AS DOUBLE)").alias("temperature"),
    )


def add_rejection_reason(events: DataFrame) -> DataFrame:
    """Add rejection_reason: null for a valid event, else the broken rules."""
    device_id_missing = F.col("device_id").isNull() | (F.trim("device_id") == "")
    event_time_missing = F.col("raw_event_time").isNull()
    event_time_invalid = F.col("raw_event_time").isNotNull() & F.col("event_time").isNull()
    temperature_missing = F.col("raw_temperature").isNull()
    temperature_not_numeric = (
        F.col("raw_temperature").isNotNull() & F.col("temperature").isNull()
    )
    temperature_out_of_range = ~F.col("temperature").between(MIN_TEMPERATURE, MAX_TEMPERATURE)

    # when() without otherwise() gives null, and concat_ws() skips nulls,
    # so only the broken rules remain in the final text.
    broken_rules = F.concat_ws(
        ",",
        F.when(device_id_missing, "MISSING_DEVICE_ID"),
        F.when(event_time_missing, "MISSING_EVENT_TIME"),
        F.when(event_time_invalid, "INVALID_EVENT_TIME"),
        F.when(temperature_missing, "MISSING_TEMPERATURE"),
        F.when(temperature_not_numeric, "TEMPERATURE_NOT_NUMERIC"),
        F.when(temperature_out_of_range, "TEMPERATURE_OUT_OF_RANGE"),
    )
    return events.withColumn(
        "rejection_reason",
        F.when(F.col("is_malformed"), "MALFORMED_JSON").when(broken_rules != "", broken_rules),
    )


def select_valid(events: DataFrame) -> DataFrame:
    return events.where(F.col("rejection_reason").isNull()).select(
        "device_id", "event_time", "temperature", "country"
    )


def select_invalid(events: DataFrame) -> DataFrame:
    return events.where(F.col("rejection_reason").isNotNull()).select(
        "raw_payload", "rejection_reason", "kafka_offset", "kafka_timestamp"
    )


def window_types() -> dict[str, Column]:
    """The three window types compared in the lab."""
    return {
        "tumbling": F.window("event_time", WINDOW_DURATION),
        "sliding": F.window("event_time", WINDOW_DURATION, SLIDE_DURATION),
        "session": F.session_window("event_time", SESSION_GAP),
    }


def count_per_window(valid_events: DataFrame, window: Column) -> DataFrame:
    """Count events per device and per event-time window of the given type."""
    return (
        # The watermark must be set before the aggregation, on the same column.
        valid_events.withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(window.alias("window"), "device_id")
        .agg(F.count("*").alias("event_count"))
        .select(
            "device_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "event_count",
        )
    )


class WatermarkLogger(StreamingQueryListener):
    """Print the watermark and the state size after each windowed micro-batch."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        progress = event.progress
        if "watermark" not in progress.eventTime:
            return  # this query does not use a watermark
        state = progress.stateOperators[0]
        print(
            f"[watermark] query={progress.name} batch={progress.batchId} "
            f"input={progress.numInputRows} "
            f"max_event_time={progress.eventTime.get('max', '-')} "
            f"watermark={progress.eventTime['watermark']} "
            # Counted after pre-aggregation: (window, device) groups, not events.
            f"late_groups_dropped={state.numRowsDroppedByWatermark} "
            f"windows_in_state={state.numRowsTotal}"
        )

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def write_to_kafka(events: DataFrame, topic: str, query_name: str, output_mode: str = "append"):
    """Start a query that writes each row to Kafka as one JSON message."""
    return (
        events.select(F.to_json(F.struct("*"), JSON_OPTIONS).alias("value"))
        .writeStream.queryName(query_name)
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", topic)
        # Each query needs its own checkpoint to track its own progress.
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/{query_name}")
        .outputMode(output_mode)
        .start()
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    spark.streams.addListener(WatermarkLogger())

    events = add_rejection_reason(parse_events(read_events(spark)))
    valid_events = select_valid(events)

    write_to_kafka(valid_events, VALID_TOPIC, "valid_events")
    write_to_kafka(select_invalid(events), INVALID_TOPIC, "invalid_events")

    # Same events, key, aggregation and watermark: only the window type changes.
    counts = {
        name: count_per_window(valid_events, window) for name, window in window_types().items()
    }

    # "update": after each batch, write only the counts that changed.
    write_to_kafka(counts["tumbling"], TUMBLING_TOPIC, "tumbling_counts", "update")
    write_to_kafka(counts["sliding"], SLIDING_TOPIC, "sliding_counts", "update")
    # Spark rejects "update" for session windows. "append" writes each session
    # once, after the watermark has passed its end.
    write_to_kafka(counts["session"], SESSION_TOPIC, "session_counts", "append")

    # Keep the application alive until one of the queries stops or fails.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
