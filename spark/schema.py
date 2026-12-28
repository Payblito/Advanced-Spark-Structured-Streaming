"""
This file defines the expected schema of the streaming JSON events.

It is used in streaming_app.py to:
- Parse raw JSON messages
- Enable event-time processing
- Detect malformed or incomplete records
"""

from pyspark.sql.types import StringType, StructField, StructType

# Spark fills this column with the original text when the JSON cannot be parsed.
CORRUPT_RECORD_COLUMN = "_corrupt_record"

# event_time and temperature are read as strings on purpose. The dataset contains
# temperatures such as 37.72, "37.53" and "hot". With DoubleType, Spark would turn
# both strings into null, and we could not tell a usable number written as text
# from a wrong value or a missing field. The conversion is done in streaming_app.py.
RAW_EVENT_SCHEMA = StructType(
    [
        StructField("device_id", StringType()),
        StructField("event_time", StringType()),
        StructField("temperature", StringType()),
        StructField("country", StringType()),
        StructField(CORRUPT_RECORD_COLUMN, StringType()),
    ]
)
