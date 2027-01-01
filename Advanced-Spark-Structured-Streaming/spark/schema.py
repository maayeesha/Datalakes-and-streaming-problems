"""
This file defines the expected schema of the streaming JSON events.

You will use this schema in streaming_app.py to:
- Parse raw JSON messages
- Enable event-time processing
- Detect malformed or incomplete records
"""
"""
Expected schema of the streaming JSON events.

temperature and event_time are read as text (StringType) and converted later because the data mixes numbers, numbers in quotes ("37.53") and words ("hot").
"""
from pyspark.sql.types import StructType, StructField, StringType

EVENT_SCHEMA = StructType([
    StructField("device_id", StringType()),
    StructField("event_time", StringType()),
    StructField("temperature", StringType()),
    StructField("country", StringType()),
])