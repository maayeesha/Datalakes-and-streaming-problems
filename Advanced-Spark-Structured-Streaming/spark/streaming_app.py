# Write your streaming app code here

from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, from_json, to_timestamp, when, trim,
                                   window, session_window, count, avg, round)

from schema import EVENT_SCHEMA

KAFKA_BOOTSTRAP = "kafka:29092"
TOPIC = "sensor-events"

WATERMARK_DELAY = "10 minutes"    # same delay for the three window types
TUMBLING_SIZE = "5 minutes"
SLIDING_SIZE = "5 minutes"
SLIDE = "1 minute"
SESSION_GAP = "2 minutes"

spark = SparkSession.builder.appName("AdvancedStreamingLab").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Read the raw events from Kafka
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
    .selectExpr("CAST(value AS STRING) AS raw")
)

# 2. Parse the JSON with the explicit schema and convert the types
parsed = (
    raw.withColumn("data", from_json(col("raw"), EVENT_SCHEMA))
    .select("raw", "data.*")
    .withColumn("event_ts", to_timestamp(col("event_time")))
    .withColumn("temp", col("temperature").cast("double"))
)

# 3. Validation rules
reason = (
    when(col("device_id").isNull() & col("event_time").isNull(), "malformed JSON or unexpected structure")
    .when(col("device_id").isNull() | (trim(col("device_id")) == ""), "missing device_id")
    .when(col("event_ts").isNull(), "missing or invalid event_time")
    .when(col("temperature").isNull(), "missing temperature")
    .when(col("temp").isNull(), "temperature is not a number")
    .when(col("temp") == -999, "sensor error value -999")
    .when((col("temp") < -50) | (col("temp") > 60), "temperature out of range")
)
checked = parsed.withColumn("reason", reason)

invalid = checked.filter(col("reason").isNotNull()).select("raw", "reason")
valid = checked.filter(col("reason").isNull()).select("device_id", "event_ts", "temp")

# 4. Event time + watermark
valid = valid.withWatermark("event_ts", WATERMARK_DELAY)

# 5. Three windowed aggregations (stateful)
def count_and_avg(grouped):
    return grouped.agg(count("*").alias("events"), round(avg("temp"), 2).alias("avg_temp"))

tumbling = count_and_avg(valid.groupBy(window("event_ts", TUMBLING_SIZE), "device_id"))
sliding = count_and_avg(valid.groupBy(window("event_ts", SLIDING_SIZE, SLIDE), "device_id"))
session = count_and_avg(valid.groupBy(session_window("event_ts", SESSION_GAP), "device_id"))

# 6. Sinks- one checkpoint location per query
invalid_console = (
    invalid.writeStream.format("console").outputMode("append")
    .option("truncate", False).option("numRows", 10)
    .option("checkpointLocation", "/app/checkpoints/invalid_console")
    .start()
)
invalid_files = (
    invalid.writeStream.format("json").outputMode("append")
    .option("path", "/app/output/invalid")
    .option("checkpointLocation", "/app/checkpoints/invalid_files")
    .start()
)
tumbling_query = (
    tumbling.writeStream.format("console").outputMode("update") #changed from "update" to "append" for 3rd run, to "complete" for 4th run
    .option("truncate", False).option("numRows", 2000)
    .option("checkpointLocation", "/app/checkpoints/tumbling")
    .start()
)
sliding_query = (
    sliding.writeStream.format("console").outputMode("update") #changed from "update" to "append" for 3rd run
    .option("truncate", False).option("numRows", 2000)
    .option("checkpointLocation", "/app/checkpoints/sliding")
    .start()
)
session_query = (
    session.writeStream.format("console").outputMode("append") #changed from "append" to "update" for 5th run
    .option("truncate", False).option("numRows", 2000)
    .option("checkpointLocation", "/app/checkpoints/session")
    .start()
)

spark.streams.awaitAnyTermination()