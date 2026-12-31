## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

# schema of the json events sent by producer
EVENT_SCHEMA = StructType([
    StructField("transaction_id", IntegerType()),
    StructField("user_id", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("timestamp", StringType()),
])


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = SparkSession.builder.appName("KafkaToSparkLab").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")



    # TODO 3: Define Kafka connection parameters
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
    topic = "transactions-stream"


    # TODO 4: Read data from Kafka as a streaming DataFrame
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


    # TODO 5: Inspect the schema of the streaming DataFrame
    raw.printSchema()



    # TODO 6: Convert the Kafka message value from bytes to string
    events = (
        raw.selectExpr("CAST(value AS STRING) AS json")
        .select(from_json(col("json"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
    )


    # TODO 7: Apply a simple transformation
    big = events.filter(col("amount") > 300)
  


    # TODO 8: Write the streaming output
    console_query = (
        big.writeStream.format("console")
        .outputMode("append")
        .option("truncate", False)
        .trigger(processingTime="5 seconds")
        .start()
    )
    file_query = (
        big.writeStream.format("parquet")
        .outputMode("append")
        .option("path", "/app/output/big_transactions")
        .option("checkpointLocation", "/app/checkpoints/big_transactions")
        .start()
    )
    memory_query = (
        big.writeStream.format("memory")
        .queryName("big_transactions")
        .outputMode("append")
        .start()
    )


    # TODO 9: Keep the streaming query running
    try:
        while True:
            time.sleep(10)
            spark.sql(
                "SELECT COUNT(*) AS n, ROUND(SUM(amount), 2) AS total FROM big_transactions"
            ).show()
    except KeyboardInterrupt:
        print("Stopping...")
    finally:
    # TODO 10: Gracefully stop the Spark session
        for query in spark.streams.active:
            query.stop()
        spark.stop()



if __name__ == "__main__":
    main()
