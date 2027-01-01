# Lab — Introduction to Spark Streaming

This lab is your **first hands-on introduction to Spark Structured Streaming**.

You will build a simple **Kafka → Spark Streaming pipeline** and apply basic transformations on streaming data.
The goal is to understand how Spark processes streams.


---

## Learning Objectives

By the end of this lab, you should be able to:

- Connect Spark Streaming to Kafka
- Read data continuously from a Kafka topic
- Understand what a streaming DataFrame is
- Apply simple transformations on streaming data
- Write streaming results to an output sink

---

## Concepts Covered

This lab focuses only on the following concepts:

- Kafka → Spark Streaming pipeline
- Spark Structured Streaming
- Streaming DataFrames
- Micro-batch execution model
- Basic transformations (`select`, `filter`)
- Writing streaming outputs


---

# Lab Overview

You will progressively build a streaming application that:

1. Reads events from a Kafka topic
2. Processes them using Spark Streaming
3. Writes the results continuously to an output sink

This lab builds directly on your previous Kafka labs.

---

## Requirements

Make sure you have:

- Docker
- Python 3.9+
- Kafka running via Docker
- Apache Spark available (local or Docker)

---

##  Lab Tasks

### 🔹 Task 1 — Start Kafka and Spark

- Start Kafka using Docker
- Start Spark
- Verify that both systems are running correctly

Goal: understand that **Kafka and Spark are two separate systems**.

---

### 🔹 Task 2 — Create a Spark Streaming Application

- Create a Spark session
- Configure Spark for streaming
- Prepare your application structure

Observe how Spark Streaming applications differ from batch applications.

---

### 🔹 Task 3 — Read Data from Kafka

- Connect Spark Streaming to a Kafka topic
- Read messages as a streaming DataFrame
- Inspect the schema of the streaming DataFrame

Key observation:
Kafka messages appear as rows with binary `key` and `value` columns.

---

### 🔹 Task 4 — Parse and Inspect the Stream

- Convert Kafka message values from bytes to strings
- Inspect incoming events
- Print the stream to the console

First insight:
Spark does not know or care where the data comes from once it is in a DataFrame.

---

### 🔹 Task 5 — Filter the Stream

- Apply one or more filter conditions
- Keep only events that match a criterion

Examples:
- Messages containing a specific keyword
- JSON events with a numeric field above a threshold

Key idea:
Transformations in Spark Streaming are the same as in batch Spark.

---

### 🔹 Task 6 — Write Streaming Results

- Write the processed stream to an output sink:
  - Console
  - Memory
  - File sink
- Observe continuous output over time

Notice how Spark processes data in **micro-batches**.

---

## My Solution

Pipeline: `data/transactions.csv` → `kafka/producer.py` (JSON events, key = user_id) to Kafka topic
`transactions-stream` → `spark_kafka_stream.py` (Spark 3.5.8 in Docker) → console, memory and Parquet sinks.
Original compose file used `bitnami/spark:3.5`, which is no longer available on Docker Hub, so I used the official `spark:3.5.8-python3` image, with Kafka on two listeners (`kafka:29092` for Spark inside Docker, `127.0.0.1:9092` for Python on Windows).

## My Observations
- The raw Kafka DataFrame has the columns key, value (binary), topic, partition, offset, timestamp, timestampType.The value must be converted to a string and parsed with `from_json` and an explicit schema
- Spark processed the stream in micro-batches every 5 seconds (Batch 0, 1, 2, ..), each containing only new events
- The memory sink reached 89 large transactions with a total of 34,902.55
- The file sink wrote Parquet files per micro-batch; the checkpoint folder stores the processed Kafka offsets

## Reflection Questions
- **How is Spark Streaming different from a Kafka consumer?** A consumer is a loop that I write to handle one message at a time. Spark runs a DataFrame query on the stream in micro-batches, and handles parallelism, state, checkpointing and output sinks for me.
- **What role does Kafka play in this pipeline?** It stores and delivers the events durably, in order per partition and lets them be replayed.
- **What role does Spark play?** It is the computation engine that parses, filters and transforms the events and writes results.
- **Why separate storage (Kafka) from computation (Spark)?** Because each system can scale and fail independently, several applications can read the same data and after a bug the data can be replayed into a fixed job within Kafka's retention window.