#  Part I — Kafka Streaming with CSV Data

This lab introduces **Kafka streaming using CSV data**.
CSV rows are streamed line by line and treated as individual Kafka messages.

Kafka does not interpret CSV structure — it only stores bytes.

---

##  Objectives

By the end of this lab, you should understand:

- How CSV data is streamed into Kafka
- How Kafka handles unstructured data
- How offsets and consumer groups work
- How partitions affect ordering and parallelism

---

##  Dataset

You are given a CSV file containing transaction data.

Tasks:
- Inspect the file
- Identify potential streaming issues
- Decide how each row maps to a Kafka message

---

## Tasks

### Task 1 — Kafka Setup
- Start Kafka using Docker
- Verify the broker is running

---

### Task 2 — Topic Design
- Design a topic for CSV streaming
- Choose:
  - Topic name
  - Number of partitions
- Justify your choices

---

### Task 3 — CSV Producer (Python)
- Implement a Python producer that:
  - Reads the CSV file
  - Sends **one row = one message**
  - Streams rows gradually (not all at once)

---

### Task 4 — CSV Consumer (Python)
- Implement a Python consumer that:
  - Reads messages from Kafka
  - Prints raw CSV rows
  - Tracks offsets

---

### Task 5 — Offsets & Replay
- Restart consumers
- Observe replay behavior
- Change consumer groups

---

### Task 6 — Consumer Groups
- Run multiple consumers in the same group
- Observe message distribution
- Increase partitions and repeat

---

### Task 7 — Ordering Guarantees
- Verify ordering within a partition
- Break ordering using multiple partitions
- Explain observed behavior

---

## Reflection Questions

- Why does Kafka not care about CSV structure?
- What problems arise from CSV in streaming systems?
- Why are offsets critical?

---

##  Deliverable
Submitted:
- Python producer and 

## My Observations

### Task 2: Topic design
Topic `transactions` with 3 partitions and replication factor 1 (single broker).
3 partitions let up to 3 consumers in one group work in parallel. Messages are keyed by `user_id`, so each user's transactions go to the same partition and stay in order.

### Task 5: Offsets and replay
- Restarting the consumer with the same `group_id` printed nothing, the group resumed from its committed offsets.
- With a new `group_id`, all messages were read again from the beginning.
- `kafka-consumer-groups --describe` shows each partition's committed offset, end offset and lag.
- Offsets did not start at 0, because messages from earlier runs were still stored. Reading does not delete data.

### Task 6: Consumer groups
- The first consumer received all partitions and read everything before the second one joined.
- With both consumers running before the producer started,each received different partitions.
- With more consumers than partitions,the extra consumer stayed idle.

### Task 7: Ordering
- The same user always went to the same partition (e.g. user 110 to partition 1).
- Inside a partition, offsets and each user's transactions were in order.
- Across partitions there was no global order, transaction 32 was printed before transaction 6.
- Partitions were unbalanced (108, 70 and 12 messages) because only a few keys hashed to partition 1.

## Reflection Questions
- **Why does Kafka not care about CSV structure?** Kafka only stores bytes. The producer and consumer decide what they mean.
- **What problems arise from CSV in streaming?** Each message has no field names or types, so a missing or extra column or a comma inside a value, silently breaks parsing.
- **Why are offsets critical?** They let a consumer resume after a restart, replay old data and measure how far behind it is (lag).
