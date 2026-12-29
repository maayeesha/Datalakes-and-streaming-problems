#  Part II — Kafka Streaming with JSON Data

This lab builds on the CSV lab and introduces **structured JSON events**.

JSON is self-describing and closer to real-world streaming systems.

---

## Objectives

By the end of this lab, you should be able to:

- Stream structured JSON events
- Handle schema changes
- Design Kafka pipelines for real applications

---

## Tasks

### Task 1 — From CSV to JSON
- Convert CSV rows into JSON objects
- Decide field names and data types

---

### Task 2 — JSON Producer (Python)
- Implement a producer that:
  - Sends JSON messages
  - Ensures valid serialization
  - Handles malformed records

---

### Task 3 — JSON Consumer (Python)
- Parse JSON messages
- Extract fields
- Detect malformed events

---

### Task 4 — Schema Evolution
- Modify JSON structure
- Add and remove fields
- Observe consumer behavior

---

### Task 5 — Topic Derivation
- Create multiple topics:
  - Raw events
  - Filtered events
- Route messages accordingly

---

### Task 6 — Replay & Debugging
- Replay historical JSON data
- Debug incorrect events
- Use Kafka as an event log

---

##  Deliverable
Submitted:
- Updated producers and consumers

## Observations

### Task 1: From CSV to JSON
`producer_csv_to_json.py` converts each row of `transactions.csv` into a JSON event and sends it to `transactions_json`.
Schema decisions:
- Field names copy the CSV header: `transaction_id`, `user_id`, `amount`, `timestamp`.
- IDs are integers, `amount` is a float, and `timestamp` stays a string in `YYYY-MM-DD HH:MM:SS` format.
- The key is `user_id`, so each user's events stay in order inside one partition.

### Task 2: JSON producer
`producer_json.py` streams `2015-summary.json` to the `flights` topic, one JSON object per message, one per second.
Each line is parsed with `json.loads` inside `try/except`, so a malformed line is skipped instead of stopping the stream.
Messages are keyed by `ORIGIN_COUNTRY_NAME`. Every flight leaving the United States has the same key,
so all of them went to partition 0, which received far more messages than partitions 1 and 2.
A key with one very common value creates a "hot" partition.

### Task 3: JSON consumer
The value deserializer only decodes bytes to text; JSON parsing happens inside the loop with `try/except`.
A malformed message (`THIS_IS_NOT_JSON`) was printed as `[MALFORMED]` and skipped, and the consumer kept running.
If parsing happened inside the deserializer, one bad message would crash the consumer.

### Task 4: Schema evolution
Test events were sent with the console producer:
- Extra field (`"airline": "AF"`): processed normally. The consumer ignored the extra field, and it was kept in the filtered topic.
- Missing field (no `DEST_COUNTRY_NAME`): printed as `Spain -> None` with no crash, because fields are read with `.get()`.
Using `event['DEST_COUNTRY_NAME']` would have crashed with a `KeyError`.
- Consumers must tolerate added or missing fields; otherwise any schema change by the producer breaks them.

### Task 5: Topic derivation
The consumer reads raw events from `flights` and re-publishes events with `count >= 100` to `flights_filtered`.
The console consumer on `flights_filtered` showed only flights with a count of at least 100 (e.g. Canada → United States, 8483).
Some events appeared several times in `flights_filtered`, because the producer was run more than once and old events were reprocessed.
Derived topics inherit duplicates from replays: this is at-least-once behaviour.

### Task 6: Replay and debugging
- After a restart, the consumer resumed from its committed offsets (partition 0 continued at offset 333) instead of re-reading everything.
- `kafka-consumer-groups --reset-offsets --to-earliest --execute` moved `flights-group` back to offset 0 on all three partitions, so the whole history could be read again.
- A bug in my consumer (wrong indentation) made it read and commit every message without processing it. After the fix, a new group ID let me reprocess all the messages. Because Kafka keeps the data, a broken consumer can be fixed and re-run.

## Reflection Questions
- **Why is JSON better than CSV for streaming?** Each event carries its field names and basic types, so consumers read fields by name and can detect missing ones, instead of relying on column positions.

- **What problems does schema evolution introduce?** When fields are added, renamed, removed or change type, old consumers can crash or silently misread data. Producers and consumers need shared rules, such as tolerant readers, default values and schema versions.

- **Why is Kafka often used as a source of truth?** It keeps an ordered, retained log of every event, so any system can replay it to rebuild its state or recompute results after a bug.
