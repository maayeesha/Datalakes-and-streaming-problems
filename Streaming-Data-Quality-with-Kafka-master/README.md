# Kafka Streaming & Data Quality Lab

## Context
In real-world streaming systems, data is often **dirty, inconsistent, and unreliable**.
This lab simulates a realistic Kafka streaming pipeline where students must **clean and validate streaming JSON data**.



## TO DO
Your consumer must:

Parse JSON safely

Validate schema and data types

Detect invalid records

Route records to the appropriate Kafka topic

## Constraints

You must not modify the producer

You must not modify the input files

Your consumer must not crash on bad data

## My Solution

The producer sends each line of `flights_summary.json` as raw text to `dq-raw`.
The consumer validates every message, sends valid records to `dq-clean`, and sends invalid ones to `dq-invalid` (a dead-letter queue) together with the reason. It never crashes: the deserializer only decodes text and all parsing happens inside `try/except`.

### Validation rules
| Problem | Decision |
|---|---|
| Not valid JSON / not a JSON object | Rejected |
| Missing field, or a different structure (e.g. nested `route`) | Rejected |
| Country is null or empty | Rejected |
| Count is null or a word (`"sixty-two"`) | Rejected |
| Negative count | Rejected |
| Duplicate route (same origin and destination seen before) | Rejected |
| Count stored as a numeric string (`"39"`, `"619 "`) | Repaired: converted to an integer |
| Lower-case country (`"croatia"`) | Repaired: first letter capitalized |
| Extra fields (`extra`, `note`, `schema_version`, `source`) | Accepted: extra fields dropped |
| Count of 0 | Accepted: zero flights is possible |

### Result
Total 56 messages. 36 valid and 20 invalid.

### Limitation
Duplicates are detected with a set kept in memory, so the check resets if the consumer restarts, and it would not work across several consumers in the same group.