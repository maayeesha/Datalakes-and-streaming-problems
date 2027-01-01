# My Solution

## Architecture
The producer (`kafka/producer.py`) reads `data/events_dirty.json` and sends every line, unchanged, to the Kafka topic `sensor-events`. The Spark application (`spark/streaming_app.py`, running on Spark 3.5.8 in Docker) reads this topic,parses and validates each event, and splits the stream in two. Invalid events are written to the console and to JSON files, together with the reason they were rejected. Valid events are counted per device in tumbling, sliding and session windows and these results are printed to the console.

## How to run
From the lab folder, in PowerShell:
```
docker compose -f kafka/docker-compose.yml up -d
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --topic sensor-events --partitions 3 --replication-factor 1
python kafka/producer.py
docker exec -it spark /opt/spark/bin/spark-submit --master "local[*]" --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 /app/spark/streaming_app.py
```
All data is sent before Spark starts, so it arrives in the first micro-batch. The timestamps in the file are shuffled:
if they arrived over several batches, the watermark would move forward early and drop many events as late.
Before each new configuration: stop Spark, run `docker restart spark`, and delete `output/` and `checkpoints/`.

## 1. Validation
- Event timestamp: `event_time`. Grouping key: `device_id`.
- The schema reads every field as text; `event_time` is converted with `to_timestamp` and `temperature` with `cast("double")`, so numbers written in quotes ("37.53") are accepted and words ("hot") become null.

- An event is valid if it has a device_id, a valid event_time, and a real temperature (numeric, not -999, between -50 and 60).

Result on the 1000 original lines: **290 valid, 710 rejected**.

| Rejection reason | Count |
|---|---|
| malformed JSON or unexpected structure (`THIS_IS_NOT_JSON`, `{"this_is": "broken"`, `{"meta": ...}`) | 316 |
| missing temperature | 106 |
| sensor error value -999 | 100 |
| temperature is not a number ("hot") | 97 |
| missing device_id | 91 |

Rejected sample (from the invalid-events console):
```
|{"device_id": "sensor-13", "event_time": "2025-12-17T12:06:07.063118", "temperature": -999, "country": "FR"}|sensor error value -999|
```
-999 is a sensor error code, not a real temperature, so the reading cannot be used. The application kept processing valid events while these were written to `output/invalid` with the original line and the reason.

## 2. Event time and watermark
Watermark delay: 10 minutes for all three window types.
The latest event in the data is 13:29:07, so after the first batch the watermark was **13:19:07** (13:29:07 − 10 min).

Late event test (hand-typed, after the initial data):
| Event | Window (tumbling) | Result |
|---|---|---|
| sensor-99, 13:25:00 | 13:25–13:30 (still open, ends after 13:19:07) | counted: new row `{13:25, 13:30} sensor-99 1` |
| sensor-99, 12:00:30 | 12:00–12:05 (ended before 13:19:07) | **dropped**: the next batch was empty |

When the query was restarted with fresh checkpoints, the same 12:00:30 event arrived in the first batch together with all the other data, and it **was counted** (`{12:00, 12:05} sensor-99 1`). The watermark only drops events that arrive after it has passed their window.

## 3. Window comparison
Same input, same key (`device_id`) and same aggregation (count and average temperature).

### Tumbling- 5 minutes, update mode
```
|{2025-12-17 11:55:00, 2025-12-17 12:00:00}|sensor-41|1     |9.22    |
|{2025-12-17 12:00:00, 2025-12-17 12:05:00}|sensor-41|2     |47.13   |
|{2025-12-17 13:25:00, 2025-12-17 13:30:00}|sensor-99|1     |20.0    |
```
sensor-41's event at 11:57:07 is in 11:55–12:00; its events at 12:00:07 and 12:04:07 are in 12:00–12:05.
The hand-typed event at exactly 13:25:00 went to 13:25–13:30, not 13:20–13:25: the window start is inclusive and the end is exclusive.

### Sliding- 5 minutes, slide 1 minute, update mode
```
|{2025-12-17 11:53:00, 2025-12-17 11:58:00}|sensor-41|1     |9.22    |
|{2025-12-17 11:54:00, 2025-12-17 11:59:00}|sensor-41|1     |9.22    |
|{2025-12-17 11:55:00, 2025-12-17 12:00:00}|sensor-41|1     |9.22    |
|{2025-12-17 11:56:00, 2025-12-17 12:01:00}|sensor-41|2     |31.86   |
|{2025-12-17 11:57:00, 2025-12-17 12:02:00}|sensor-41|2     |31.86   |
```
The event at 11:57:07 appears in 5 windows (5 min ÷ 1 min), as predicted. The last two windows also contain the 12:00:07 event, so they count 2. The hand-typed 13:25:00 event likewise appeared in 5 windows (13:21–13:26 to 13:25–13:30).

### Session- 2-minute gap, append mode
sensor-41's gaps between events (minutes): 3, 11, 3, 4, 8, 22, 17, 6, 3, 1. Only the 1-minute gap is shorter than 2 minutes, so the prediction was 10 sessions, with one merged session at the end:
```
|{2025-12-17 12:57:07.065915, 2025-12-17 12:59:07.065915}|sensor-41|1     |8.03    |
|{2025-12-17 13:00:07.067126, 2025-12-17 13:03:07.065412}|sensor-41|2     |46.22   |
```
Spark's output matched: 10 sessions. A session ends 2 minutes after its last event.

With a **5-minute gap**, sensor-41 had **6 sessions**: gaps of 3 and 4 minutes no longer split them, for example
```
|{2025-12-17 11:57:07.065818, 2025-12-17 12:09:07.066782}|sensor-41|3     |34.49   |
```
A larger gap gives fewer, longer sessions.

### How the same events were grouped
| Events (sensor-41) | Tumbling | Sliding | Session (2 min) | Session (5 min) |
|---|---|---|---|---|
| 11:57:07, 12:00:07, 12:04:07 | 2 windows (1 + 2) | each event in 5 overlapping windows | 3 separate sessions | 1 session of 3 events |

| Window type | Use case |
|---|---|
| Tumbling | Regular reports where each event counts once, e.g. average temperature per 5 minutes |
| Sliding | Moving averages that smooth noisy sensor readings |
| Session | Bursts of activity per device, where the length depends on the activity |

## 4. Output modes
| Window type | Mode | Result |
|---|---|---|
| Tumbling | update | All windows appeared immediately in batch 0 (259 rows); later batches showed only changed windows |
| Tumbling | append | Batch 0 was empty; closed windows appeared in batch 1 after the watermark advanced. The window 13:55–14:00 never appeared, because it ends after the watermark (13:49) |
| Tumbling | complete | The whole result table (262 rows) was printed in batch 0 |
| Sliding | update | 1316 windows in batch 0 |
| Sliding | append | Empty batch 0; 1327 closed windows in batch 1 |
| Session | append | Empty batch 0; sessions appeared in batch 1 once the watermark passed their end (245 sessions when the watermark was 13:19:07; 273 when a later event at 13:59 moved it to 13:49) |
| Session | update | **Rejected**: `AnalysisException: Update output mode not supported for session window on streaming DataFrames/DataSets` |

Append mode emits a window only once its result is final, i.e. after the watermark has passed the window end.Update shows changes as they happen. Complete prints everything every time and cannot use the watermark to remove old state.

## 5. Checkpoints
Each query has its own checkpoint location (`checkpoints/invalid_console`, `invalid_files`, `tumbling`, `sliding`, `session`).
When I restarted the application once without deleting them, Spark resumed at batch 6 with its saved state instead of re-reading the data. This shows the fault tolerance a checkpoint gives and why a changed query needs a fresh checkpoint.

## Completion checklist
- [x] The original input data is unmodified.
- [x] Invalid records are isolated and the application continues processing.
- [x] All three aggregations use event time.
- [x] Tumbling, sliding and session window results are compared.
- [x] The watermark and output mode choices are explained.

