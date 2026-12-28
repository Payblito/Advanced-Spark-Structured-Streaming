# Lab notes

## How to run

From the `kafka/` folder (`down -v` deletes the lab's previous messages and checkpoints):

```
docker compose down -v
docker compose up -d --wait kafka
docker compose exec kafka bash /scripts/create_topics.sh
python producer.py --delay 0
docker compose up -d spark               # main application, writes to Kafka
docker compose run --rm output-modes     # part 4 experiments, about 2 minutes
```

To change the session gap, set the `SESSION_GAP` environment variable (for example
`10 minutes`) and run everything again.

**Settings:** key `device_id`, count of events, 10-minute watermark, 100 messages per
micro-batch.

## 1. Validation

**Result:** 290 valid events and 710 rejected out of 1000.

**Rejected sample:** `{"device_id": "sensor-31", "event_time": "2025-12-17T12:54:07.063068", "temperature": -999, "country": "France"}`

**Reason:** `TEMPERATURE_OUT_OF_RANGE`. -999 is a sensor error code, and we accept -50 to
100 °C.

## 2. Watermark and late events

The watermark is the latest event time seen, minus 10 minutes. Here it stops at 13:19:07.

| Out-of-order event | Window | Changes the result? |
|---|---|---|
| `sensor-16`, 13:28:07 | 13:25-13:30 | Yes, count goes from 1 to 2: the window is still open |
| `sensor-39`, 11:46:07 | 11:45-11:50 | No, dropped: the window ended before the watermark |

For the tumbling windows, 197 of the 290 valid events were dropped, because the dataset is
shuffled over two hours.

## 3. Window types

**Same two events, `sensor-28` at 11:45:07 and 11:47:07:**

| Window | Configuration | Output (window: count) | Use case |
|---|---|---|---|
| Tumbling | 5 min | 11:45-11:50: 2 | Regular reports |
| Sliding | 5 min, slide 1 min | 11:41-11:46: 1, 11:42-11:47: 1, 11:43-11:48: 2, 11:44-11:49: 2, 11:45-11:50: 2, 11:46-11:51: 1, 11:47-11:52: 1 | Moving averages, alerts |
| Session | 2 min gap | 11:45:07-11:47:07: 1, 11:47:07-11:49:07: 1 | Periods of user or machine activity |

**A. What happens exactly on a boundary?** The start is included and the end is excluded:
12:05:00 goes to 12:05-12:10, not 12:00-12:05 (checked with a hand-made timestamp).

**B. Why is an event counted several times?** Sliding windows overlap. With 5-minute
windows starting every minute, each event is in 5 windows. For `sensor-28` at 12:13:07,
they start at 12:09, 12:10, 12:11, 12:12 and 12:13, as predicted.

**C. When do sessions split?** When the silence is longer than the gap. The two events
above are 2 min and 337 µs apart, so they are split. With a 10-minute gap they form one
session, and the total number of sessions written falls from 64 to 49.

## 4. Output modes and sinks

| Mode | When results appear | Tumbling | Sliding | Session |
|---|---|---|---|---|
| `append` | Once, when the watermark closes the window | OK | OK | OK (used) |
| `update` | Each time a count changes | OK (used) | OK (used) | Rejected |
| `complete` | The whole table, after every batch | OK | OK | OK |

**Rejected combinations:**

- Session with `update`: `Update output mode not supported for session window on streaming DataFrames/DataSets`. We use `append`.
- Parquet with `update` or `complete`: `Data source parquet does not support Update output mode.` (same message for `Complete`). We use `append`.

**Sinks tested:** Kafka, console and Parquet. Each query has its own checkpoint.
