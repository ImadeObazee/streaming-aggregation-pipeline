# Streaming Aggregation Pipeline

An event-time streaming processor built from scratch: tumbling windows, **watermarks** for late-data handling, side-output for stragglers, and idempotent replay. It implements the hard parts that Flink and Spark Structured Streaming give you for free — so the mechanics are visible, not hidden behind a framework.

This is the part of data engineering that breaks in production: events arrive out of order and late, and naive pipelines either drop them or corrupt their windows.

---

## Results

Processed a 50,000-event stream (one hour of event time, 1-minute tumbling windows):

| Metric | Value |
|---|---|
| Events processed | 48,462 |
| Windows emitted | 60 |
| Late events routed to side output | 1,071 (2.1%) |
| Out-of-order arrivals handled | 24,367 |
| Idempotent replay | ✅ identical output on re-run |

![Windows](images/windows.png)

Nearly half the events arrived out of event-time order, and 2.1% arrived late enough to miss their window — both handled correctly instead of silently corrupting the aggregates.

---

## The three things that make it correct

1. **Event-time windowing, not arrival-time.** An event is aggregated into the minute it *actually happened*. Arrival-time windowing would smear a traffic spike across whichever minute the network happened to deliver it.

2. **Watermarks.** `watermark = max_event_time − allowed_lateness`. A window only emits once the watermark passes its end, giving stragglers a 20-second grace period to land before the window closes.

3. **Late events go to a side output.** Anything behind the watermark for an already-closed window is counted and set aside — never merged into a finalized result. That's the difference between "we dropped 1,071 events" (known, measurable) and silent data loss.

Plus **idempotent replay**: re-running the same stream produces byte-identical window output, which is what makes the pipeline safe to replay after a failure.

---

## How it works

```
generate_stream.py  →  stream.parquet   (events with event_time vs processing_time,
                                          out-of-order + late arrivals baked in)
        │
        ▼  pipeline.py
   for each event (in arrival order):
       advance watermark
       route to its event-time window, or to the late side-output
       emit windows whose end < watermark
        │
        ▼  artifacts/windowed_metrics.csv  +  summary.json
```

---

## Stack

`Python` · `pandas` · `pyarrow / Parquet` · event-time stream processing · watermarks

---

## Run it

```bash
pip install -r requirements.txt
python src/generate_stream.py   # 50k-event stream with realistic lateness
python src/pipeline.py          # windowed aggregates + late-event accounting
```

---

## Notes

- The two knobs are `WINDOW_S` (window size) and `ALLOWED_LATENESS_S` (grace period). Bigger lateness = fewer dropped events but later results — the classic latency/completeness trade-off.
- Swap the Parquet source for a Kafka consumer and the windowing logic is unchanged; this is the processing core, not the transport.
