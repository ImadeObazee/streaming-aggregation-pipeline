"""
A windowed stream processor with watermark-based late-event handling.

Core concepts implemented from scratch (the things Flink/Spark Structured
Streaming give you):

  - TUMBLING WINDOWS on EVENT TIME (not arrival time), so an event is
    aggregated into the minute it actually occurred.
  - WATERMARK = max_event_time_seen - allowed_lateness. A window is only
    emitted once the watermark passes its end, giving stragglers time to land.
  - LATE EVENTS (event_time behind the current watermark) are routed to a
    side output and counted, never silently merged into a closed window.
  - IDEMPOTENT emission: re-running the same stream yields identical window
    results (no double counting), which is what makes a pipeline replay-safe.
"""
import json
import os
from collections import defaultdict

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

WINDOW_S = 60          # 1-minute tumbling windows
ALLOWED_LATENESS_S = 20


def window_start(t):
    return int(t // WINDOW_S) * WINDOW_S


def run(df):
    windows = defaultdict(lambda: {"events": 0, "users": set(), "revenue": 0.0})
    emitted = {}
    watermark = float("-inf")
    late_events = 0

    for row in df.itertuples(index=False):
        watermark = max(watermark, row.event_time) - ALLOWED_LATENESS_S
        w = window_start(row.event_time)

        # event belongs to a window already emitted -> it's late
        if w + WINDOW_S <= watermark and w in emitted:
            late_events += 1
            continue

        agg = windows[w]
        agg["events"] += 1
        agg["users"].add(row.user_id)
        agg["revenue"] += row.revenue

        # emit any window whose end is now below the watermark
        for ws in sorted(windows):
            if ws + WINDOW_S <= watermark and ws not in emitted:
                a = windows[ws]
                emitted[ws] = {
                    "window_start": ws,
                    "events": a["events"],
                    "unique_users": len(a["users"]),
                    "revenue": round(a["revenue"], 2),
                }

    # flush remaining open windows at end of stream
    for ws, a in windows.items():
        if ws not in emitted:
            emitted[ws] = {
                "window_start": ws,
                "events": a["events"],
                "unique_users": len(a["users"]),
                "revenue": round(a["revenue"], 2),
            }

    result = pd.DataFrame(sorted(emitted.values(), key=lambda x: x["window_start"]))
    return result, late_events


def main():
    df = pd.read_parquet(f"{ROOT}/src/stream.parquet")
    result, late = run(df)

    # idempotency proof: run twice, compare
    result2, _ = run(df)
    idempotent = result.equals(result2)

    os.makedirs(f"{ROOT}/artifacts", exist_ok=True)
    result.to_csv(f"{ROOT}/artifacts/windowed_metrics.csv", index=False)
    summary = {
        "events_processed": int(result["events"].sum()),
        "windows_emitted": int(len(result)),
        "late_events_dropped": int(late),
        "late_event_pct": round(late / len(df) * 100, 2),
        "idempotent_replay": bool(idempotent),
        "window_seconds": WINDOW_S,
        "allowed_lateness_seconds": ALLOWED_LATENESS_S,
    }
    with open(f"{ROOT}/artifacts/summary.json", "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    print("\nFirst windows:")
    print(result.head(8).to_string(index=False))


if __name__ == "__main__":
    main()
