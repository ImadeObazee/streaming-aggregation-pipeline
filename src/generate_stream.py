"""
Simulate a realistic event stream (ad-impression / clickstream style).

Each event has:
  - event_time:      when it actually happened
  - processing_time: when it arrives at the pipeline (>= event_time)

Network reality is baked in: most events arrive promptly, but a fraction
arrive OUT OF ORDER and some arrive LATE (after their window would
normally close). A correct streaming engine must handle both -- which is
what src/pipeline.py demonstrates with watermarks.
"""
import os

import numpy as np
import pandas as pd

RNG = np.random.default_rng(42)
HERE = os.path.dirname(os.path.abspath(__file__))

N_EVENTS = 50_000
DURATION_S = 3600           # one hour of event time
LATE_FRACTION = 0.04        # 4% of events arrive late


def generate():
    # event times spread across the hour (Poisson-ish via uniform sort)
    event_time = np.sort(RNG.uniform(0, DURATION_S, N_EVENTS))

    # arrival delay: mostly small, heavy tail for late arrivals
    delay = RNG.exponential(2.0, N_EVENTS)            # seconds
    late_mask = RNG.uniform(0, 1, N_EVENTS) < LATE_FRACTION
    delay[late_mask] += RNG.uniform(30, 120, late_mask.sum())   # big late delay
    processing_time = event_time + delay

    df = pd.DataFrame({
        "event_id": np.arange(N_EVENTS),
        "event_time": event_time.round(3),
        "processing_time": processing_time.round(3),
        "user_id": RNG.integers(1, 5000, N_EVENTS),
        "campaign": RNG.choice(["A", "B", "C", "D"], N_EVENTS, p=[0.4, 0.3, 0.2, 0.1]),
        "revenue": (RNG.random(N_EVENTS) < 0.08) * RNG.uniform(0.5, 8, N_EVENTS),
    })
    # the stream arrives ordered by PROCESSING time (that's what a consumer sees)
    df = df.sort_values("processing_time").reset_index(drop=True)
    df["revenue"] = df["revenue"].round(3)
    return df


if __name__ == "__main__":
    df = generate()
    df.to_parquet(f"{HERE}/stream.parquet")
    out_of_order = (df["event_time"].diff() < 0).sum()
    print(f"Generated {len(df):,} events; {out_of_order:,} arrive out of event-time order")
