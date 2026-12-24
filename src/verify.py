import os
from pathlib import Path
import pandas as pd
import psycopg2
from windowing import parse_and_validate, window_start_for

def main():
    replay_path = Path(os.getenv("REPLAY_FILE", "data/events_replay.jsonl"))
    w_sec = int(os.getenv("WINDOW_SECONDS", "30"))
    rows = []
    for raw in replay_path.read_text(encoding="utf-8").splitlines():
        if not raw.strip():
            continue
        ev, err = parse_and_validate(raw)
        if err or ev is None:
            continue
        rows.append({
            "event_id": ev.event_id,
            "window_start": pd.Timestamp(window_start_for(ev.event_time, w_sec)),
            "entity_id": ev.entity_id,
            "value": ev.value,
        })
    df = pd.DataFrame(rows).drop_duplicates(subset=["event_id"])
    expected = df.groupby(["window_start", "entity_id"], as_index=False).agg(
        expected_count=("value", "count"), expected_avg=("value", "mean")
    )
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "pipeline"),
        user=os.getenv("POSTGRES_USER", "pipeline"),
        password=os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
    )
    try:
        actual = pd.read_sql("SELECT window_start, entity_id, event_count, value_avg FROM window_aggregates", conn)
    finally:
        conn.close()
    actual["window_start"] = pd.to_datetime(actual["window_start"], utc=True)
    expected["window_start"] = pd.to_datetime(expected["window_start"], utc=True)
    merged = expected.merge(actual, on=["window_start", "entity_id"], how="outer")
    mismatches = merged[
        (merged["expected_count"].fillna(-1) != merged["event_count"].fillna(-1))
        | ((merged["expected_avg"] - merged["value_avg"]).abs().fillna(999) > 1e-6)
    ]
    print(f"Expected={len(expected)} Actual={len(actual)} Mismatches={len(mismatches)}")
    if not mismatches.empty:
        raise SystemExit(1)

if __name__ == "__main__":
    main()
