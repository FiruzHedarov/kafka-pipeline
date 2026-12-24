from collections import defaultdict
from datetime import datetime
import os
import time
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
import psycopg2
from psycopg2.extras import Json, execute_values
from windowing import classify_event, parse_and_validate

def env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))

def connect_postgres(timeout_s: int = 60):
    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            conn = psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "postgres"),
                port=env_int("POSTGRES_PORT", 5432),
                dbname=os.getenv("POSTGRES_DB", "pipeline"),
                user=os.getenv("POSTGRES_USER", "pipeline"),
                password=os.getenv("POSTGRES_PASSWORD", "pipeline_pass"),
            )
            conn.autocommit = False
            return conn
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise RuntimeError(f"PG not ready: {last_err}")

def connect_consumer(brokers: str, topic: str, group_id: str, timeout_s: int = 60):
    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            c = KafkaConsumer(
                bootstrap_servers=[b.strip() for b in brokers.split(",") if b.strip()],
                group_id=group_id,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                value_deserializer=lambda b: b.decode("utf-8", errors="replace"),
            )
            c.subscribe([topic])
            return c
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise RuntimeError(f"Kafka not ready: {last_err}")

def flush_batch(conn, dlq_rows, late_rows, ok_rows):
    with conn.cursor() as cur:
        if dlq_rows:
            execute_values(cur, "INSERT INTO dead_letter_events (raw_value, reason) VALUES %s", dlq_rows)
        if late_rows:
            execute_values(
                cur,
                "INSERT INTO late_events (event_id, window_start, entity_id, event_time, payload) VALUES %s ON CONFLICT (event_id) DO NOTHING",
                late_rows,
            )
        affected = set()
        if ok_rows:
            execute_values(
                cur,
                "INSERT INTO processed_events (event_id, window_start, entity_id, event_time, value) VALUES %s ON CONFLICT (event_id) DO NOTHING",
                ok_rows,
            )
            affected = {(r[1], r[2]) for r in ok_rows}
        if affected:
            keys = list(affected)
            cur.execute(
                """
                WITH keys(window_start, entity_id) AS (
                    SELECT * FROM UNNEST(%s::timestamptz[], %s::text[])
                ),
                agg AS (
                    SELECT p.window_start, p.entity_id,
                           COUNT(*)::bigint AS event_count,
                           SUM(p.value)::double precision AS value_sum,
                           AVG(p.value)::double precision AS value_avg
                    FROM processed_events p
                    JOIN keys k ON p.window_start = k.window_start AND p.entity_id = k.entity_id
                    GROUP BY p.window_start, p.entity_id
                )
                INSERT INTO window_aggregates (window_start, entity_id, event_count, value_sum, value_avg)
                SELECT window_start, entity_id, event_count, value_sum, value_avg FROM agg
                ON CONFLICT (window_start, entity_id) DO UPDATE SET
                    event_count = EXCLUDED.event_count,
                    value_sum = EXCLUDED.value_sum,
                    value_avg = EXCLUDED.value_avg
                """,
                ([k[0] for k in keys], [k[1] for k in keys]),
            )
    conn.commit()

def main():
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "events.raw")
    group_id = os.getenv("KAFKA_GROUP_ID", "window-consumer")
    w_sec = env_int("WINDOW_SECONDS", 30)
    lat_sec = env_int("ALLOWED_LATENESS_SECONDS", 10)
    batch_size = env_int("BATCH_SIZE", 200)

    conn = connect_postgres()
    consumer = connect_consumer(brokers, topic, group_id)
    max_ts = None
    try:
        while True:
            polled = consumer.poll(timeout_ms=1000, max_records=batch_size)
            if not polled:
                continue
            dlq, late, ok = [], [], []
            top_offsets = defaultdict(int)
            for tp, records in polled.items():
                for rec in records:
                    top_offsets[tp] = max(top_offsets[tp], rec.offset + 1)
                    ev, err = parse_and_validate(rec.value)
                    if err or ev is None:
                        dlq.append((rec.value, err or "invalid_event"))
                        continue
                    status, w_start, max_ts = classify_event(ev, max_ts, w_sec, lat_sec)
                    if status == "late":
                        payload = {"event_id": ev.event_id, "event_time": ev.event_time.isoformat(), "entity_id": ev.entity_id, "value": ev.value}
                        late.append((ev.event_id, w_start, ev.entity_id, ev.event_time, Json(payload)))
                    else:
                        ok.append((ev.event_id, w_start, ev.entity_id, ev.event_time, ev.value))
            flush_batch(conn, dlq, late, ok)
            offsets = {tp: OffsetAndMetadata(n, None, -1) for tp, n in top_offsets.items()}
            consumer.commit(offsets=offsets)
    finally:
        consumer.close()
        conn.close()

if __name__ == "__main__":
    main()
