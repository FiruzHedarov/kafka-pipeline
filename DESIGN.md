# Design Document

1. 3 partitions keyed by `entity_id`.
2. At-least-once with idempotent `ON CONFLICT` + recompute before `consumer.commit`.
3. Watermark `max_event_time - allowed_lateness_seconds` routes late events to `late_events`.
