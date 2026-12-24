from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import random
import time
import uuid

from kafka import KafkaProducer


def env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def env_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def generate_replay_file(
    path: Path,
    num_events: int = 2000,
    num_entities: int = 10,
    seed: int = 42,
    late_ratio: float = 0.08,
    very_late_ratio: float = 0.04,
    malformed_ratio: float = 0.02,
    window_seconds: int = 60,
    allowed_lateness_seconds: int = 30,
) -> None:
    """Генерирует воспроизводимый файл событий с fault injection."""
    rng = random.Random(seed)
    path.parent.mkdir(parents=True, exist_ok=True)

    base_time = datetime(2026, 12, 25, 0, 0, 0, tzinfo=timezone.utc)
    rows: list[str] = []

    for i in range(num_events):
        entity_id = f"sensor-{(i % num_entities) + 1:02d}"
        event_time = base_time + timedelta(seconds=i * 2)
        value = round(rng.uniform(10.0, 100.0), 3)
        event_id = str(uuid.UUID(int=rng.getrandbits(128)))

        roll = rng.random()
        if roll < malformed_ratio:
            # Битые события: ломаем JSON, тип или обязательное поле
            kind = rng.choice(["bad_json", "missing_value", "nan_value", "bad_ts"])
            if kind == "bad_json":
                rows.append("{not-valid-json")
            elif kind == "missing_value":
                rows.append(json.dumps({
                    "event_id": event_id,
                    "event_time": event_time.isoformat(),
                    "entity_id": entity_id,
                }))
            elif kind == "nan_value":
                rows.append(json.dumps({
                    "event_id": event_id,
                    "event_time": event_time.isoformat(),
                    "entity_id": entity_id,
                    "value": "NaN",
                }))
            else:
                rows.append(json.dumps({
                    "event_id": event_id,
                    "event_time": "not-a-timestamp",
                    "entity_id": entity_id,
                    "value": value,
                }))
            continue

        # Опоздавшие события (часть строго после закрытия окна)
        if roll < malformed_ratio + late_ratio:
            if rng.random() < (very_late_ratio / max(late_ratio, 1e-9)):
                shift = window_seconds + allowed_lateness_seconds + rng.randint(15, 120)
            else:
                shift = rng.randint(5, max(allowed_lateness_seconds - 1, 5))
            event_time = max(base_time, event_time - timedelta(seconds=shift))

        payload = {
            "event_id": event_id,
            "event_time": event_time.isoformat(),
            "entity_id": entity_id,
            "value": value,
        }
        rows.append(json.dumps(payload))

    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def extract_entity_key(raw_line: str) -> bytes:
    """Ключ партиционирования = entity_id, чтобы порядок по сущности не терялся."""
    try:
        data = json.loads(raw_line)
        entity = str(data.get("entity_id", "unknown")).encode("utf-8")
        return entity
    except Exception:
        return b"malformed"


def wait_for_kafka(brokers: str, timeout_s: int = 60) -> KafkaProducer:
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            return KafkaProducer(
                bootstrap_servers=[b.strip() for b in brokers.split(",") if b.strip()],
                acks="all",
                linger_ms=10,
            )
        except Exception as exc:
            last_err = exc
            time.sleep(2)
    raise RuntimeError(f"Kafka is not ready: {last_err}")


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "events.raw")
    replay_path = Path(os.getenv("REPLAY_FILE", "/app/data/events_replay.jsonl"))
    seed = env_int("SEED", 42)
    num_events = env_int("NUM_EVENTS", 2000)
    num_entities = env_int("NUM_ENTITIES", 10)
    speed_factor = env_float("SPEED_FACTOR", 60.0)  # 60x = ~1 мин данных за 1 сек
    window_seconds = env_int("WINDOW_SECONDS", 60)
    allowed_lateness_seconds = env_int("ALLOWED_LATENESS_SECONDS", 30)

    generate_replay_file(
        path=replay_path,
        num_events=num_events,
        num_entities=num_entities,
        seed=seed,
        late_ratio=env_float("LATE_RATIO", 0.08),
        very_late_ratio=env_float("VERY_LATE_RATIO", 0.04),
        malformed_ratio=env_float("MALFORMED_RATIO", 0.02),
        window_seconds=window_seconds,
        allowed_lateness_seconds=allowed_lateness_seconds,
    )

    lines = [ln for ln in replay_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    producer = wait_for_kafka(brokers)

    t0 = time.perf_counter()
    base_sleep = (1.0 / speed_factor) if speed_factor > 0 else 0.0

    for idx, raw_line in enumerate(lines):
        key = extract_entity_key(raw_line)
        producer.send(topic, key=key, value=raw_line.encode("utf-8"))
        if base_sleep > 0 and idx % 50 == 0:
            time.sleep(min(base_sleep * 50, 0.05))

    producer.flush()
    elapsed = max(time.perf_counter() - t0, 1e-6)
    print(f"Published {len(lines)} events to {topic} in {elapsed:.2f}s ({len(lines)/elapsed:.1f} events/s)")
    producer.close()


if __name__ == "__main__":
    main()