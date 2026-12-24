from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math

@dataclass(frozen=True)
class Event:
    event_id: str
    event_time: datetime
    entity_id: str
    value: float

def parse_and_validate(raw: str):
    try:
        data = json.loads(raw)
    except Exception:
        return None, "invalid_json"
    if not isinstance(data, dict):
        return None, "not_an_object"
    for f in ("event_id", "event_time", "entity_id", "value"):
        if f not in data:
            return None, f"missing_{f}"
    event_id = str(data["event_id"]).strip()
    entity_id = str(data["entity_id"]).strip()
    if not event_id or not entity_id:
        return None, "empty_id"
    try:
        ts = datetime.fromisoformat(str(data["event_time"]).replace("Z", "+00:00"))
        ts = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
    except Exception:
        return None, "invalid_timestamp"
    try:
        val = float(data["value"])
    except Exception:
        return None, "invalid_value"
    if not math.isfinite(val):
        return None, "non_finite_value"
    return Event(event_id, ts, entity_id, val), None

def window_start_for(event_time: datetime, window_seconds: int) -> datetime:
    epoch = int(event_time.timestamp())
    return datetime.fromtimestamp((epoch // window_seconds) * window_seconds, tz=timezone.utc)

def classify_event(event: Event, max_event_time, window_seconds: int, allowed_lateness_seconds: int):
    w_start = window_start_for(event.event_time, window_seconds)
    w_end_epoch = int(w_start.timestamp()) + window_seconds
    new_max = event.event_time if max_event_time is None else max(max_event_time, event.event_time)
    watermark_epoch = int(new_max.timestamp()) - allowed_lateness_seconds
    status = "late" if watermark_epoch >= w_end_epoch else "ok"
    return status, w_start, new_max
