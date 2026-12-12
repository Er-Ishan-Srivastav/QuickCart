from datetime import datetime, timezone
from uuid import uuid4

def event_envelope(event_type: str, entity_id: str, payload: dict, producer: str = "quickcart-platform") -> dict:
    return {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "producer": producer,
        "entity_id": entity_id,
        "payload": payload,
    }
