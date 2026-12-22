import base64
import json
from datetime import UTC, datetime


def encode_cursor(published_at: datetime, event_id: int) -> str:
    ts = (
        published_at.replace(tzinfo=UTC)
        if published_at.tzinfo is None
        else published_at.astimezone(UTC)
    )
    payload = json.dumps({"p": ts.isoformat(), "i": int(event_id)}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, int]:
    raw = cursor.strip()
    if not raw:
        raise ValueError("Cursor must not be empty")
    padded = raw + "=" * (-len(raw) % 4)
    try:
        decoded = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        published_at = datetime.fromisoformat(str(decoded["p"]))
        event_id = int(decoded["i"])
    except Exception as exc:
        raise ValueError(f"Invalid keyset cursor: {cursor!r}") from exc

    if published_at.tzinfo is None:
        published_at = published_at.replace(tzinfo=UTC)
    else:
        published_at = published_at.astimezone(UTC)
    return published_at, event_id
