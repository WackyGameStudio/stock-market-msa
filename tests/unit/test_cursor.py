from datetime import UTC, datetime

import pytest

from core.api.cursor import decode_cursor, encode_cursor


def test_keyset_cursor_roundtrip_and_invalid() -> None:
    dt = datetime(2026, 12, 23, 2, 30, 15, tzinfo=UTC)
    token = encode_cursor(dt, 42)
    decoded_dt, decoded_id = decode_cursor(token)
    assert decoded_dt == dt
    assert decoded_id == 42

    with pytest.raises(ValueError, match="Invalid keyset cursor"):
        decode_cursor("not-a-valid-cursor!!!")
