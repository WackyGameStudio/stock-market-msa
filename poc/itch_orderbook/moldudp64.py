"""MoldUDP64 framing codec & session/sequence gap detector (per Nasdaq spec)."""

from __future__ import annotations

import struct
from collections.abc import Sequence
from dataclasses import dataclass

# Session (10 bytes ASCII) + Sequence Number (uint64 BE) + Message Count (uint16 BE)
HEADER_STRUCT = struct.Struct(">10sQH")
MSG_LEN_STRUCT = struct.Struct(">H")
END_OF_SESSION_COUNT = 0xFFFF


@dataclass(frozen=True, slots=True)
class MoldUdp64Packet:
    session: str
    sequence_number: int
    message_count: int
    messages: tuple[bytes, ...]


def encode_moldudp64_packet(
    session: str,
    sequence_number: int,
    messages: Sequence[bytes],
    *,
    end_of_session: bool = False,
) -> bytes:
    session_bytes = session.encode("ascii")[:10].ljust(10, b" ")
    if end_of_session:
        return HEADER_STRUCT.pack(session_bytes, sequence_number, END_OF_SESSION_COUNT)

    parts = [HEADER_STRUCT.pack(session_bytes, sequence_number, len(messages))]
    for msg in messages:
        parts.append(MSG_LEN_STRUCT.pack(len(msg)))
        parts.append(msg)
    return b"".join(parts)


def decode_moldudp64_packet(raw: bytes) -> MoldUdp64Packet:
    if len(raw) < HEADER_STRUCT.size:
        raise ValueError(f"MoldUDP64 packet too short: {len(raw)} bytes")

    session_raw, seq_num, msg_count = HEADER_STRUCT.unpack_from(raw, 0)
    session = session_raw.decode("ascii").rstrip(" ")
    if msg_count in (0, END_OF_SESSION_COUNT):
        return MoldUdp64Packet(
            session=session,
            sequence_number=seq_num,
            message_count=msg_count,
            messages=(),
        )

    offset = HEADER_STRUCT.size
    messages: list[bytes] = []
    for _ in range(msg_count):
        if offset + MSG_LEN_STRUCT.size > len(raw):
            raise ValueError("Truncated MoldUDP64 message length prefix")
        (msg_len,) = MSG_LEN_STRUCT.unpack_from(raw, offset)
        offset += MSG_LEN_STRUCT.size
        if offset + msg_len > len(raw):
            raise ValueError("Truncated MoldUDP64 message payload")
        messages.append(raw[offset : offset + msg_len])
        offset += msg_len

    return MoldUdp64Packet(
        session=session,
        sequence_number=seq_num,
        message_count=msg_count,
        messages=tuple(messages),
    )


@dataclass(frozen=True, slots=True)
class PacketResult:
    status: str  # OK | HEARTBEAT | END_OF_SESSION | DUPLICATE | GAP | SESSION_MISMATCH
    missing_range: tuple[int, int] | None = None
    messages: tuple[bytes, ...] = ()


class MoldUdp64SessionTracker:
    """Validates MoldUDP64 session identity, ordering, heartbeats, and sequence gaps."""

    def __init__(self, expected_session: str | None = None, *, next_seq: int = 1) -> None:
        self.expected_session = expected_session
        self.next_seq = next_seq
        self.resync_required = False
        self.end_of_session = False
        self.gaps_detected: list[tuple[int, int]] = []

    def process_packet(self, packet: MoldUdp64Packet) -> PacketResult:
        if self.expected_session is None:
            self.expected_session = packet.session
        elif packet.session != self.expected_session:
            self.resync_required = True
            return PacketResult(status="SESSION_MISMATCH")

        if packet.message_count == END_OF_SESSION_COUNT:
            self.end_of_session = True
            return PacketResult(status="END_OF_SESSION")

        if packet.message_count == 0:
            if packet.sequence_number > self.next_seq:
                gap = (self.next_seq, packet.sequence_number - 1)
                self.gaps_detected.append(gap)
                self.resync_required = True
                return PacketResult(status="GAP", missing_range=gap)
            return PacketResult(status="HEARTBEAT")

        if packet.sequence_number < self.next_seq:
            return PacketResult(status="DUPLICATE")

        if packet.sequence_number > self.next_seq:
            gap = (self.next_seq, packet.sequence_number - 1)
            self.gaps_detected.append(gap)
            self.resync_required = True
            return PacketResult(status="GAP", missing_range=gap)

        self.next_seq += len(packet.messages)
        return PacketResult(status="OK", messages=packet.messages)

    def reset_after_snapshot(self, next_seq: int) -> None:
        self.next_seq = next_seq
        self.resync_required = False
