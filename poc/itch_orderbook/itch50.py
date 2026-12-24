"""Nasdaq TotalView-ITCH 5.0 synthetic subset (A/E/X/D) codec and L2 OrderBook."""

from __future__ import annotations

import struct
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal

from poc.itch_orderbook.moldudp64 import MoldUdp64Packet, MoldUdp64SessionTracker

PRICE_SCALE = Decimal("10000")

# ITCH 5.0 Big-Endian layouts (using 6-byte timestamp packed inside 6s)
ADD_ORDER_STRUCT = struct.Struct(">cHH6sQcI8sI")  # 36 bytes
ORDER_EXECUTED_STRUCT = struct.Struct(">cHH6sQIQ")  # 31 bytes
ORDER_CANCEL_STRUCT = struct.Struct(">cHH6sQI")  # 23 bytes
ORDER_DELETE_STRUCT = struct.Struct(">cHH6sQ")  # 19 bytes


@dataclass(frozen=True, slots=True)
class AddOrder:
    stock_locate: int
    tracking_number: int
    timestamp_ns: int
    order_ref: int
    side: str  # B | S
    shares: int
    stock: str
    price: Decimal


@dataclass(frozen=True, slots=True)
class OrderExecuted:
    stock_locate: int
    tracking_number: int
    timestamp_ns: int
    order_ref: int
    executed_shares: int
    match_number: int


@dataclass(frozen=True, slots=True)
class OrderCancel:
    stock_locate: int
    tracking_number: int
    timestamp_ns: int
    order_ref: int
    cancelled_shares: int


@dataclass(frozen=True, slots=True)
class OrderDelete:
    stock_locate: int
    tracking_number: int
    timestamp_ns: int
    order_ref: int


ItchMessage = AddOrder | OrderExecuted | OrderCancel | OrderDelete


def _pack_ts6(ts_ns: int) -> bytes:
    return ts_ns.to_bytes(6, byteorder="big", signed=False)


def _unpack_ts6(raw: bytes) -> int:
    return int.from_bytes(raw, byteorder="big", signed=False)


def encode_add_order(msg: AddOrder) -> bytes:
    price_int = int((msg.price * PRICE_SCALE).to_integral_exact())
    return ADD_ORDER_STRUCT.pack(
        b"A",
        msg.stock_locate,
        msg.tracking_number,
        _pack_ts6(msg.timestamp_ns),
        msg.order_ref,
        msg.side.encode("ascii")[:1],
        msg.shares,
        msg.stock.encode("ascii")[:8].ljust(8, b" "),
        price_int,
    )


def encode_order_executed(msg: OrderExecuted) -> bytes:
    return ORDER_EXECUTED_STRUCT.pack(
        b"E",
        msg.stock_locate,
        msg.tracking_number,
        _pack_ts6(msg.timestamp_ns),
        msg.order_ref,
        msg.executed_shares,
        msg.match_number,
    )


def encode_order_cancel(msg: OrderCancel) -> bytes:
    return ORDER_CANCEL_STRUCT.pack(
        b"X",
        msg.stock_locate,
        msg.tracking_number,
        _pack_ts6(msg.timestamp_ns),
        msg.order_ref,
        msg.cancelled_shares,
    )


def encode_order_delete(msg: OrderDelete) -> bytes:
    return ORDER_DELETE_STRUCT.pack(
        b"D",
        msg.stock_locate,
        msg.tracking_number,
        _pack_ts6(msg.timestamp_ns),
        msg.order_ref,
    )


def decode_itch_message(raw: bytes) -> ItchMessage:
    if not raw:
        raise ValueError("Empty ITCH message")
    msg_type = raw[:1]
    if msg_type == b"A":
        _t, loc, trk, ts6, ref, side, shares, stock, price_int = ADD_ORDER_STRUCT.unpack(raw)
        return AddOrder(
            stock_locate=loc,
            tracking_number=trk,
            timestamp_ns=_unpack_ts6(ts6),
            order_ref=ref,
            side=side.decode("ascii"),
            shares=shares,
            stock=stock.decode("ascii").rstrip(" "),
            price=(Decimal(price_int) / PRICE_SCALE),
        )
    if msg_type == b"E":
        _t, loc, trk, ts6, ref, exec_shares, match_num = ORDER_EXECUTED_STRUCT.unpack(raw)
        return OrderExecuted(
            stock_locate=loc,
            tracking_number=trk,
            timestamp_ns=_unpack_ts6(ts6),
            order_ref=ref,
            executed_shares=exec_shares,
            match_number=match_num,
        )
    if msg_type == b"X":
        _t, loc, trk, ts6, ref, cancel_shares = ORDER_CANCEL_STRUCT.unpack(raw)
        return OrderCancel(
            stock_locate=loc,
            tracking_number=trk,
            timestamp_ns=_unpack_ts6(ts6),
            order_ref=ref,
            cancelled_shares=cancel_shares,
        )
    if msg_type == b"D":
        _t, loc, trk, ts6, ref = ORDER_DELETE_STRUCT.unpack(raw)
        return OrderDelete(
            stock_locate=loc,
            tracking_number=trk,
            timestamp_ns=_unpack_ts6(ts6),
            order_ref=ref,
        )
    raise ValueError(f"Unsupported ITCH message type: {msg_type!r}")


@dataclass(slots=True)
class _LiveOrder:
    stock: str
    side: str
    price: Decimal
    shares: int


class LimitOrderBook:
    """In-memory L2 OrderBook supporting A/E/X/D messages with stale flag on gaps."""

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self.stale = False
        self._orders: dict[int, _LiveOrder] = {}
        self._bids: dict[Decimal, int] = defaultdict(int)
        self._asks: dict[Decimal, int] = defaultdict(int)

    def _side_levels(self, side: str) -> dict[Decimal, int]:
        return self._bids if side == "B" else self._asks

    def apply(self, msg: ItchMessage) -> None:
        if isinstance(msg, AddOrder):
            if msg.stock != self.symbol:
                return
            self._orders[msg.order_ref] = _LiveOrder(
                stock=msg.stock, side=msg.side, price=msg.price, shares=msg.shares
            )
            self._side_levels(msg.side)[msg.price] += msg.shares
            return

        if isinstance(msg, OrderExecuted):
            self._reduce(msg.order_ref, msg.executed_shares)
            return

        if isinstance(msg, OrderCancel):
            self._reduce(msg.order_ref, msg.cancelled_shares)
            return

        if isinstance(msg, OrderDelete):
            order = self._orders.pop(msg.order_ref, None)
            if order is None:
                return
            levels = self._side_levels(order.side)
            remaining = levels[order.price] - order.shares
            if remaining <= 0:
                levels.pop(order.price, None)
            else:
                levels[order.price] = remaining

    def _reduce(self, order_ref: int, qty: int) -> None:
        order = self._orders.get(order_ref)
        if order is None:
            return
        applied = min(order.shares, qty)
        order.shares -= applied
        levels = self._side_levels(order.side)
        remaining = levels[order.price] - applied
        if remaining <= 0:
            levels.pop(order.price, None)
        else:
            levels[order.price] = remaining
        if order.shares <= 0:
            self._orders.pop(order_ref, None)

    def top_bids(self, depth: int = 5) -> list[tuple[Decimal, int]]:
        return sorted(self._bids.items(), key=lambda kv: kv[0], reverse=True)[:depth]

    def top_asks(self, depth: int = 5) -> list[tuple[Decimal, int]]:
        return sorted(self._asks.items(), key=lambda kv: kv[0])[:depth]

    @property
    def best_bid(self) -> tuple[Decimal, int] | None:
        levels = self.top_bids(1)
        return levels[0] if levels else None

    @property
    def best_ask(self) -> tuple[Decimal, int] | None:
        levels = self.top_asks(1)
        return levels[0] if levels else None

    @property
    def spread(self) -> Decimal | None:
        bid, ask = self.best_bid, self.best_ask
        if bid is None or ask is None:
            return None
        return ask[0] - bid[0]

    def replace_snapshot(self, orders: list[AddOrder]) -> None:
        self._orders.clear()
        self._bids.clear()
        self._asks.clear()
        for order in orders:
            self.apply(order)
        self.stale = False


class ItchFeedEngine:
    """Connects MoldUDP64 gap detection to per-symbol L2 order books."""

    def __init__(self, expected_session: str | None = None, *, next_seq: int = 1) -> None:
        self.tracker = MoldUdp64SessionTracker(expected_session=expected_session, next_seq=next_seq)
        self.books: dict[str, LimitOrderBook] = {}
        self._order_to_symbol: dict[int, str] = {}

    def get_or_create_book(self, symbol: str) -> LimitOrderBook:
        book = self.books.get(symbol)
        if book is None:
            book = LimitOrderBook(symbol)
            self.books[symbol] = book
        return book

    def ingest_packet(self, packet: MoldUdp64Packet) -> str:
        res = self.tracker.process_packet(packet)
        if res.status in ("GAP", "SESSION_MISMATCH"):
            for book in self.books.values():
                book.stale = True
            return res.status
        if res.status != "OK":
            return res.status

        for raw_msg in res.messages:
            msg = decode_itch_message(raw_msg)
            if isinstance(msg, AddOrder):
                book = self.get_or_create_book(msg.stock)
                self._order_to_symbol[msg.order_ref] = msg.stock
                book.apply(msg)
            else:
                symbol = self._order_to_symbol.get(msg.order_ref)
                if symbol is not None and symbol in self.books:
                    self.books[symbol].apply(msg)
                    if isinstance(msg, OrderDelete):
                        self._order_to_symbol.pop(msg.order_ref, None)
        return "OK"

    def resync_snapshot(self, symbol: str, orders: list[AddOrder], *, next_seq: int) -> None:
        book = self.get_or_create_book(symbol)
        book.replace_snapshot(orders)
        self._order_to_symbol = {
            ref: sym for ref, sym in self._order_to_symbol.items() if sym != symbol
        }
        for order in orders:
            self._order_to_symbol[order.order_ref] = symbol
        if not any(b.stale for b in self.books.values()):
            self.tracker.reset_after_snapshot(next_seq=next_seq)
