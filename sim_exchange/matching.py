"""撮合引擎：订单到达延迟、盘口逐档成交、排队、撤单模型与成交回报延迟。

设计边界（与作业要求一致）：
- 订单在到达交易所之前绝不成交；撤单在到达交易所之前也绝不生效。
- 成交先记在交易所账户，成交回报再按 report_latency 延迟推给策略。
- 队列模型只使用可见 L2 数量；无法还原真实订单 ID，只能做概率/保守估计。
"""
from __future__ import annotations

import heapq
from dataclasses import dataclass
from typing import Protocol

from .account import Account, FeeSchedule
from .interfaces import OrderRequest
from .orderbook import SyncedOrderBook

EPS = 1e-12
TERMINAL = {"FILLED", "CANCELED", "REJECTED"}


class LatencyModel(Protocol):
    """延迟模型接口：固定值现在可用，以后可换成对数正态/经验分布。"""
    def sample(self) -> int: ...


@dataclass(frozen=True)
class FixedLatency:
    ms: int

    def __post_init__(self) -> None:
        if self.ms < 0:
            raise ValueError("延迟不能为负数")

    def sample(self) -> int:
        return self.ms


def as_latency(value: int | LatencyModel, name: str) -> LatencyModel:
    if isinstance(value, bool):
        raise TypeError(f"{name} 必须是整数毫秒或 LatencyModel")
    if isinstance(value, int):
        return FixedLatency(value)
    if hasattr(value, "sample"):
        return value
    raise TypeError(f"{name} 必须是整数毫秒或 LatencyModel")



@dataclass
class Order:
    order_id: str
    client_order_id: str
    market: str
    symbol: str
    side: str
    order_type: str
    price: float | None
    quantity: float
    remaining: float
    status: str = "PENDING"
    filled_qty: float = 0.0
    avg_price: float = 0.0
    queue_ahead: float = 0.0
    last_level_qty: float = 0.0
    trade_base: float = 0.0
    arrival_ts: int = 0
    created_ts: int = 0
    cancel_requested_ts: int | None = None
    reason: str = ""

    @property
    def key(self) -> tuple[str, str]:
        return self.market, self.symbol

    def payload(self) -> dict:
        return {
            "order_id": self.order_id,
            "client_order_id": self.client_order_id,
            "market": self.market,
            "symbol": self.symbol,
            "side": self.side,
            "order_type": self.order_type,
            "price": self.price,
            "quantity": self.quantity,
            "filled_quantity": self.filled_qty,
            "remaining_quantity": self.remaining,
            "average_price": self.avg_price or None,
            "status": self.status,
            "reason": self.reason,
            "queue_ahead": self.queue_ahead,
            "arrival_ts_ms": self.arrival_ts,
        }


class MatchEngine:
    """单市场通用的价格-时间优先撮合器；由 SimExchange 驱动时钟与行情。"""

    def __init__(self, book_getter, emit_order, emit_fill, *,
                 fees: FeeSchedule | None = None,
                 initial_cash: float = 100_000.0,
                 order_latency_ms: int | LatencyModel = 5,
                 cancel_latency_ms: int | LatencyModel = 5,
                 report_latency_ms: int | LatencyModel = 5,
                 cancel_model: str = "back"):
        if cancel_model not in {"back", "pro_rata"}:
            raise ValueError("cancel_model 必须是 back 或 pro_rata")
        self.book_getter = book_getter
        self.emit_order = emit_order
        self.emit_fill = emit_fill
        self.fees = fees or FeeSchedule()
        self.account = Account(initial_cash, self.fees)
        self.order_latency = as_latency(order_latency_ms, "order_latency_ms")
        self.cancel_latency = as_latency(cancel_latency_ms, "cancel_latency_ms")
        self.report_latency = as_latency(report_latency_ms, "report_latency_ms")
        self.cancel_model = cancel_model

        self.now = 0
        self.orders: dict[str, Order] = {}
        self._resting: set[str] = set()
        self._self_consumed: dict[tuple[str, str, str, float], float] = {}
        self._trade_volume: dict[tuple[str, str, float], float] = {}
        self._heap: list[tuple[int, int, str, object]] = []
        self._seq = 0
        self._order_seq = 0
        self.fill_count = 0

    # ------------------------------------------------------------------ 时钟
    def _schedule(self, due: int, kind: str, payload: object) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (int(due), self._seq, kind, payload))

    def next_due(self) -> int | None:
        return self._heap[0][0] if self._heap else None

    def advance_to(self, ts: int, inclusive: bool = True) -> None:
        while self._heap:
            due = self._heap[0][0]
            if due > ts or (due == ts and not inclusive):
                break
            due, _, kind, payload = heapq.heappop(self._heap)
            self.now = due
            if kind == "arrive":
                self._arrive(payload)  # type: ignore[arg-type]
            elif kind == "cancel":
                self._cancel_arrive(payload)  # type: ignore[arg-type]
            elif kind == "report":
                self._deliver(payload)  # type: ignore[arg-type]
            else:
                raise AssertionError(f"未知调度类型: {kind}")

    def advance_before(self, ts: int) -> None:
        self.advance_to(ts, inclusive=False)

    def flush(self) -> None:
        self.advance_to(10**18, inclusive=True)

    # ------------------------------------------------------------ 下单/撤单
    def place(self, req: OrderRequest, now: int | None = None) -> str:
        if now is not None:
            self.now = now
        self._order_seq += 1
        order_id = f"{req.market}-{self._order_seq}"
        client_id = req.client_order_id or f"c{self._order_seq}"
        order = Order(order_id=order_id, client_order_id=client_id,
                      market=req.market, symbol=req.symbol, side=req.side.upper(),
                      order_type=req.order_type.upper(), price=req.price,
                      quantity=float(req.quantity), remaining=float(req.quantity),
                      created_ts=self.now)
        self.orders[order_id] = order

        error = self._validate(req, order)
        if error:
            order.status, order.reason = "REJECTED", error
            self._report_order(order)
            return order_id

        self._schedule(self.now + self.order_latency.sample(), "arrive", order)
        return order_id

    def _validate(self, req: OrderRequest, order: Order) -> str:
        if req.market not in {"spot", "usdm"}:
            return "unknown market"
        if not req.symbol:
            return "empty symbol"
        if order.side not in {"BUY", "SELL"}:
            return "side must be BUY or SELL"
        if order.order_type not in {"MARKET", "LIMIT"}:
            return "order_type must be MARKET or LIMIT"
        if order.quantity <= 0:
            return "quantity must be positive"
        if order.order_type == "LIMIT" and (order.price is None or order.price <= 0):
            return "limit order requires positive price"
        if order.order_type == "MARKET":
            order.price = None
        return ""

    def cancel(self, order_id: str, now: int | None = None) -> bool:
        if now is not None:
            self.now = now
        order = self.orders.get(order_id)
        if order is None or order.status in TERMINAL:
            return False
        if order.cancel_requested_ts is not None:
            return True
        order.cancel_requested_ts = self.now
        self._schedule(self.now + self.cancel_latency.sample(), "cancel", order)
        return True

    def _cancel_arrive(self, order: Order) -> None:
        if order.status in TERMINAL:
            return
        if order.remaining > EPS:
            order.status = "CANCELED"
            order.reason = "canceled by strategy"
            self._resting.discard(order.order_id)
            self._report_order(order)

    # ------------------------------------------------------------ 订单到达
    def _arrive(self, order: Order) -> None:
        if order.status in TERMINAL:
            return
        book = self.book_getter(order.market, order.symbol)
        if book is None or not book.synced:
            order.status = "REJECTED"
            order.reason = "order book not synced"
            self._report_order(order)
            return
        order.arrival_ts = self.now
        order.status = "NEW"
        self._report_order(order)

        if order.order_type == "MARKET":
            self._execute_taker(order, book, limit_price=None)
            if order.remaining > EPS:
                order.status = "CANCELED"
                order.reason = "insufficient liquidity for market order"
                self._report_order(order)
            return

        assert order.price is not None
        if self._marketable(order, book):
            self._execute_taker(order, book, limit_price=order.price)
        if order.remaining > EPS:
            self._rest(order, book)

    def _marketable(self, order: Order, book: SyncedOrderBook) -> bool:
        if order.side == "BUY":
            best_ask = min(book.asks, default=None)
            return best_ask is not None and order.price >= best_ask
        best_bid = max(book.bids, default=None)
        return best_bid is not None and order.price <= best_bid

    def _rest(self, order: Order, book: SyncedOrderBook) -> None:
        total = book.qty(order.side, order.price)
        order.queue_ahead = total
        order.last_level_qty = total
        order.trade_base = self._trade_volume.get(
            (order.market, order.symbol, order.price), 0.0)
        order.status = "PARTIAL" if order.filled_qty > EPS else "NEW"
        self._resting.add(order.order_id)

    # ------------------------------------------------------------ 主动成交
    def _execute_taker(self, order: Order, book: SyncedOrderBook,
                       limit_price: float | None) -> None:
        if order.side == "BUY":
            levels = sorted(book.asks.items())
            if limit_price is not None:
                levels = [(p, q) for p, q in levels if p <= limit_price + EPS]
        else:
            levels = sorted(book.bids.items(), reverse=True)
            if limit_price is not None:
                levels = [(p, q) for p, q in levels if p >= limit_price - EPS]

        for price, visible in levels:
            if order.remaining <= EPS:
                break
            consumed_side = "SELL" if order.side == "BUY" else "BUY"
            consumed_key = (order.market, order.symbol, consumed_side, price)
            available = max(visible - self._self_consumed.get(consumed_key, 0.0), 0.0)
            take = min(order.remaining, available)
            if take <= EPS:
                continue
            self._self_consumed[consumed_key] = (
                self._self_consumed.get(consumed_key, 0.0) + take)
            self._fill(order, price, take, is_maker=False)

    # ------------------------------------------------------------ 挂单成交
    def on_trade(self, event: dict) -> None:
        book = self.book_getter(event["market"], event["symbol"])
        if book is None or not book.synced:
            return
        price, qty = float(event["p"]), float(event["q"])
        if qty <= EPS:
            return
        key = (event["market"], event["symbol"], price)
        self._trade_volume[key] = self._trade_volume.get(key, 0.0) + qty
        aggressor = "SELL" if event.get("m") else "BUY"

        for order_id in list(self._resting):
            order = self.orders[order_id]
            if order.market != event["market"] or order.symbol != event["symbol"]:
                continue
            if order.side == aggressor:      # 同向成交不消耗本侧挂单
                continue
            if order.price is None:
                continue
            if order.side == "BUY":
                if price < order.price - EPS:
                    self._fill(order, order.price, min(order.remaining, qty), True)
                elif abs(price - order.price) <= EPS:
                    self._consume_queue(order, qty)
            else:
                if price > order.price + EPS:
                    self._fill(order, order.price, min(order.remaining, qty), True)
                elif abs(price - order.price) <= EPS:
                    self._consume_queue(order, qty)

    def _consume_queue(self, order: Order, trade_qty: float) -> None:
        consumed = min(order.queue_ahead, trade_qty)
        order.queue_ahead -= consumed
        leftover = trade_qty - consumed
        if leftover > EPS and order.remaining > EPS:
            self._fill(order, order.price, min(order.remaining, leftover), True)

    # ------------------------------------------------------------ 盘口更新
    def on_book_update(self, market: str, symbol: str, event: dict) -> None:
        book = self.book_getter(market, symbol)
        if book is None or not book.synced:
            return
        key = (market, symbol)
        if event["event_type"] == "snapshot":
            self._self_consumed = {k: v for k, v in self._self_consumed.items()
                                   if (k[0], k[1]) != key}
            for order_id in list(self._resting):
                order = self.orders[order_id]
                if order.key != key:
                    continue
                total = book.qty(order.side, order.price)
                order.queue_ahead = total
                order.last_level_qty = total
                order.trade_base = self._trade_volume.get(
                    (market, symbol, order.price), 0.0)
        else:
            sides = []
            if event.get("bids"):
                sides.append("BUY")
            if event.get("asks"):
                sides.append("SELL")
            for side in sides:
                self._self_consumed = {
                    k: v for k, v in self._self_consumed.items()
                    if not (k[0] == market and k[1] == symbol and k[2] == side)}
                self._update_side_queue(market, symbol, side, book)
        self._match_crossed(market, symbol, book)

    def _update_side_queue(self, market: str, symbol: str, side: str,
                           book: SyncedOrderBook) -> None:
        for order_id in list(self._resting):
            order = self.orders[order_id]
            if order.key != (market, symbol) or order.side != side or order.price is None:
                continue
            new_total = book.qty(side, order.price)
            old_total = order.last_level_qty
            cumulative = self._trade_volume.get((market, symbol, order.price), 0.0)
            trade_since = max(cumulative - order.trade_base, 0.0)
            decrease = max(old_total - new_total, 0.0)
            cancel_qty = max(decrease - trade_since, 0.0)

            ahead = min(order.queue_ahead, old_total)
            if self.cancel_model == "back":
                # 撤单都排在我们后面：前方只被成交消耗；但不能超过新总量。
                ahead = min(ahead, new_total)
            else:
                # 按撤单前的队列结构分摊：前方承担的撤单比例 = ahead / old_total。
                if old_total > EPS:
                    ahead = max(ahead - cancel_qty * (ahead / old_total), 0.0)
                ahead = min(ahead, new_total)

            order.queue_ahead = ahead
            order.last_level_qty = new_total
            order.trade_base = cumulative

    def _match_crossed(self, market: str, symbol: str, book: SyncedOrderBook) -> None:
        """处理“之后卖一降到买价或以下”/“买一升到卖价或以上”的挂单成交。"""
        best_ask = min(book.asks, default=None)
        best_bid = max(book.bids, default=None)
        for order_id in list(self._resting):
            order = self.orders[order_id]
            if order.key != (market, symbol) or order.price is None:
                continue
            if order.side == "BUY" and best_ask is not None and best_ask <= order.price + EPS:
                levels = [(p, q) for p, q in sorted(book.asks.items())
                          if p <= order.price + EPS]
            elif order.side == "SELL" and best_bid is not None and best_bid >= order.price - EPS:
                levels = [(p, q) for p, q in sorted(book.bids.items(), reverse=True)
                          if p >= order.price - EPS]
            else:
                continue
            for price, visible in levels:
                if order.remaining <= EPS:
                    break
                consumed_side = "SELL" if order.side == "BUY" else "BUY"
                consumed_key = (market, symbol, consumed_side, price)
                available = max(visible - self._self_consumed.get(consumed_key, 0.0), 0.0)
                take = min(order.remaining, available)
                if take <= EPS:
                    continue
                self._self_consumed[consumed_key] = (
                    self._self_consumed.get(consumed_key, 0.0) + take)
                # 被动挂单按自己的限价成交（价格优先于后来的主动单）。
                self._fill(order, order.price, take, is_maker=True)

    # ------------------------------------------------------------ 记账/回报
    def _fill(self, order: Order, price: float, qty: float, is_maker: bool) -> None:
        qty = min(qty, order.remaining)
        if qty <= EPS:
            return
        fee = qty * price * self.fees.rate(order.market, is_maker)
        self.account.apply_fill(order.market, order.symbol, order.side,
                                qty, price, fee, is_maker)
        total_value = order.avg_price * order.filled_qty + price * qty
        order.filled_qty += qty
        order.remaining -= qty
        order.avg_price = total_value / order.filled_qty if order.filled_qty else 0.0
        order.status = "FILLED" if order.remaining <= EPS else "PARTIAL"
        if order.status == "FILLED":
            self._resting.discard(order.order_id)
        self.fill_count += 1
        self._report_fill(order, price, qty, fee, is_maker)
        self._report_order(order)

    def _report_order(self, order: Order) -> None:
        self._report("order", order.payload())

    def _report_fill(self, order: Order, price: float, qty: float,
                     fee: float, is_maker: bool) -> None:
        self._report("fill", {
            "order_id": order.order_id,
            "client_order_id": order.client_order_id,
            "market": order.market,
            "symbol": order.symbol,
            "side": order.side,
            "price": price,
            "quantity": qty,
            "fee": fee,
            "is_maker": is_maker,
            "liquidity": "MAKER" if is_maker else "TAKER",
        })

    def _report(self, kind: str, payload: dict) -> None:
        payload = dict(payload)
        payload["exchange_ts_ms"] = self.now
        self._schedule(self.now + self.report_latency.sample(), "report",
                       (kind, payload))

    def _deliver(self, payload: tuple[str, dict]) -> None:
        kind, data = payload
        data = dict(data)
        data["report_ts_ms"] = self.now
        if kind == "order":
            self.emit_order(data)
        elif kind == "fill":
            self.emit_fill(data)
        else:
            raise AssertionError(f"未知回报类型: {kind}")

    # ------------------------------------------------------------ 查询
    def open_orders(self, market: str | None = None,
                    symbol: str | None = None) -> list[dict]:
        return [order.payload() for order in self.orders.values()
                if order.status not in TERMINAL
                and (market is None or order.market == market)
                and (symbol is None or order.symbol == symbol)]

    def order(self, order_id: str) -> dict | None:
        order = self.orders.get(order_id)
        return order.payload() if order else None

    def position(self, market: str, symbol: str) -> dict:
        pos = self.account.position(market, symbol)
        return {"market": market, "symbol": symbol, "position": pos.qty,
                "average_entry_price": pos.avg_price or None,
                "realized_pnl": pos.realized_pnl}

    def marks(self) -> dict[tuple[str, str], float]:
        marks = {}
        for market, symbol in self.account.positions:
            book = self.book_getter(market, symbol)
            if book is not None:
                mid, _ = book.mid_spread()
                if mid is not None:
                    marks[(market, symbol)] = mid
        return marks

    def account_snapshot(self) -> dict:
        return self.account.snapshot(self.marks())
