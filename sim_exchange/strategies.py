"""示例策略：每秒输出中间价、价差、过去一秒主动买卖量差。"""
from __future__ import annotations

from collections import deque

from .interfaces import OrderRequest
from .storage import replay_time_ms


class OneSecondMetricsStrategy:
    def __init__(self, name: str = "metrics", verbose: bool = True):
        self.name, self.verbose = name, verbose
        self.books: dict[tuple[str, str], dict] = {}
        self.trades: dict[tuple[str, str], deque[tuple[int, float]]] = {}
        self.samples: list[dict] = []
        self.statuses: list[dict] = []
        self._last_second: dict[tuple[str, str], int] = {}

    def on_book(self, event: dict) -> None:
        key = (event["market"], event["symbol"])
        self.books[key] = event["book"]
        self._sample(key, replay_time_ms(event))

    def on_trade(self, event: dict) -> None:
        # m=true 表示买方是 maker，因此是主动卖，记为负量。
        key = (event["market"], event["symbol"])
        qty = float(event["q"])
        self.trades.setdefault(key, deque()).append(
            (replay_time_ms(event), -qty if event["m"] else qty))
        self._sample(key, replay_time_ms(event))

    def on_status(self, event: dict) -> None:
        self.statuses.append(event)
        if event['state'] == 'gap':
            self.books.pop((event['market'], event['symbol']), None)

    def _sample(self, key: tuple[str, str], now: int) -> None:
        trades = self.trades.setdefault(key, deque())
        while trades and trades[0][0] < now - 1000:
            trades.popleft()
        second = now // 1000
        book = self.books.get(key)
        if (self._last_second.get(key) == second or not book
                or not book["bids"] or not book["asks"]):
            return
        market, symbol = key
        bid, ask = book["bids"][0][0], book["asks"][0][0]
        sample = {"second": second, "market": market, "symbol": symbol,
                  "mid": (bid + ask) / 2, "spread": ask - bid,
                  "signed_volume_1s": sum(q for _, q in trades)}
        self.samples.append(sample)
        self._last_second[key] = second
        if self.verbose:
            print(f"[{self.name}] {market}.{symbol} mid={sample['mid']:.2f} "
                  f"spread={sample['spread']:.2f} "
                  f"signed_volume_1s={sample['signed_volume_1s']:.4f}")


class BrokenStrategy:
    """测试异常隔离：回调必失败，但不应中断交易所或其他策略。"""
    def on_book(self, event):
        raise RuntimeError("intentional strategy failure")

    def on_trade(self, event):
        raise RuntimeError("intentional strategy failure")

    def on_status(self, event):
        raise RuntimeError("intentional strategy failure")


class LegacyImbalanceStrategy:
    """第 1 课不平衡度策略的迁移版：同一段数据在新模拟交易所上重跑。"""

    def __init__(self, market="usdm", symbol="BTCUSDT", levels=3,
                 threshold=0.30, hold_seconds=5.0, qty=1.0, verbose=False):
        self.market, self.symbol = market, symbol
        self.levels, self.threshold = levels, threshold
        self.hold_ms, self.qty = int(hold_seconds * 1000), qty
        self.verbose = verbose
        self.position = 0.0
        self.entry_ts = None
        self.pending_open = False
        self.pending_close = False
        self.fills = []
        self.orders = []

    def _imbalance(self, book) -> float | None:
        bids = book.get("bids") or ()
        asks = book.get("asks") or ()
        if not bids or not asks:
            return None
        bid_vol = sum(float(q) for _, q in bids[:self.levels])
        ask_vol = sum(float(q) for _, q in asks[:self.levels])
        total = bid_vol + ask_vol
        return (bid_vol - ask_vol) / total if total else None

    def on_book(self, event, exchange):
        if event["market"] != self.market or event["symbol"] != self.symbol:
            return
        now = int(event["recv_ts_ms"])
        book = event["book"]
        if self.position == 0 and not self.pending_open:
            imb = self._imbalance(book)
            if imb is not None and imb > self.threshold:
                self.pending_open = True
                exchange.place_order(OrderRequest(
                    self.market, self.symbol, "BUY", "MARKET", self.qty,
                    None, "legacy-open"))
        elif self.position > 0 and not self.pending_close and self.entry_ts is not None:
            if now - self.entry_ts >= self.hold_ms:
                self.pending_close = True
                exchange.place_order(OrderRequest(
                    self.market, self.symbol, "SELL", "MARKET", self.position,
                    None, "legacy-close"))

    def on_fill(self, event, exchange):
        if event["market"] != self.market or event["symbol"] != self.symbol:
            return
        self.fills.append(dict(event))
        if event["side"] == "BUY":
            if self.position <= 0:
                self.entry_ts = int(event.get("report_ts_ms") or event["exchange_ts_ms"])
            self.position += float(event["quantity"])
        else:
            self.position -= float(event["quantity"])
            if self.position <= 1e-12:
                self.position = 0.0
                self.entry_ts = None

    def on_order(self, event, exchange):
        if event["market"] != self.market or event["symbol"] != self.symbol:
            return
        self.orders.append(dict(event))
        if event["status"] in {"FILLED", "CANCELED", "REJECTED"}:
            self.pending_open = self.pending_close = False

    def on_status(self, event):
        return

    def close_all(self, exchange):
        if self.position > 1e-12:
            exchange.place_order(OrderRequest(
                self.market, self.symbol, "SELL", "MARKET", self.position,
                None, "legacy-final-close"))


class QuoteBothSidesStrategy:
    """一直在买一/卖一挂单的简单做市策略，用于比较两种撤单模型。"""

    def __init__(self, market="usdm", symbol="BTCUSDT", qty=0.001,
                 max_position=0.01, verbose=False):
        self.market, self.symbol = market, symbol
        self.qty, self.max_position = qty, max_position
        self.verbose = verbose
        self.position = 0.0
        self.active = {}
        self.orders_placed = 0
        self.quoted_qty = 0.0
        self.fills = []

    def on_book(self, event, exchange):
        if (event['market'], event['symbol']) != (self.market, self.symbol):
            return
        book = event['book']
        for side, levels, sign in [('BUY', book['bids'], 1), ('SELL', book['asks'], -1)]:
            price = levels[0][0] if levels else None
            room = self.max_position - sign * self.position
            if side in self.active:
                oid, old_price = self.active[side]
                if price != old_price or room <= 1e-12:
                    exchange.cancel_order(oid)
                continue
            if price is not None and room + 1e-12 >= self.qty:
                req = OrderRequest(self.market, self.symbol, side, 'LIMIT', self.qty,
                                   price, f'q-{self.orders_placed}')
                self.active[side] = (exchange.place_order(req), price)
                self.orders_placed += 1
                self.quoted_qty += self.qty

    def on_fill(self, event, exchange):
        if event["market"] != self.market or event["symbol"] != self.symbol:
            return
        self.fills.append(dict(event))
        signed = float(event["quantity"]) * (1 if event["side"] == "BUY" else -1)
        self.position += signed

    def on_order(self, event, exchange):
        side = event['side']
        if (event['status'] in {'FILLED', 'CANCELED', 'REJECTED'}
                and side in self.active and self.active[side][0] == event['order_id']):
            del self.active[side]

    def on_status(self, event, exchange):
        if event['state'] == 'gap':
            for oid, _ in self.active.values():
                exchange.cancel_order(oid)
