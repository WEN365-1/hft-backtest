"""模拟交易所：行情重建、订阅推送、订单/撮合/账户与不可变事件。"""
from __future__ import annotations

import inspect
import logging
from collections import defaultdict
from dataclasses import dataclass, field

from .account import FeeSchedule
from .events import freeze
from .interfaces import OrderRequest
from .matching import LatencyModel, MatchEngine
from .orderbook import SyncedOrderBook, compare_top, levels
log = logging.getLogger(__name__)


@dataclass
class ValidationStats:
    snapshot_comparisons: int = 0
    exact_matches: int = 0
    snapshot_skipped_stale: int = 0
    snapshot_skipped_crossed: int = 0
    snapshot_pending: int = 0
    gaps: int = 0
    callback_errors: int = 0
    coverage_levels_added: int = 0
    mismatch_details: list[dict] = field(default_factory=list)
    comparisons_by_market: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    matches_by_market: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    pushed: dict[str, int] = field(default_factory=lambda: defaultdict(int))

    @property
    def consistency(self) -> float | None:
        return self.exact_matches / self.snapshot_comparisons if self.snapshot_comparisons else None


@dataclass(frozen=True)
class Subscription:
    id: int
    strategy: object
    topics: frozenset[str]


class SimExchange:
    def __init__(self, source, *, markets: set[str] | None = None,
                 fees: FeeSchedule | None = None, initial_cash: float = 100_000.0,
                 order_latency_ms: int | LatencyModel = 5,
                 cancel_latency_ms: int | LatencyModel = 5,
                 report_latency_ms: int | LatencyModel = 5,
                 cancel_model: str = "back"):
        self.source = source
        self.markets = set(markets) if markets else None
        self._subscriptions: list[Subscription] = []
        self._sub_seq = 0
        self._books: dict[tuple[str, str], SyncedOrderBook] = {}
        self._held: dict[tuple[str, str], bool] = defaultdict(bool)
        self._pending: dict[tuple[str, str], list[dict]] = defaultdict(list)
        self._snapshot_checks: dict[tuple[str, str], list[dict]] = defaultdict(list)
        self._last_bbo: dict[tuple[str, str], tuple] = {}
        self._running = False
        self.stats = ValidationStats()
        self._engine = MatchEngine(
            self._book_state, self._emit_order, self._emit_fill,
            fees=fees, initial_cash=initial_cash,
            order_latency_ms=order_latency_ms,
            cancel_latency_ms=cancel_latency_ms,
            report_latency_ms=report_latency_ms,
            cancel_model=cancel_model,
        )

    # ------------------------------------------------------------ 订阅
    def subscribe(self, strategy, topics: list[str]) -> Subscription:
        self._sub_seq += 1
        subscription = Subscription(self._sub_seq, strategy, frozenset(topics))
        self._subscriptions.append(subscription)
        # 兼容旧式策略：回调不接收 exchange 时，也可以通过属性拿到交易所。
        try:
            strategy.exchange = self
        except Exception:
            pass
        return subscription

    def unsubscribe(self, target) -> int:
        """按 Subscription 或 strategy 取消订阅；返回移除的数量。"""
        before = len(self._subscriptions)
        if isinstance(target, Subscription):
            self._subscriptions = [s for s in self._subscriptions if s.id != target.id]
        else:
            self._subscriptions = [s for s in self._subscriptions if s.strategy is not target]
        return before - len(self._subscriptions)

    def _topics(self) -> list[frozenset[str]]:
        return [s.topics for s in self._subscriptions]

    # ------------------------------------------------------------ 查询/下单
    def _book_state(self, market: str, symbol: str) -> SyncedOrderBook:
        key = (market, symbol)
        if key not in self._books:
            self._books[key] = SyncedOrderBook(market, symbol)
        return self._books[key]

    def book(self, market: str, symbol: str, depth: int = 20) -> dict:
        return self._book_state(market, symbol).top(depth)

    def flush(self) -> None:
        if self._running:
            raise RuntimeError('回放中不能提前投递未来回报')
        self._engine.flush()

    def place_order(self, request: OrderRequest) -> str:
        return self._engine.place(request, now=self._engine.now)

    def cancel_order(self, order_id: str) -> bool:
        return self._engine.cancel(order_id, now=self._engine.now)

    def open_orders(self, market: str | None = None, symbol: str | None = None) -> list[dict]:
        return self._engine.open_orders(market, symbol)

    def order(self, order_id: str) -> dict | None:
        return self._engine.order(order_id)

    def position(self, market: str, symbol: str) -> dict:
        return self._engine.position(market, symbol)

    def account(self) -> dict:
        return self._engine.account_snapshot()

    # ------------------------------------------------------------ 回调
    @staticmethod
    def _accepts_exchange(callback) -> bool:
        try:
            params = list(inspect.signature(callback).parameters.values())
        except (TypeError, ValueError):
            return False
        positional = [p for p in params if p.kind in (
            inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)]
        return len(positional) >= 2 or any(
            p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)

    def _notify(self, strategy, callback: str, payload) -> None:
        # 事件已在 _publish 中冻结一次；这里不再 deepcopy。
        try:
            fn = getattr(strategy, callback)
            if self._accepts_exchange(fn):
                fn(payload, self)
            else:
                fn(payload)
        except Exception:
            self.stats.callback_errors += 1
            log.exception("策略 %r 的 %s 回调失败，已隔离", strategy, callback)

    def _publish(self, topic: str, callback: str, payload: dict) -> None:
        if not self._subscriptions:
            return
        frozen = freeze(payload)
        delivered = 0
        for subscription in self._subscriptions:
            if topic in subscription.topics or "*" in subscription.topics:
                self._notify(subscription.strategy, callback, frozen)
                delivered += 1
        self.stats.pushed[callback] += delivered

    def _emit_order(self, payload: dict) -> None:
        self._publish(f"{payload['market']}.{payload['symbol']}.order",
                      "on_order", payload)

    def _emit_fill(self, payload: dict) -> None:
        self._publish(f"{payload['market']}.{payload['symbol']}.fill",
                      "on_fill", payload)

    def _status(self, market: str, symbol: str, state: str, reason: str = "") -> None:
        self._publish(f"{market}.{symbol}.status", "on_status", {
            "market": market, "symbol": symbol, "state": state, "reason": reason,
        })

    def _publish_book(self, base_topic: str, event: dict, book: SyncedOrderBook) -> None:
        topic = f"{base_topic}.book"
        if any(topic in topics or "*" in topics for topics in self._topics()):
            self._publish(topic, "on_book", {**event, "book": book.top(20)})

    def _publish_bbo(self, base_topic: str, event: dict, book: SyncedOrderBook) -> None:
        topic = f'{base_topic}.bbo'
        if not any(topic in s.topics or '*' in s.topics for s in self._subscriptions):
            return
        bid, ask = book.best_bid(), book.best_ask()
        key = (book.market, book.symbol)
        if self._last_bbo.get(key) == (bid, ask):
            return
        self._last_bbo[key] = (bid, ask)
        self._publish(topic, 'on_bbo', {
            'market': book.market, 'symbol': book.symbol,
            'recv_ts_ms': event.get('recv_ts_ms'),
            'last_update_id': book.last_update_id,
            'bid_price': bid[0] if bid else None,
            'bid_qty': bid[1] if bid else None,
            'ask_price': ask[0] if ask else None,
            'ask_qty': ask[1] if ask else None,
        })

    # ------------------------------------------------------------ 快照核验
    def _compare_snapshot(self, book: SyncedOrderBook, snapshot: dict) -> None:
        assert book.last_update_id == int(snapshot["last_update_id"])
        self.stats.snapshot_comparisons += 1
        self.stats.comparisons_by_market[book.market] += 1
        matched = compare_top(book, snapshot, 20)
        self.stats.exact_matches += int(matched)
        self.stats.matches_by_market[book.market] += int(matched)
        if not matched:
            self.stats.mismatch_details.append({
                "market": book.market, "symbol": book.symbol,
                "last_update_id": book.last_update_id,
                "snapshot_recv_ts_ms": snapshot["recv_ts_ms"],
                "local_top20": book.top(20),
                "snapshot_top20": {"bids": levels(snapshot["bids"])[:20],
                                   "asks": levels(snapshot["asks"])[:20]},
            })
        self.stats.coverage_levels_added += book.extend_snapshot_coverage(snapshot)

    def _check_pending_snapshots(self, key, book: SyncedOrderBook) -> None:
        waiting = []
        for snapshot in self._snapshot_checks[key]:
            snapshot_id = int(snapshot["last_update_id"])
            if book.last_update_id < snapshot_id:
                waiting.append(snapshot)
            elif book.last_update_id == snapshot_id:
                self._compare_snapshot(book, snapshot)
            else:
                self.stats.snapshot_skipped_crossed += 1
        self._snapshot_checks[key] = waiting

    # ------------------------------------------------------------ 主循环
    def run(self) -> ValidationStats:
        if self._running:
            raise RuntimeError('交易所正在回放中')
        self._running = True
        try:
            self._replay()
            self._engine.flush()
        finally:
            self._running = False
        self.stats.snapshot_pending = sum(len(x) for x in self._snapshot_checks.values())
        return self.stats

    def _replay(self) -> None:
        for event in self.source.events():
            market, symbol, kind = event["market"], event["symbol"], event["event_type"]
            if self.markets is not None and market not in self.markets:
                continue
            key = (market, symbol)
            book = self._book_state(market, symbol)
            base_topic = f"{market}.{symbol}"
            ts = int(event['recv_ts_ms'] if event.get('replay_ts_ms') is None else event['replay_ts_ms'])
            # 先处理同毫秒的全部行情，再处理同刻到达的撤单和回报。
            self._engine.advance_before(ts)
            self._engine.now = ts

            if kind == "gap":
                book.invalidate()
                self._pending[key].clear()
                self._snapshot_checks[key].clear()
                self._last_bbo.pop(key, None)
                self._held[key] = True
                self.stats.gaps += 1
                self._status(market, symbol, "gap", event.get("reason") or "recorded gap")
                continue

            # 缺页期间：只暂停订单簿推送；成交仍然推给策略。
            if self._held[key] and kind != "snapshot":
                if kind == "depth":
                    self._pending[key].append(event)
                elif kind == "trade":
                    self._publish(f"{base_topic}.trade", "on_trade", event)
                continue

            if kind == "snapshot":
                if book.synced and book.last_update_id:
                    snapshot_id = int(event["last_update_id"])
                    if book.last_update_id == snapshot_id:
                        self._compare_snapshot(book, event)
                    elif book.last_update_id < snapshot_id:
                        self._snapshot_checks[key].append(event)
                    else:
                        self.stats.snapshot_skipped_stale += 1
                    self._publish_book(base_topic, event, book)
                    self._publish_bbo(base_topic, event, book)
                    continue
                was_held = self._held[key]
                book.apply_snapshot(event)
                self._held[key] = False
                pending = sorted(self._pending.pop(key, []),
                                 key=lambda x: (x["recv_ts_ms"], x.get("seq") or 0))
                for index, buffered in enumerate(pending):
                    result = book.apply_depth(buffered)
                    if result == "gap":
                        self._held[key] = True
                        self._pending[key] = pending[index:]
                        self.stats.gaps += 1
                        self._status(market, symbol, "gap", "initial snapshot mismatch")
                        break
                self._engine.on_book_update(market, symbol, event)
                if was_held and not self._held[key]:
                    self._status(market, symbol, "ready", "resynchronized")
                if not self._held[key]:
                    self._publish_book(base_topic, event, book)
                    self._publish_bbo(base_topic, event, book)
            elif kind == "depth":
                if not book.synced:
                    self._pending[key].append(event)
                    continue
                result = book.apply_depth(event)
                if result == "gap":
                    self._held[key] = True
                    self._pending[key] = [event]
                    self.stats.gaps += 1
                    self._status(market, symbol, "gap", "depth sequence gap")
                elif result == "ok":
                    self._check_pending_snapshots(key, book)
                    self._engine.on_book_update(market, symbol, event)
                    self._publish_book(base_topic, event, book)
                    self._publish_bbo(base_topic, event, book)
            elif kind == "trade":
                # 程序刚启动、尚未拿到第一张快照时也照常推送成交。
                self._publish(f"{base_topic}.trade", "on_trade", event)
                if book.synced:
                    self._engine.on_trade(event)
            else:
                raise ValueError(f"未知事件类型: {kind}")
