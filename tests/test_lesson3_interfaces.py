"""作业三接口验收：缺页成交、BBO、取消订阅、不可变事件、市场过滤。"""
from __future__ import annotations

from sim_exchange import ParquetEventStore, ParquetReplaySource, SimExchange


def snap(ts=0, uid=100, market="spot"):
    return {"market": market, "symbol": "BTCUSDT", "event_type": "snapshot",
            "recv_ts_ms": ts, "last_update_id": uid,
            "bids": [[100.0, 2.0]], "asks": [[101.0, 1.0]]}


def depth(ts=1, uid=101, market="spot", bid_qty=2.0):
    return {"market": market, "symbol": "BTCUSDT", "event_type": "depth",
            "recv_ts_ms": ts, "U": uid - 1, "u": uid, "pu": uid - 1,
            "bids": [[100.0, bid_qty]], "asks": []}


def trade(ts=2, market="spot", price="101", qty="0.1"):
    return {"market": market, "symbol": "BTCUSDT", "event_type": "trade",
            "recv_ts_ms": ts, "trade_ts_ms": ts, "p": price, "q": qty, "m": False}


class Source:
    def __init__(self, events):
        self._events = events

    def events(self):
        yield from self._events


class Recorder:
    def __init__(self):
        self.books, self.trades, self.bbo, self.statuses = [], [], [], []

    def on_book(self, event):
        self.books.append(event)

    def on_trade(self, event):
        self.trades.append(event)

    def on_bbo(self, event):
        self.bbo.append(event)

    def on_status(self, event):
        self.statuses.append(event["state"])


def test_trade_is_pushed_during_gap_and_before_first_snapshot():
    events = [trade(ts=0), snap(ts=1, uid=100), depth(ts=2, uid=101),
              {"market": "spot", "symbol": "BTCUSDT", "event_type": "gap",
               "recv_ts_ms": 3, "reason": "test"},
              trade(ts=4), depth(ts=5, uid=102),
              snap(ts=6, uid=200), depth(ts=7, uid=201)]
    ex = SimExchange(Source(events))
    rec = Recorder()
    ex.subscribe(rec, ["spot.BTCUSDT.book", "spot.BTCUSDT.trade",
                       "spot.BTCUSDT.status"])
    stats = ex.run()
    trade_times = [e["recv_ts_ms"] for e in rec.trades]
    assert trade_times == [0, 4]          # 启动前 + 缺页期间都要收到
    book_times = [e["recv_ts_ms"] for e in rec.books]
    assert book_times == [1, 2, 6, 7]     # 缺页期间不推订单簿，恢复后推
    assert stats.gaps == 1


def test_bbo_pushes_only_when_best_price_or_quantity_changes():
    events = [snap(0, 100), depth(1, 101, bid_qty=2.5), depth(2, 102, bid_qty=2.5),
              depth(3, 103, bid_qty=3.0)]
    ex = SimExchange(Source(events))
    rec = Recorder()
    ex.subscribe(rec, ["spot.BTCUSDT.bbo"])
    ex.run()
    assert len(rec.bbo) == 3
    assert rec.bbo[0]["bid_price"] == 100 and rec.bbo[0]["bid_qty"] == 2
    assert rec.bbo[1]["bid_qty"] == 2.5
    assert rec.bbo[2]["bid_qty"] == 3.0


def test_unsubscribe_removes_one_strategy_only():
    events = [snap(0, 100), depth(1, 101)]
    ex = SimExchange(Source(events))
    a, b = Recorder(), Recorder()
    sub_a = ex.subscribe(a, ["spot.BTCUSDT.book"])
    ex.subscribe(b, ["spot.BTCUSDT.book"])
    assert ex.unsubscribe(sub_a) == 1
    ex.run()
    assert a.books == [] and len(b.books) == 2


def test_events_are_immutable_and_shared_without_copy():
    events = [snap(0, 100)]
    ex = SimExchange(Source(events))

    class A:
        def __init__(self): self.event = None; self.blocked = False
        def on_book(self, event):
            self.event = event
            try:
                event["book"]["bids"].append((99.0, 1.0))
            except (AttributeError, TypeError):
                self.blocked = True

    class B:
        def __init__(self): self.event = None
        def on_book(self, event): self.event = event

    a, b = A(), B()
    ex.subscribe(a, ["spot.BTCUSDT.book"])
    ex.subscribe(b, ["spot.BTCUSDT.book"])
    ex.run()
    assert a.blocked is True
    assert a.event is b.event          # 同一份冻结对象，没有逐订阅者复制


def test_callback_can_query_book_and_place_order_via_exchange():
    events = [snap(0, 100), trade(20)]
    ex = SimExchange(Source(events))

    class Strategy:
        def __init__(self): self.seen = None; self.placed = None
        def on_book(self, event, exchange):
            self.seen = exchange.book("spot", "BTCUSDT")
            from sim_exchange import OrderRequest
            self.placed = exchange.place_order(
                OrderRequest("spot", "BTCUSDT", "BUY", "LIMIT", 0.1, 100.0, "x"))
            assert exchange.open_orders("spot", "BTCUSDT")
            assert "cash" in exchange.account()

    s = Strategy()
    ex.subscribe(s, ["spot.BTCUSDT.book"])
    ex.run()
    assert s.seen["bids"][0] == (100.0, 2.0)
    assert ex.order(s.placed) is not None


def test_replay_can_read_only_selected_market(tmp_path):
    store = ParquetEventStore(tmp_path)
    store.write_batch([snap(0, 100, "spot"), snap(0, 100, "usdm")])
    spot_events = list(ParquetReplaySource(tmp_path, markets={"spot"}).events())
    assert {e["market"] for e in spot_events} == {"spot"}
    usdm_events = list(ParquetReplaySource(tmp_path, markets={"usdm"}).events())
    assert {e["market"] for e in usdm_events} == {"usdm"}
