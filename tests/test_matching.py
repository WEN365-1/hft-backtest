"""作业三撮合验收：四种挂单成交、部分成交、撤单竞争、连续市价单。"""
from __future__ import annotations

import pytest

from sim_exchange import OrderRequest, SimExchange


def snap(ts=0, uid=100, bids=((100.0, 2.0), (99.0, 3.0)),
         asks=((101.0, 1.0), (102.0, 2.0)), market="usdm"):
    return {"market": market, "symbol": "BTCUSDT", "event_type": "snapshot",
            "recv_ts_ms": ts, "last_update_id": uid,
            "bids": [list(x) for x in bids], "asks": [list(x) for x in asks]}


def depth(ts, uid, bids=(), asks=(), market="usdm"):
    return {"market": market, "symbol": "BTCUSDT", "event_type": "depth",
            "recv_ts_ms": ts, "U": uid - 1, "u": uid, "pu": uid - 1,
            "bids": [list(x) for x in bids], "asks": [list(x) for x in asks]}


def trade(ts, price, qty, m=False, market="usdm"):
    return {"market": market, "symbol": "BTCUSDT", "event_type": "trade",
            "recv_ts_ms": ts, "trade_ts_ms": ts, "p": str(price), "q": str(qty),
            "m": m}


class Source:
    def __init__(self, events):
        self._events = events

    def events(self):
        yield from self._events


class Probe:
    def __init__(self, actions=None):
        self.actions = actions or {}
        self.fired = set()
        self.books, self.trades, self.orders, self.fills, self.bbo, self.status = (
            [], [], [], [], [], [])
        self.exchange = None

    def _fire(self, event, exchange):
        ts = event.get("recv_ts_ms")
        if ts not in self.fired and ts in self.actions:
            self.fired.add(ts)
            self.actions[ts](exchange)

    def on_book(self, event, exchange):
        self.books.append(event)
        self._fire(event, exchange)

    def on_trade(self, event, exchange):
        self.trades.append(event)
        self._fire(event, exchange)

    def on_order(self, event, exchange):
        self.orders.append(event)

    def on_fill(self, event, exchange):
        self.fills.append(event)

    def on_bbo(self, event, exchange):
        self.bbo.append(event)

    def on_status(self, event, exchange):
        self.status.append(event)


TOPICS = ["usdm.BTCUSDT.book", "usdm.BTCUSDT.trade", "usdm.BTCUSDT.order",
          "usdm.BTCUSDT.fill", "usdm.BTCUSDT.bbo", "usdm.BTCUSDT.status"]


def run(events, actions=None, **kwargs):
    ex = SimExchange(Source(events), **kwargs)
    probe = Probe(actions)
    ex.subscribe(probe, TOPICS)
    stats = ex.run()
    return ex, probe, stats


def buy_limit(price, qty, client="c"):
    return OrderRequest("usdm", "BTCUSDT", "BUY", "LIMIT", qty, price, client)


def buy_market(qty, client="m"):
    return OrderRequest("usdm", "BTCUSDT", "BUY", "MARKET", qty, None, client)


def test_market_buy_walks_two_ask_levels():
    events = [snap(0, bids=((100, 2),), asks=((101, 1), (102, 2))),
              trade(20, 101, 0.1)]
    ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_market(2.5))},
                       order_latency_ms=10, report_latency_ms=5)
    assert [round(f["price"], 6) for f in probe.fills] == [101.0, 102.0]
    assert [round(f["quantity"], 6) for f in probe.fills] == [1.0, 1.5]
    assert probe.fills[-1]["is_maker"] is False
    assert ex.order(probe.orders[0]["order_id"])["status"] == "FILLED"
    assert ex.position("usdm", "BTCUSDT")["position"] == pytest.approx(2.5)
    # 101*1 + 102*1.5 = 254；taker 0.05%。
    assert ex.account()["fees_paid"] == pytest.approx(254 * 0.0005)


def test_marketable_limit_fills_then_rests_and_fills_remainder():
    events = [snap(0, bids=((100, 2),), asks=((101, 1), (102, 1))),
              trade(20, 101, 1, m=True)]
    ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_limit(101, 2))},
                       order_latency_ms=10, report_latency_ms=5)
    assert [round(f["quantity"], 6) for f in probe.fills] == [1.0, 1.0]
    assert {round(f["price"], 6) for f in probe.fills} == {101.0}
    assert ex.order(probe.orders[0]["order_id"])["status"] == "FILLED"


def test_resting_buy_fills_when_best_ask_drops_to_bid():
    events = [snap(0, bids=((100, 2),), asks=((101, 1),)),
              depth(20, 101, asks=((101, 0), (100, 1)))]
    ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_limit(100, 1))},
                       order_latency_ms=10, report_latency_ms=5)
    assert len(probe.fills) == 1
    assert probe.fills[0]["price"] == 100
    assert probe.fills[0]["is_maker"] is True
    assert ex.order(probe.orders[0]["order_id"])["status"] == "FILLED"


def test_resting_buy_fills_when_aggressive_sell_trades_through_bid():
    events = [snap(0, bids=((100, 2),), asks=((101, 1),)),
              trade(20, 99, 1, m=True)]
    ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_limit(100, 1))},
                       order_latency_ms=10, report_latency_ms=5)
    assert len(probe.fills) == 1
    assert probe.fills[0]["price"] == 100
    assert ex.order(probe.orders[0]["order_id"])["status"] == "FILLED"


def test_queue_ahead_is_consumed_before_same_price_fill():
    events = [snap(0, bids=((100, 3),), asks=((101, 1),)),
              trade(20, 100, 1, m=True),
              trade(30, 100, 3, m=True)]
    ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_limit(100, 1))},
                       order_latency_ms=10, report_latency_ms=5)
    assert len(probe.fills) == 1
    assert probe.fills[0]["price"] == 100
    assert probe.fills[0]["quantity"] == pytest.approx(1.0)
    # 第一笔只消耗队列，第二笔消耗剩余 2 后成交 1。
    assert ex.order(probe.orders[0]["order_id"])["status"] == "FILLED"


def test_partial_fill_then_cancel_arrives_after_fill():
    def cancel_after_first_fill(exchange):
        if not hasattr(exchange, "_probe_cancel_done"):
            exchange._probe_cancel_done = True
            exchange.cancel_order(probe.orders[0]["order_id"])

    events = [snap(0, bids=((100, 2),), asks=((101, 1),)),
              trade(20, 100, 3, m=True),   # 队列 2 先消耗，剩余 1 成交
              trade(30, 100, 1, m=True)]   # 撤单在 35 到达，30 仍可成交
    ex = SimExchange(Source(events), order_latency_ms=10,
                     cancel_latency_ms=10, report_latency_ms=5)
    probe = Probe({0: lambda x: x.place_order(buy_limit(100, 2))})
    # 第一笔成交回报在 25；在 on_fill 里撤单，撤单 35 到交易所。
    original = probe.on_fill
    def on_fill(event, exchange):
        original(event, exchange)
        if event["order_id"] == probe.orders[0]["order_id"] and not getattr(exchange, "_c", False):
            exchange._c = True
            exchange.cancel_order(event["order_id"])
    probe.on_fill = on_fill
    ex.subscribe(probe, TOPICS)
    ex.run()
    order = ex.order(probe.orders[0]["order_id"])
    assert order["status"] == "FILLED"
    assert order["filled_quantity"] == pytest.approx(2.0)
    # 撤单没有把剩余量撤掉：两笔成交合计 2。
    assert sum(f["quantity"] for f in probe.fills) == pytest.approx(2.0)


def test_cancel_and_trade_same_timestamp_trade_wins():
    def cancel_at_30(exchange):
        exchange.cancel_order(probe.orders[0]["order_id"])

    events = [snap(0, bids=((100, 1),), asks=((101, 1),)),
              depth(20, 101, bids=((100, 1),)),
              trade(30, 100, 2, m=True)]
    ex = SimExchange(Source(events), order_latency_ms=10,
                     cancel_latency_ms=20, report_latency_ms=5)
    probe = Probe({0: lambda x: x.place_order(buy_limit(100, 1))})
    original = probe.on_book
    def on_book(event, exchange):
        original(event, exchange)
        if event["recv_ts_ms"] == 20:
            cancel_at_30(exchange)
    probe.on_book = on_book
    ex.subscribe(probe, TOPICS)
    ex.run()
    # 撤单 40 到，成交在 30；成交优先，订单 FILLED。
    assert ex.order(probe.orders[0]["order_id"])["status"] == "FILLED"


def test_two_consecutive_market_orders_do_not_reuse_self_consumed_liquidity():
    events = [snap(0, bids=((99, 1),), asks=((100, 1),)),
              trade(20, 100, 0.1),
              depth(40, 101, asks=((100, 1),)),
              trade(60, 100, 0.1)]
    actions = {
        0: lambda x: x.place_order(buy_market(2)),
        20: lambda x: x.place_order(buy_market(0.5)),
        40: lambda x: x.place_order(buy_market(0.5)),
    }
    ex, probe, _ = run(events, actions, order_latency_ms=10, report_latency_ms=5)
    # 第一笔吃 1；第二笔在盘口更新前不能再吃同一份 1；第三笔在更新后才能吃。
    assert len(probe.fills) == 2
    assert sum(f["quantity"] for f in probe.fills) == pytest.approx(1.5)


def test_order_never_fills_before_arrival_or_reports_before_latency():
    events = [snap(0), trade(5, 101, 0.1), trade(10, 101, 0.1),
              trade(15, 101, 0.1), trade(20, 101, 0.1)]
    ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_market(1))},
                       order_latency_ms=10, report_latency_ms=5)
    assert len(probe.fills) == 1
    assert probe.fills[0]["exchange_ts_ms"] == 10
    assert probe.fills[0]["report_ts_ms"] == 15


def test_queue_models_differ_after_new_orders_join_and_cancel():
    events = [snap(0, bids=((100, 2),), asks=((101, 1),)),
              depth(20, 101, bids=((100, 5),)),   # 新挂单排在我们后面
              depth(30, 102, bids=((100, 2),)),   # 撤 3 手
              trade(40, 100, 1, m=True)]
    def output(model):
        ex, probe, _ = run(events, {0: lambda x: x.place_order(buy_limit(100, 1))},
                           order_latency_ms=10, report_latency_ms=5,
                           cancel_model=model)
        order = ex.order(probe.orders[0]["order_id"])
        return order, probe
    back, probe_back = output("back")
    pro, probe_pro = output("pro_rata")
    # trade 已消耗 1：back 前方剩 1；pro_rata 前方归零并成交 0.2。
    assert back["queue_ahead"] == pytest.approx(1.0)
    assert pro["queue_ahead"] == pytest.approx(0.0)
    assert sum(f["quantity"] for f in probe_back.fills) == 0
    assert sum(f["quantity"] for f in probe_pro.fills) == pytest.approx(0.2)
