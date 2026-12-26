"""Build the standalone offline replay from a local, unmodified capture.

From the repository root run: python lesson3_bonus/build_replay.py
Keep real-capture output outside Git. To rebuild the synthetic teaching file,
run: python lesson3_bonus/build_replay.py --demo
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sim_exchange.exchange import SimExchange
from sim_exchange.matching import MatchEngine
from sim_exchange.sources import ParquetReplaySource
from sim_exchange.strategies import QuoteBothSidesStrategy

MARKET, SYMBOL = "usdm", "BTCUSDT"
KEY = MARKET, SYMBOL
SEND, CANCEL, REPORT = 50, 50, 10
SIZE = 0.001


class TimelineEngine(MatchEngine):
    """Observe the same matching and reporting methods the unmodified strategy uses."""

    def __init__(self, exchange):
        super().__init__(exchange._book_state, exchange._emit_order, exchange._emit_fill,
                         order_latency_ms=SEND, cancel_latency_ms=CANCEL,
                         report_latency_ms=REPORT, cancel_model="back")
        self.frames = []
        self.books = []
        self.latest = {}
        self.book_id = None
        self.market_trade = None

    def record(self, kind, order=None, detail=None):
        book = self.book_getter(*KEY)
        if not self.books or self.book_id != book.last_update_id:
            self.book_id = book.last_update_id
            top = book.top(5)
            self.books.append([top["bids"], top["asks"]])
        orders = []
        for side in ("BUY", "SELL"):
            current = self.latest.get(side)
            if current is None:
                orders.append(None)
                continue
            visible = self.reported_orders[current.order_id]
            orders.append(dict(id=current.order_id, p=current.price, s=current.status,
                               q=current.queue_ahead, v=visible["status"],
                               aq=visible["queue_ahead"],
                               pending=current.cancel_requested_ts is not None))
        self.frames.append(dict(t=self.now, event=kind, b=len(self.books)-1,
                               id=order.order_id if order else None, orders=orders,
                               side=order.side if order else None, price=order.price if order else None,
                               actual=round(self.account.position(*KEY).qty, 8),
                               seen=round(self.reported_account.position(*KEY).qty, 8),
                               detail=detail))

    def place(self, req, now=None):
        oid = super().place(req, now)
        order = self.orders[oid]
        self.latest[order.side] = order
        self.record("send", order)
        return oid

    def cancel(self, order_id, now=None):
        order = self.orders[order_id]
        fresh = order.cancel_requested_ts is None
        accepted = super().cancel(order_id, now)
        if fresh and accepted:
            self.record("cancel", order)
        return accepted

    def _cancel_arrive(self, order):
        super()._cancel_arrive(order)
        self.record("canceled" if order.status == "CANCELED" else "late", order)

    def _report_order(self, order):
        super()._report_order(order)
        if order.status == "NEW":
            self.record("arrive", order)

    def on_trade(self, event):
        self.market_trade = [float(event["p"]), float(event["q"]), int(event["a"])]
        try:
            super().on_trade(event)
        finally:
            self.market_trade = None

    def _set_ahead(self, order, qty):
        before = order.queue_ahead
        super()._set_ahead(order, qty)
        if before != qty:
            change = "join" if order.order_id not in self._resting else "queue"
            self.record(change, order, {"before": before, "trade": self.market_trade})

    def _report_fill(self, order, price, qty, fee, is_maker):
        super()._report_fill(order, price, qty, fee, is_maker)
        self.record("fill", order, {"price": price, "qty": qty, "fee": fee,
                                    "maker": is_maker, "trade": self.market_trade})

    def _deliver(self, payload):
        kind, values = payload
        super()._deliver(payload)
        order = self.orders[values["order_id"]]
        self.record({"queue": "progress", "fill": "notice", "order": "ack"}[kind],
                    order, {"sent": values["exchange_ts_ms"], "status": values.get("status")})


class Quote(QuoteBothSidesStrategy):
    def __init__(self, start):
        super().__init__(qty=SIZE, max_position=0.01)
        self.start = start

    def on_book(self, event, exchange):
        if event["recv_ts_ms"] >= self.start:
            exchange._engine.record("book")
            super().on_book(event, exchange)


def capture(root, day, seconds):
    start = int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp() * 1000)
    feed = ParquetReplaySource(root / day / "raw", start - 90000,
                               start + seconds * 1000 - 1, markets={MARKET})
    return simulate(feed, day, start, seconds)


class TeachingFeed:
    """Vary only the first trade-through time, to isolate the cancel race."""

    def __init__(self, extra_ms):
        self.extra_ms = extra_ms

    def events(self):
        common = {"market": MARKET, "symbol": SYMBOL}
        yield dict(common, event_type="snapshot", recv_ts_ms=0, last_update_id=100,
                   bids=[[100-i, .004 + .001*i] for i in range(8)],
                   asks=[[101+i, .004 + .001*i] for i in range(8)])
        uid, tid = 100, 0
        # One fixed book path. The 400/401 ms market trade either wins or loses
        # the race with the cancel sent at 350 ms and delivered at 400 ms.
        for ts, kind, price, qty in [
            (140, "sell", 100, .003), (200, "bids", 100, .001),
            (350, "bids", 100, 0), (400+self.extra_ms, "sell", 99, .001),
            (490, "asks", 101, 0), (520, "buy", 102, .001),
            (620, "asks", 102, .005), (710, "sell", 99, .002),
            (800, "sell", 99, .004), (900, "bids", 99, 0),
            (1000, "buy", 102, .004), (1110, "buy", 102, .002),
            (1200, "asks", 101, .006), (1300, "bids", 99, .005),
            (1390, "bids", 99, .004), (1550, "asks", 101, 0),
            (1590, "buy", 102, .001), (1680, "asks", 102, .008),
            (1750, "sell", 99, .002), (1900, "bids", 99, .002),
            (2000, "bids", 99, .003)
        ]:
            event = dict(common, recv_ts_ms=ts)
            if kind in ("bids", "asks"):
                event.update(event_type="depth", U=uid, u=uid+1, pu=uid, bids=[], asks=[])
                event[kind] = [[price, qty]]
                uid += 1
            else:
                tid += 1
                event.update(event_type="trade", trade_ts_ms=ts, p=price, q=qty,
                             m=kind == "sell", a=tid)
            yield event


def teaching_case(extra_ms):
    name = "同毫秒成交" if not extra_ms else "晚 1 毫秒"
    clip = simulate(TeachingFeed(extra_ms), name, 0, 2)
    expected = "canceled" if extra_ms else "late"
    decisions = [(f["event"], f["t"]) for f in clip["frames"] if
                 f["id"] == "usdm-1" and f["event"] in ("late", "canceled")]
    if decisions != [(expected, 400)]:
        raise ValueError("Unexpected cancel race result")
    clip.update(synthetic=True, extra_ms=extra_ms)
    return clip


def simulate(feed, day, start, seconds):
    exchange = SimExchange(feed)
    engine = TimelineEngine(exchange)
    exchange._engine = engine
    quote = Quote(start)
    exchange.subscribe(quote, [f"{MARKET}.{SYMBOL}.{k}" for k in ["book", "order", "fill", "status"]])
    stats = exchange.run()
    frames = engine.frames
    if not frames or stats.gaps or stats.callback_errors:
        raise ValueError(f"Cannot replay {day}: {len(frames)} frames, {stats.gaps} gaps, "
                         f"{stats.callback_errors} callback errors. Check the local capture.")
    if not all(a["t"] <= b["t"] for a, b in zip(frames, frames[1:])):
        raise ValueError("Non-monotone replay clock")
    for kind, receipt in [("fill", "notice"), ("canceled", "ack")]:
        events = [(x["id"], x["t"] + REPORT) for x in frames if x["event"] == kind]
        reports = [(x["id"], x["t"]) for x in frames if x["event"] == receipt
                   and (receipt != "ack" or x["detail"]["status"] == "CANCELED")]
        if events != reports:
            raise ValueError("Report timeline is inconsistent")
    if engine.fill_count != len(quote.fills) or frames[-1]["seen"] != frames[-1]["actual"]:
        raise ValueError("Visible and actual accounts did not converge")
    return dict(day=day, start=start, seconds=seconds, frames=frames, books=engine.books,
                send=SEND, cancel=CANCEL, report=REPORT, qty=SIZE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=ROOT / "data/live_day")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--demo", action="store_true", help="Pure synthetic example, no capture needed")
    args = parser.parse_args()
    if args.demo:
        panels = [teaching_case(offset) for offset in (0, 1)]
        args.output = args.output or Path(__file__).with_name("demo.html")
    else:
        panels = [capture(args.data_root, d, 15) for d in ("2026-12-23", "2026-12-24")]
        args.output = args.output or ROOT.parents[1] / "作业三/加分研究/成交回放.html"
    template = Path(__file__).with_name("replay.html").read_text("utf-8")
    marker = "/*REPLAY_DATA*/[]"
    if template.count(marker) != 1:
        raise ValueError("Missing replay template marker")
    data = json.dumps(panels, separators=(",", ":"), allow_nan=False).replace("<", r"\u003c")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(template.replace(marker, data), encoding="utf-8")
    for p in panels:
        print(p["day"], len(p["frames"]), "events,", len(p["books"]), "book states,",
              sum(e["event"] == "fill" for e in p["frames"]), "fills")
    print(args.output)


if __name__ == "__main__":
    main()
