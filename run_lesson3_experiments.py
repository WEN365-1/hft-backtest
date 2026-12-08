"""作业三对比实验：旧回测器 vs 新模拟交易所；两种撤单模型。

运行：python run_lesson3_experiments.py --minutes 10
输出：output/lesson3/experiment_results.json
"""
from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

import pandas as pd

import backtester
import runpaths
from sim_exchange import ParquetEventStore, ParquetReplaySource, SimExchange
from sim_exchange.strategies import LegacyImbalanceStrategy, QuoteBothSidesStrategy

RUN_ID = "lesson3_compare"
EVENT_ROOT = Path("data/lesson3_compare_events")
OUT = Path("output/lesson3")


def ensure_sample(minutes: int) -> str:
    run_id = RUN_ID
    path = Path(runpaths.data_dir(run_id, create=False))
    if not (path / "depth.parquet").exists():
        import make_sample_data
        make_sample_data.generate(minutes=minutes, run_id=run_id)
    return run_id


def convert_sample(run_id: str) -> Path:
    """把旧回测器的 depth/aggTrade/snapshots 转成 lesson3 的事件存储。"""
    base = Path(runpaths.data_dir(run_id, create=False))
    depth = pd.read_parquet(base / "depth.parquet").sort_values("recv_ts_ms")
    agg = pd.read_parquet(base / "aggtrade.parquet").sort_values("recv_ts_ms")
    snapshots = [json.loads(line) for line in
                 (base / "snapshots.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]

    if EVENT_ROOT.exists():
        shutil.rmtree(EVENT_ROOT)
    store = ParquetEventStore(EVENT_ROOT)
    events = []
    snap = snapshots[0]["snapshot"]
    events.append({
        "market": "usdm", "symbol": "BTCUSDT", "event_type": "snapshot",
        "recv_ts_ms": int(snapshots[0]["recv_ts_ms"]),
        "last_update_id": int(snap["lastUpdateId"]),
        "bids": snap["bids"], "asks": snap["asks"],
    })
    previous_u = int(snap["lastUpdateId"])
    for index, row in enumerate(depth.itertuples(index=False)):
        # 合成数据的第一条 U=1，而快照 lastUpdateId=0；把首条改成 U=0 覆盖快照。
        first = 0 if index == 0 else int(row.U)
        events.append({
            "market": "usdm", "symbol": "BTCUSDT", "event_type": "depth",
            "recv_ts_ms": int(row.recv_ts_ms), "U": first, "u": int(row.u),
            "pu": previous_u, "bids": json.loads(row.b), "asks": json.loads(row.a),
        })
        previous_u = int(row.u)
    for row in agg.itertuples(index=False):
        events.append({
            "market": "usdm", "symbol": "BTCUSDT", "event_type": "trade",
            "recv_ts_ms": int(row.recv_ts_ms), "trade_ts_ms": int(row.T),
            "p": str(row.p), "q": str(row.q), "m": bool(row.m),
        })
    events.sort(key=lambda e: (e["recv_ts_ms"], 0 if e["event_type"] == "snapshot" else
                               1 if e["event_type"] == "depth" else 2))
    store.write_batch(events)
    return EVENT_ROOT


def run_old(run_id: str) -> dict:
    depth, agg, snapshots = backtester.load_data(run_id)
    result = backtester.run_backtest(depth, agg, snapshots,
                                     fee=0.0005, latency_ms=50)
    return result["stats"]


def run_legacy_new(root: Path) -> dict:
    ex = SimExchange(ParquetReplaySource(root),
                     order_latency_ms=50, cancel_latency_ms=50,
                     report_latency_ms=0, initial_cash=100_000)
    strategy = LegacyImbalanceStrategy()
    ex.subscribe(strategy, ["usdm.BTCUSDT.book", "usdm.BTCUSDT.order",
                            "usdm.BTCUSDT.fill", "usdm.BTCUSDT.status"])
    ex.run()
    strategy.close_all(ex)
    ex.engine.flush()
    account = ex.account()
    return {
        "fills": len(strategy.fills),
        "trades": len(strategy.orders),
        "position": account["positions"],
        "realized_pnl": account["realized_pnl"],
        "fees": account["fees_paid"],
        "net_cash_pnl": account["cash"] - 100_000,
    }


def run_quote(root: Path, model: str) -> dict:
    ex = SimExchange(ParquetReplaySource(root),
                     order_latency_ms=50, cancel_latency_ms=50,
                     report_latency_ms=0, initial_cash=100_000,
                     cancel_model=model)
    strategy = QuoteBothSidesStrategy(qty=0.001, max_position=0.01)
    ex.subscribe(strategy, ["usdm.BTCUSDT.bbo", "usdm.BTCUSDT.order",
                            "usdm.BTCUSDT.fill", "usdm.BTCUSDT.status"])
    ex.run()
    ex.engine.flush()
    account = ex.account()
    filled = sum(float(f["quantity"]) for f in strategy.fills)
    return {
        "cancel_model": model,
        "orders_placed": strategy.orders_placed,
        "quoted_qty": strategy.quoted_qty,
        "filled_qty": filled,
        "fill_rate_qty": filled / strategy.quoted_qty if strategy.quoted_qty else None,
        "fill_count": len(strategy.fills),
        "fees": account["fees_paid"],
        "realized_pnl": account["realized_pnl"],
        "net_cash_pnl": account["cash"] - 100_000,
        "position": account["positions"],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=10)
    args = parser.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    run_id = ensure_sample(args.minutes)
    root = convert_sample(run_id)

    old = run_old(run_id)
    legacy_new = run_legacy_new(root)
    quote_back = run_quote(root, "back")
    quote_pro = run_quote(root, "pro_rata")
    result = {
        "data": {"run_id": run_id, "synthetic": True, "minutes": args.minutes,
                 "events": str(root)},
        "old_backtester": old,
        "legacy_strategy_on_new_exchange": legacy_new,
        "quote_back": quote_back,
        "quote_pro_rata": quote_pro,
    }
    path = OUT / "experiment_results.json"
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
