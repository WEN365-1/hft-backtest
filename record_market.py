"""第二课真实行情采集：现货/U 本位、分钟快照、断线 gap、分区 Parquet。

示例：python record_market.py --market both --symbol BTCUSDT --hours 24 --data-root data/lesson2
仅使用公开行情，无需密钥。24 小时采集属于运行任务，不用合成数据冒充。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time

from sim_exchange.endpoints import endpoints
from sim_exchange.live_source import now_ms, fetch_snapshot
from sim_exchange.storage import ParquetEventStore

try:
    from websockets.asyncio.client import connect
except ImportError:
    from websockets import connect


def snapshot(market: str, symbol: str, rest_url: str, proxy: str | None) -> dict:
    """兼容旧诊断入口；终点与实时周期快照共用唯一实现。"""
    return fetch_snapshot(market, symbol, rest_url, proxy)


async def record_one(market: str, symbol: str, hours: float, store: ParquetEventStore,
                     proxy: str | None = None) -> None:
    # 与实时演示共用连接/快照/重连实现，避免两套采集协议漂移。
    from sim_exchange.live_source import BinanceWebSocketSource
    source = BinanceWebSocketSource(market, symbol, proxy=proxy,
                                    duration_seconds=hours * 3600)
    rows = []
    last_flush = time.monotonic()
    try:
        async for event in source._stream():
            if event["event_type"] in {"snapshot", "gap"}:
                if rows:
                    store.write_batch(rows)
                    rows = []
                store.write_batch([event])
                print(f"{market} {event['event_type']}", flush=True)
            else:
                rows.append(event)
            if time.monotonic() - last_flush >= 60:
                if rows:
                    store.write_batch(rows)
                    rows = []
                last_flush = time.monotonic()
    finally:
        if rows:
            store.write_batch(rows)
    _, rest_url = endpoints(market, symbol)
    try:
        final = await asyncio.to_thread(snapshot, market, symbol, rest_url, proxy)
    except Exception as exc:
        # 终点快照失败不能伪装成正常结束；记录 gap 供后续审计。
        store.write_batch([{"market": market, "symbol": symbol,
                            "event_type": "gap", "recv_ts_ms": int(time.time() * 1000),
                            "reason": f"terminal snapshot failed: {exc!r}"}])
        print(f"{market} 终点快照失败，已记录 gap：{exc!r}", flush=True)
    else:
        store.write_batch([final])
        print(f"{market} 已到采集终点并保存终点快照", flush=True)


async def record_usdm_trades(symbol: str, hours: float, store: ParquetEventStore,
                             proxy: str | None = None) -> None:
    """只补录 USD-M 聚合成交（aggTrade），不重复写深度或快照。"""
    url = f"wss://fstream.binance.com/market/stream?streams={symbol.lower()}@aggTrade"
    end = time.monotonic() + hours * 3600
    backoff = 1
    while time.monotonic() < end:
        rows = []
        try:
            kwargs = {"ping_interval": 20, "ping_timeout": 60}
            if proxy:
                kwargs["proxy"] = proxy
            async with connect(url, **kwargs) as ws:
                print("usdm 聚合成交流已连接", flush=True)
                last_flush = time.monotonic()
                backoff = 1
                while time.monotonic() < end:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        raw = None
                    recv = now_ms()
                    if raw:
                        msg = json.loads(raw)
                        data = msg.get("data", msg)
                        if data.get("e") == "aggTrade":
                            rows.append({"market": "usdm", "symbol": symbol,
                                "event_type": "trade", "recv_ts_ms": recv,
                                "event_ts_ms": data.get("E"), "trade_ts_ms": data.get("T"),
                                "p": data["p"], "q": data["q"], "m": data["m"],
                                "a": data.get("a"), "f": data.get("f"),
                                "l": data.get("l")})
                    if time.monotonic() - last_flush >= 60:
                        store.write_batch(rows)
                        print(f"usdm 已补写 {len(rows)} 条聚合成交", flush=True)
                        rows, last_flush = [], time.monotonic()
        except Exception as exc:
            store.write_batch(rows)
            rows = []
            store.write_batch([{"market": "usdm", "symbol": symbol,
                "event_type": "gap", "recv_ts_ms": now_ms(),
                "reason": f"aggTrade supplement: {exc!r}"}])
            print(f"usdm 聚合成交流断线：{exc!r}；{backoff}s 后重连", flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)
        finally:
            if rows:
                store.write_batch(rows)


async def run_all(markets: list[str], symbol: str, hours: float,
                  store: ParquetEventStore, proxy: str | None) -> None:
    await asyncio.gather(*[record_one(m, symbol, hours, store, proxy) for m in markets])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--market", choices=["spot", "usdm", "both"], default="both")
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--hours", type=float, default=24)
    parser.add_argument("--data-root", required=True)
    parser.add_argument("--proxy", default=None)
    args = parser.parse_args()
    store = ParquetEventStore(args.data_root)
    if store.root.exists() and any(store.root.iterdir()):
        parser.error('请指定空目录，避免把新旧批次混在一起')
    markets = ["spot", "usdm"] if args.market == "both" else [args.market]
    asyncio.run(run_all(markets, args.symbol, args.hours, store, args.proxy))


if __name__ == "__main__":
    main()
