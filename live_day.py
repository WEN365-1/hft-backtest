"""Capture both markets around a UTC day and audit against published archives."""
import argparse
import asyncio
import json
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from websockets.asyncio.client import connect

from reconcile_trades import download_official
from sim_exchange.endpoints import websocket_urls, endpoints
from sim_exchange.live_source import fetch_snapshot

ROOT = Path(__file__).resolve().parent
MARKETS = ("spot", "usdm")
SYMBOL = "BTCUSDT"
UTC = timezone.utc


async def probe(market):
    async def receive(url):
        async with connect(url, open_timeout=12, close_timeout=2) as ws:
            await asyncio.wait_for(ws.recv(), 15)

    await asyncio.gather(*(receive(u) for u in websocket_urls(market, SYMBOL)),
                         asyncio.to_thread(fetch_snapshot, market, SYMBOL,
                                           endpoints(market, SYMBOL)[1], None))


async def check():
    results = await asyncio.gather(*(probe(m) for m in MARKETS), return_exceptions=True)
    for market, result in zip(MARKETS, results):
        print(market, repr(result) if result else "OK", flush=True)
    if any(results):
        raise SystemExit("Network check failed. Recording has not started.")


def run(script, *args):
    subprocess.run([sys.executable, "-B", str(ROOT / script), *map(str, args)], check=True)


def audit(day, folder):
    deadline = time.monotonic() + 48 * 3600
    matched = []
    for market in MARKETS:
        while True:
            try:
                archive = download_official(market, SYMBOL, day, folder / "official")
                break
            except requests.RequestException as exc:
                if (exc.response is not None and exc.response.status_code not in
                        (404, 429, 500, 502, 503, 504)) or time.monotonic() >= deadline:
                    raise
                print(market, str(exc), "Retry in 30 minutes", flush=True)
                time.sleep(1800)
        report = folder / (market + ".json")
        run("audit_day.py", "--market", market, "--date", day, "--data-root",
            folder / "raw", "--zip", archive, "--out", report)
        matched.append(json.loads(report.read_text("utf8"))["full_day_id_match"])
    if not all(matched):
        raise SystemExit("Incomplete or inconsistent day. Inspect both JSON reports.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--audit-only", metavar="YYYY-MM-DD")
    args = parser.parse_args()
    if not args.audit_only:
        asyncio.run(check())
        if args.check:
            return
    now = datetime.now(UTC)
    midnight = (datetime.strptime(args.audit_only, "%Y-%m-%d").replace(tzinfo=UTC)
                if args.audit_only else
                (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0))
    day = midnight.date().isoformat()
    folder = ROOT / "data" / "live_day" / day
    raw = folder / "raw"
    print(day, folder, flush=True)
    if not args.audit_only:
        if raw.exists():
            parser.error("Existing capture directory. Refusing to mix runs.")
        start = midnight - timedelta(minutes=5)
        end = midnight + timedelta(days=1, minutes=5)
        while (wait := (start - datetime.now(UTC)).total_seconds()) > 0:
            time.sleep(min(wait, 60))
        now = datetime.now(UTC)
        if now >= midnight:
            parser.error("Missed start of UTC day. Restart for the next day.")
        run("record_market.py", "--market", "both", "--hours",
            (end - now).total_seconds() / 3600, "--data-root", raw)
    if not raw.is_dir() or not any(raw.rglob("*.parquet")):
        parser.error("No recording found.")
    if datetime.now(UTC) < midnight + timedelta(days=1):
        parser.error("UTC day still in progress.")
    audit(day, folder)


if __name__ == "__main__":
    main()
