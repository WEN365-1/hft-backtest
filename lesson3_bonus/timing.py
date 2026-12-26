"""Recheck the 50 ms baseline with a narrower observation tolerance."""
from bisect import bisect_left, bisect_right
from collections import Counter
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
import argparse
import json
from datetime import datetime, timezone

from .study import DAYS, LAGS, ParquetReplaySource, simulate


def timing(fills, times, mids):
    result = {}
    for h in LAGS:
        hist = Counter()
        weight = signed = 0.
        count = 0
        for f in fills:
            t = f['exchange_ts_ms']
            i = bisect_right(times, t)-1
            j = bisect_left(times, t+h)
            if i < 0 or j >= len(times):
                continue
            age, late = t-times[i], times[j]-t-h
            if max(age,late) <= 250:
                hist[h+late] += 1
            if max(age,late) <= 100:
                qty = f['quantity']
                signed += (mids[j]-mids[i])*qty*(1 if f['side']=='BUY' else -1)
                weight += mids[i]*qty
                count += 1
        result[str(h)] = dict(hist=hist, strict_n=count, strict_move=signed, strict_volume=weight)
    return result


def run(args):
    d, h, root, output = args
    start = int(datetime.fromisoformat(d).replace(hour=h, minute=15, tzinfo=timezone.utc).timestamp()*1000)
    rows = list(ParquetReplaySource(root/d/'raw', start-90000, start+299999, markets={'usdm'}).events())
    path = ([], [])
    record, fills = simulate(rows, start, ('back', 50, 50, 10, 'base', 0), path)
    payload = dict(net=record['net'], fills=len(fills), timing=timing(fills,*path))
    (output/f'{d}-{h:02d}-timing.json').write_text(json.dumps(payload), encoding='utf8')
    return d, h


if __name__=='__main__':
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--data', type=Path, default=Path('data/live_day'))
    ap.add_argument('--output', type=Path, default=Path('data/bonus_study'))
    args = ap.parse_args()
    args.output.mkdir(exist_ok=True, parents=True)
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        for day, hour in pool.map(run, [(d, h, args.data, args.output) for d in DAYS for h in range(0,24,2)]):
            print(day, hour, flush=True)
