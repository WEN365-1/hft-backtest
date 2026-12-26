"""Offline BTCUSDT quote study. From repository root: python -m lesson3_bonus.study"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path

from sim_exchange.exchange import SimExchange
from sim_exchange.sources import ParquetReplaySource
from sim_exchange.strategies import QuoteBothSidesStrategy

HERE = Path(__file__).resolve().parent
TOPICS = ['usdm.BTCUSDT.' + x for x in ('book', 'fill', 'order', 'status')]
DAYS = ('2026-12-23', '2026-12-24')
LAGS = (100, 1000, 5000)
DELAYS = (0, 10, 50, 100, 200)
SEEDS = (101, 202, 303)


class Window:
    def __init__(self, rows):
        self.rows = rows

    def events(self):
        yield from self.rows


def scenarios(group):
    """Vary one parameter at a time, with separate stress and random scenarios."""
    if group in ('all', 'fixed'):
        for model in ('back', 'pro_rata'):
            for delay in DELAYS:
                yield model, delay, 50, 10, 'base', 0
        for cancel in (0, 10, 100, 200):
            yield 'back', 50, cancel, 10, 'cancel', 0
        for report in (0, 50, 100, 200):
            yield 'back', 50, 50, report, 'report', 0
    if group in ('all', 'extra'):
        for seed in SEEDS:
            yield 'back', 50, 50, 10, 'random', seed
        yield 'back', 50, 50, 10, 'risk', 0
        yield 'back', 50, 50, 10, 'pressure', 0


def markouts(fills, times, mids):
    """Offline labels only. Positive signed move is favorable to our fill."""
    result = {}
    for lag in LAGS:
        for group in ('all', 'BUY', 'SELL', 'maker', 'taker'):
            n = bad = 0
            volume = move = edge = fees = 0.0
            for f in fills:
                if group not in ('all', f['side'], 'maker' if f['is_maker'] else 'taker'):
                    continue
                ts = f['exchange_ts_ms']
                i = bisect_right(times, ts) - 1
                j = bisect_left(times, ts + lag)
                if i < 0 or j == len(times) or ts-times[i] > 250 or times[j]-(ts+lag) > 250:
                    continue
                qty = f['quantity']
                sign = 1 if f['side'] == 'BUY' else -1
                delta = sign * (mids[j] - mids[i])
                n += 1
                bad += int(delta < 0)
                volume += qty * mids[i]
                move += qty * delta
                edge += qty * sign * (mids[i] - f['price'])
                fees += f['fee']
            result[f'{lag}_{group}'] = dict(n=n, adverse=bad, notional=volume,
                                            move=move, edge=edge, fees=fees)
    return result


class PressureQuote(QuoteBothSidesStrategy):
    """Withdraw the exposed side based on the first three L2 levels."""
    def on_book(self, event, exchange):
        b = event['book']
        bid, ask = [sum(q for _, q in b[k][:3]) for k in ('bids', 'asks')]
        share = bid / (bid+ask) if bid+ask else 0.5
        # Let the same quote manager cancel a blocked side and wait for its ACK.
        filtered = dict(b)
        if share < 0.35:
            filtered['bids'] = ()
        if share > 0.65:
            filtered['asks'] = ()
        super().on_book({'book': filtered, 'market': self.market, 'symbol': self.symbol}, exchange)


def simulate(rows, start, spec, path):
    model, order, cancel, report, mode, seed = spec
    strategy = QuoteBothSidesStrategy
    if mode == 'pressure':
        strategy = PressureQuote
    if mode == 'risk':
        from .controls import RiskManagedQuote
        strategy = RiskManagedQuote
    latency = [order, cancel, report]
    if mode == 'random':
        from .controls import LognormalLatency
        # Use independent channels. Vary streams by window and repetition.
        base = start // 60000 * 10000 + seed * 10
        latency = [LognormalLatency(median_ms=x, sigma=0.5, seed=base+i, cap_ms=500)
                   for i, x in enumerate(latency)]

    class Measured(strategy):
        peak = 0.0
        high = 0.0
        drawdown = 0.0
        cancels = 0

        def on_book(self, event, exchange):
            ts = event['recv_ts_ms']
            b = event['book']
            if not b['bids'] or not b['asks'] or b['bids'][0][0] >= b['asks'][0][0]:
                raise ValueError('invalid book')
            mid = (b['bids'][0][0] + b['asks'][0][0])/2
            if path is not None:
                path[0].append(ts)
                path[1].append(mid)
            if ts < start:
                return
            value = self.cash_delta + mid*self.position
            self.high = max(self.high, value)
            self.drawdown = max(self.drawdown, self.high-value)
            if ts >= start+298000:
                if mode == 'risk':
                    self.stop_quoting(exchange)
                    super().on_book(event, exchange)
                    return
                for oid, _ in self.active.values():
                    exchange.cancel_order(oid)
                return
            super().on_book(event, exchange)

        def on_fill(self, event, exchange):
            super().on_fill(event, exchange)
            self.peak = max(self.peak, abs(self.position))
            sign = 1 if event['side']=='BUY' else -1
            self.cash_delta -= sign*event['price']*event['quantity'] + event['fee']

        def on_order(self, event, exchange):
            self.cancels += int(event['status']=='CANCELED')
            super().on_order(event, exchange)

    opt = {'max_loss': 3.0, 'max_spread_bps': 20.0} if mode == 'risk' else {}
    q = Measured(qty=0.001, max_position=0.01, **opt)
    q.cash_delta = 0.0
    ex = SimExchange(Window(rows), order_latency_ms=latency[0], cancel_latency_ms=latency[1],
                     report_latency_ms=latency[2], cancel_model=model)
    ex.subscribe(q, TOPICS)
    st = ex.run()
    if st.callback_errors or st.gaps or st.mismatch_details or ex.open_orders():
        raise ValueError(f'bad replay: errors={st.callback_errors} gaps={st.gaps} '
                         f'mismatches={len(st.mismatch_details)} open={len(ex.open_orders())}')
    a = ex.account()
    gross = a['realized_pnl']+a['unrealized_pnl']
    net = a['equity']-100000
    if abs(gross-a['fees_paid']-net)>1e-6 or q.peak > 0.01000001:
        raise ValueError('ledger or exposure check failed')
    return dict(mode=mode, model=model, order=order, cancel=cancel, report=report, seed=seed,
                orders=q.orders_placed, quoted=q.quoted_qty, canceled=q.cancels,
                fills=len(q.fills), filled=sum(f['quantity'] for f in q.fills),
                taker=sum(f['quantity'] for f in q.fills if not f['is_maker']),
                notional=sum(f['quantity']*f['price'] for f in q.fills),
                gross=gross, fees=a['fees_paid'], net=net, position=q.position,
                peak_abs=q.peak, drawdown=max(q.drawdown, q.high-net),
                risk=q.risk_stats() if mode=='risk' else None), q.fills


def window(args):
    root, day, hour, group, output = args
    start = int(datetime.fromisoformat(day).replace(hour=hour, minute=15, tzinfo=timezone.utc).timestamp()*1000)
    key = f'{day}T{hour:02d}:15Z'
    src = ParquetReplaySource(root/day/'raw', start-90000, start+299999, markets={'usdm'})
    rows = list(src.events())
    ids = sorted(r['a'] for r in rows if r['event_type']=='trade')
    if (not ids or any(b != a+1 for a,b in zip(ids,ids[1:])) or
            not any(r['event_type']=='snapshot' and r['recv_ts_ms']<start for r in rows)
            or rows[-1]['recv_ts_ms'] < start+299500 or any(r['event_type']=='gap' for r in rows)):
        raise ValueError(f'{key}: discontinuous input')
    path = ([], [])
    result = []
    for spec in scenarios(group):
        metrics, fills = simulate(rows, start, spec, None if result else path)
        metrics['utc'] = key
        if spec[4]=='base' and spec[1]==50:
            metrics['markouts'] = markouts(fills, *path)
        result.append(metrics)
    target = output/f'{day}-{hour:02d}-{group}.json'
    target.write_text(json.dumps(result, allow_nan=False), encoding='utf8')
    return key, len(result)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--data', type=Path, default=Path('data/live_day'))
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--group', choices=['fixed','extra','all'], default='all')
    ap.add_argument('--hours', type=int, nargs='+', default=list(range(0,24,2)))
    ap.add_argument('--output', type=Path, default=Path('data/bonus_study'))
    args = ap.parse_args()
    args.output.mkdir(exist_ok=True, parents=True)
    tasks = [(args.data,d,h,args.group,args.output) for d in DAYS for h in args.hours]
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(window, task) for task in tasks]
        for f in futures:
            print(*f.result(),flush=True)


if __name__=='__main__':
    main()
