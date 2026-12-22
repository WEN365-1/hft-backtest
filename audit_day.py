"""全日与录制窗口分列；旧合约逐笔数据必须显式指定 --raw-trades。"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from reconcile_trades import (compare_aggregate, compare_trades, day_bounds,
                              local_trades, read_official_zip, scan_gaps)


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec='milliseconds')


def audit(rows, official, raw_trades=False):
    report = scan_gaps(rows).as_dict()
    if not report['rows_with_id']:
        report['missing_total'] = None
    for gap in report['gaps']:
        gap['previous_utc'] = utc(gap['previous_ts_ms'])
        gap['next_utc'] = utc(gap['next_ts_ms'])
    summary = {'official_day': scan_gaps(official).as_dict(), 'local': report,
               'local_id_check': 'unavailable', 'full_day_id_match': False}
    if not rows:
        return summary
    lo, hi = min(r['T'] for r in rows), max(r['T'] for r in rows)
    summary.update(first_utc=utc(lo), last_utc=utc(hi),
                   official_before=sum(r['T'] < lo for r in official),
                   official_after=sum(r['T'] > hi for r in official))
    if raw_trades:
        result = compare_aggregate(rows, official)
        if result['worst_minute'] is not None:
            result['worst_minute_utc'] = utc(result['worst_minute'] * 60000)
        result.pop('worst_minute_detail')
        start = (lo // 60_000) * 60_000
        stop = (hi // 60_000) * 60_000
        interior = compare_aggregate([r for r in rows if start + 60_000 <= r['T'] < stop],
                                     [r for r in official if start + 60_000 <= r['T'] < stop])
        result['excluding_edge_minutes'] = {k: interior[k] for k in (
            'local_minutes', 'official_minutes', 'common_minutes', 'local_volume',
            'official_volume', 'volume_diff_pct', 'minute_qty_diff_max')}
        summary['minute_comparison'] = result
        return summary
    comparison = compare_trades(rows, official, window=True, max_samples=0)
    comparison.pop('samples')
    summary['window'] = comparison
    if report['rows_with_id']:
        summary['local_id_check'] = 'complete' if report['rows_with_id'] == len(rows) else 'partial'
        summary['full_day_id_match'] = (comparison['matched'] == len(rows) == len(official)
                                        and not report['gaps'] and not report['duplicate_ids'])
    return summary


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--data-root', required=True)
    p.add_argument('--market', required=True, choices=['spot', 'usdm'])
    p.add_argument('--symbol', default='BTCUSDT')
    p.add_argument('--date', required=True)
    p.add_argument('--zip', required=True)
    p.add_argument('--raw-trades', action='store_true')
    p.add_argument('--out', type=Path, required=True)
    args = p.parse_args()
    start, end = day_bounds(args.date)
    official = read_official_zip(args.zip)
    if not official or any(not start <= row['T'] < end for row in official):
        p.error('请核对官方日文件与 UTC 日期')
    if not Path(args.zip).name.endswith(f'{args.symbol}-aggTrades-{args.date}.zip'):
        p.error('请核对交易对和日期')
    rows = local_trades(args.data_root, args.market, args.symbol, args.date)
    result = audit(rows, official, args.raw_trades)
    result.update(market=args.market, symbol=args.symbol, date=args.date)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf8')
    print(args.out, 'local:', len(rows), 'official:', len(official),
          'full_day_id_match:', result['full_day_id_match'])


if __name__ == '__main__':
    main()
