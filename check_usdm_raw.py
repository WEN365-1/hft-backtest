"""旧合约数据：核对逐笔字段，再以官方 f/l 做区间复算；不回写编号。"""
import argparse
import csv
import io
import json
import zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path

from reconcile_trades import local_trades, day_bounds


def records(path):
    with zipfile.ZipFile(path) as archive:
        name, = (n for n in archive.namelist() if n.endswith('.csv'))
        with archive.open(name) as stream:
            yield from csv.DictReader(io.TextIOWrapper(stream, encoding='utf-8-sig'))


def raw_key(row):
    return (int(row['time']), Decimal(row['price']), Decimal(row['qty']),
            row['is_buyer_maker'].lower() == 'true')


def check(local, raw_file, agg_file):
    if not local:
        raise ValueError('没有本地逐笔成交')
    lo, hi = min(r['T'] for r in local), max(r['T'] for r in local)
    counts = Counter((r['T'], Decimal(r['p']), Decimal(r['q']), r['m']) for r in local)
    reference = Counter()
    prior_id = None
    gaps = missing = 0
    for row in records(raw_file):
        if not lo <= int(row['time']) <= hi:
            continue
        trade_id = int(row['id'])
        if prior_id is not None:
            if trade_id <= prior_id:
                raise ValueError('官方逐笔编号重复或逆序')
            if trade_id > prior_id + 1:
                gaps += 1
                missing += trade_id - prior_id - 1
        prior_id = trade_id
        reference[raw_key(row)] += 1
    matched = sum((counts & reference).values())
    raw = iter(records(raw_file))
    current = next(raw, None)
    status = Counter()
    covered = 0
    first_skipped = []
    previous = -1
    for agg in records(agg_file):
        if not lo <= int(agg['transact_time']) <= hi:
            continue
        first, last = int(agg['first_trade_id']), int(agg['last_trade_id'])
        if first <= previous or last < first:
            raise ValueError('聚合范围交叠或倒序')
        previous = last
        while current and int(current['id']) < first:
            current = next(raw, None)
        qty = Decimal(0)
        price = Decimal(agg['price'])
        maker = agg['is_buyer_maker'].lower() == 'true'
        reason = 'reproduced'
        for expected in range(first, last + 1):
            if not current or int(current['id']) != expected:
                reason = 'raw_id_gap'
                break
            key = raw_key(current)
            if key[1] != price or key[3] != maker:
                reason = 'mixed_price_or_side'
            elif key[0] < lo or key[0] > hi:
                reason = 'boundary'
            elif counts[key] != reference[key]:
                reason = 'local_multiplicity_diff'
            qty += key[2]
            current = next(raw, None)
        if reason == 'reproduced' and qty != Decimal(agg['quantity']):
            reason = 'quantity_diff'
        status[reason] += 1
        if reason == 'reproduced':
            covered += last - first + 1
        elif len(first_skipped) < 5:
            first_skipped.append({'official_id': int(agg['agg_trade_id']), 'reason': reason})
    return {'mode': 'usdm_raw_multiset_and_official_ranges', 'native_agg_id_match': False,
            'local_rows': len(local), 'official_raw_window': sum(reference.values()),
            'official_raw_gap_segments': gaps, 'official_raw_missing_ids': missing,
            'matched_raw': matched, 'only_local': len(local) - matched,
            'only_official': sum(reference.values()) - matched,
            'official_agg_window': sum(status.values()), 'intervals': dict(status),
            'raw_rows_in_reproduced_ranges': covered, 'example_unresolved': first_skipped}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--data-root', required=True)
    p.add_argument('--date', required=True)
    p.add_argument('--trades', required=True, type=Path)
    p.add_argument('--agg', required=True, type=Path)
    p.add_argument('--out', required=True, type=Path)
    args = p.parse_args()
    day_bounds(args.date)
    for file, kind in [(args.trades, 'trades'), (args.agg, 'aggTrades')]:
        if not file.name.endswith(f'BTCUSDT-{kind}-{args.date}.zip'):
            p.error('请核对 BTCUSDT 合约日文件')
    result = check(local_trades(args.data_root, 'usdm', 'BTCUSDT', args.date), args.trades, args.agg)
    result['date'] = args.date
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2), encoding='utf8')
    print(result)


if __name__ == '__main__':
    main()
