"""Aggregate paired scenarios. Neither raw market rows nor per-fill prices are exported."""
import argparse
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
import json

from .study import DAYS, LAGS, scenarios, HERE


def read(path):
    return json.loads(path.read_text(encoding='utf8'))


def label(row):
    mode = row['mode']
    if mode == 'base':
        return row['model']+'_'+str(row['order'])
    if mode in ('cancel', 'report'):
        return mode+'_'+str(row[mode])
    if mode == 'random':
        return mode+'_'+str(row['seed'])
    return mode


def package(root):
    detail, timing = [], {}
    for day in DAYS:
        for hour in range(0, 24, 2):
            prefix = f'{day}-{hour:02d}'
            batch = read(root/(prefix+'-all.json'))
            key = f'{day}T{hour:02d}:15Z'
            if any(r['utc'] != key for r in batch):
                raise ValueError(key)
            timing[key] = read(root/(prefix+'-timing.json'))
            detail.extend(batch)
    return {'runs': detail, 'replication': timing}


def aggregate(rows, baseline):
    def total(field):
        return sum(r[field] for r in rows)
    den = total('notional')
    diff = [r['net']-baseline[r['utc']]['net'] for r in rows]
    return dict(n=len(rows), **{f:total(f) for f in ('orders','fills','canceled','quoted','filled',
                    'gross','fees','net','notional','taker')},
                fill_pct=100*total('filled')/total('quoted'), per_10k=1e4*total('net')/den,
                cancel_pct=100*total('canceled')/total('orders'),
                worst_dd=max(r['drawdown'] for r in rows), peak=max(r['peak_abs'] for r in rows),
                net_wins=sum(x>1e-7 for x in diff), net_ties=sum(abs(x)<=1e-7 for x in diff),
                median_change=median(diff), profitable=sum(r['net']>0 for r in rows),
                stops=sum(r['risk']['loss_stops'] for r in rows if r['risk']),
                by_day={day:sum(r['net'] for r in rows if r['utc'].startswith(day)) for day in DAYS})


def labels(rows, lag, side):
    a = [r['markouts'][f'{lag}_{side}'] for r in rows]
    n = sum(x['n'] for x in a)
    if n == 0:
        return {'n':0}
    scale = 10000/sum(x['notional'] for x in a)
    change, edge, fee = [scale*sum(x[k] for x in a) for k in ('move','edge','fees')]
    return dict(n=n, adverse_pct=100*sum(x['adverse'] for x in a)/n, move_bp=change,
                edge_bp=edge, fee_bp=fee, net_bp=change+edge-fee)


def summarize(data):
    groups = defaultdict(dict)
    expected = set(scenarios('all'))
    observed = defaultdict(set)
    for r in data['runs']:
        k = label(r)
        if r['utc'] in groups[k] or abs(r['net']-r['gross']+r['fees'])>1e-6:
            raise ValueError('duplicate scenario or unbalanced ledger')
        groups[k][r['utc']] = r
        observed[r['utc']].add(tuple(r[f] for f in ['model','order','cancel','report','mode','seed']))
    if len(observed)!=24 or any(s!=expected for s in observed.values()):
        raise ValueError('incomplete experiment grid')
    ref = groups['back_50']
    for t, r in ref.items():
        rerun = data['replication'][t]
        if abs(rerun['net']-r['net'])>1e-8 or rerun['fills']!=r['fills']:
            raise ValueError('baseline did not reproduce: '+t)
    result = {k:aggregate(list(g.values()), ref) for k,g in groups.items()}
    stats = {}
    for key in ('back_50','pro_rata_50'):
        stats[key] = {f'{h}_{side}':labels(groups[key].values(),h,side)
                      for h in LAGS for side in ('BUY','SELL','all','maker','taker')}
    for h in LAGS:
        hist = Counter()
        count = volume = change = 0
        for obs in data['replication'].values():
            item = obs['timing'][str(h)]
            hist.update({int(k):v for k,v in item['hist'].items()})
            count += item['strict_n']
            volume += item['strict_volume']
            change += item['strict_move']
        row = stats['back_50'][f'{h}_all']
        if sum(hist.values()) != row['n']:
            raise ValueError('timing and markout counts disagree')
        row.update(actual_median_ms=median(hist.elements()), strict_n=count,
                   strict_move_bp=change*1e4/volume)
    other = groups['pro_rata_50']
    more = sum(other[k]['filled']/other[k]['quoted']>r['filled']/r['quoted'] for k,r in ref.items())
    return dict(windows=len(ref), runs=len(data['runs']), higher_fill_windows=more,
                scenarios=result, markouts=stats)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',type=Path,default=Path('data/bonus_study'))
    p.add_argument('--check',action='store_true',help='recompute from included statistics')
    args=p.parse_args()
    dest=HERE/'results'
    dest.mkdir(exist_ok=True)
    full=dest/'windows.json'
    summary=dest/'study.json'
    if args.check:
        if summarize(read(full)) != read(summary):
            raise SystemExit('summary mismatch')
        print('Verified all scenarios and replicated baseline statistics.')
        return
    data=package(args.input)
    result=summarize(data)
    full.write_text(json.dumps(data,ensure_ascii=False,allow_nan=False,separators=(',',':'))+'\n',encoding='utf8')
    summary.write_text(json.dumps(result,ensure_ascii=False,allow_nan=False,indent=2)+'\n',encoding='utf8')
    print(result['windows'], 'windows,', result['runs'], 'runs')


if __name__=='__main__':
    main()
