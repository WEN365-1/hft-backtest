"""从公开 REST 分页补采一个 UTC 日，独立于日档；下载时刻不是历史接收时刻。"""
import argparse
import time
from pathlib import Path

import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from reconcile_trades import day_bounds
from sim_exchange import ParquetEventStore

ENDPOINTS = {
    'spot': ('https://data-api.binance.vision/api/v3/aggTrades', 0.16, 5100),
    'usdm': ('https://fapi.binance.com/fapi/v1/aggTrades', 0.58, 2100),
}
SOURCE = 'historical_rest_aggTrades'


def next_id(store, market, start, end):
    last = None
    for file in store.files(market, 'BTCUSDT'):
        table = pq.ParquetFile(file).read(columns=['source', 'trade_ts_ms', 'a'])
        if set(table.column('source').to_pylist()) != {SOURCE}:
            raise ValueError('目标目录含其他来源，不能混入历史补采')
        times = table.column('trade_ts_ms').to_pylist()
        if min(times) < start or max(times) >= end:
            raise ValueError('目标目录含其他日期')
        page_last = max(table.column('a').to_pylist())
        last = page_last if last is None else max(last, page_last)
    return last + 1 if last is not None else None


def collect(session, market, date, root):
    start, end = day_bounds(date)
    if end > time.time() * 1000:
        raise ValueError('请指定已经结束的 UTC 日')
    url, spacing, weight_threshold = ENDPOINTS[market]
    store = ParquetEventStore(root)
    cursor = next_id(store, market, start, end)
    next_request = 0
    total = 0
    while True:
        params = {'symbol': 'BTCUSDT', 'limit': 1000}
        if cursor is None:
            params.update(startTime=start, endTime=start + 3599999)
        else:
            params['fromId'] = cursor
        if (pause := next_request - time.monotonic()) > 0:
            time.sleep(pause)
        next_request = time.monotonic() + spacing
        response = session.get(url, params=params, timeout=25)
        received = time.time_ns() // 1_000_000
        response.raise_for_status()
        page = response.json()
        if not page or (cursor is not None and int(page[0]['a']) < cursor):
            raise ValueError('空页或编号回退，不能断言完成')
        if any(x['a'] >= y['a'] for x, y in zip(page, page[1:])):
            raise ValueError('响应页内编号不递增')
        batch = []
        for item in page:
            ts = int(item['T'])
            if ts < start:
                raise ValueError('成交早于请求日期')
            if ts >= end:
                break
            batch.append({'market': market, 'symbol': 'BTCUSDT', 'event_type': 'trade',
                          'source': SOURCE, 'recv_ts_ms': received, 'trade_ts_ms': ts,
                          'replay_ts_ms': ts, **{k: item[k] for k in ('a', 'f', 'l', 'p', 'q', 'm')}})
        store.write_batch(batch)
        total += len(batch)
        if len(batch) < len(page):
            return total
        cursor = int(page[-1]['a']) + 1
        if int(response.headers.get('x-mbx-used-weight-1m', 0)) >= weight_threshold:
            next_request = time.monotonic() + 62


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--date', required=True)
    parser.add_argument('--data-root', type=Path, required=True)
    parser.add_argument('--market', choices=ENDPOINTS, required=True)
    args = parser.parse_args()
    with requests.Session() as session:
        retry = Retry(total=3, backoff_factor=1, status_forcelist=(502, 503, 504),
                      respect_retry_after_header=False, allowed_methods={'GET'})
        session.mount('https://', HTTPAdapter(max_retries=retry))
        total = collect(session, args.market, args.date, args.data_root)
        print(args.market, args.date, 'new rows:', total)


if __name__ == '__main__':
    main()
