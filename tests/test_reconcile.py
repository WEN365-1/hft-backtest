"""对账工具测试：ID 跳号、官方文件匹配、无 ID 时的字段级回退。"""
from __future__ import annotations

import csv
import io
import zipfile

from reconcile_trades import (compare_trades, local_trades, read_official_zip,
                             scan_gaps)
from sim_exchange import ParquetEventStore


def write_local(tmp_path, aids, with_ids=True):
    store = ParquetEventStore(tmp_path)
    rows = []
    for idx, a in enumerate(aids):
        row = {"market": "spot", "symbol": "BTCUSDT", "event_type": "trade",
               "recv_ts_ms": 1000 + idx, "trade_ts_ms": 1000 + idx,
               "p": "100", "q": "1", "m": False}
        if with_ids:
            row["a"] = a
        rows.append(row)
    store.write_batch(rows)


def write_official(tmp_path, rows):
    path = tmp_path / "official.zip"
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["agg_trade_id", "price", "quantity", "first_trade_id",
                     "last_trade_id", "transact_time", "is_buyer_maker"])
    for row in rows:
        writer.writerow(row)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("BTCUSDT-aggTrades-2026-10-28.csv", buf.getvalue())
    return path


def test_scan_gaps_reports_missing_ids(tmp_path):
    write_local(tmp_path, [1, 2, 4])
    rows = local_trades(tmp_path, "spot", "BTCUSDT")
    report = scan_gaps(rows)
    assert report.rows_with_id == 3
    assert report.missing_total == 1
    assert report.gaps == [{"previous_id": 2, "next_id": 4, "missing": 1,
                            "previous_ts_ms": 1001, "next_ts_ms": 1002}]
    assert report.first_id == 1 and report.last_id == 4


def test_compare_by_id_finds_missing_and_mismatch(tmp_path):
    write_local(tmp_path, [1, 2, 4])
    # 把 id=2 的价格改错，官方 id=3 本地没有。
    store = ParquetEventStore(tmp_path)
    store.write_batch([{"market": "spot", "symbol": "BTCUSDT", "event_type": "trade",
                        "recv_ts_ms": 1001, "trade_ts_ms": 1001,
                        "p": "101", "q": "1", "m": False, "a": 2}])
    path = write_official(tmp_path, [
        (1, "100", "1", 1, 1, 1000, False),
        (2, "100", "1", 2, 2, 1001, False),
        (3, "100", "1", 3, 3, 1002, False),
        (4, "100", "1", 4, 4, 1002, False),
    ])
    local = local_trades(tmp_path, "spot", "BTCUSDT")
    official = read_official_zip(path)
    result = compare_trades(local, official, window=False)
    assert result["mode"] == "agg_trade_id"
    assert result["matched"] == 2
    assert result["missing_in_local"] == 1
    assert result["missing_in_official"] == 0
    assert result['value_mismatch'] == 1
    assert result['conflicting_ids'] == [2]
    assert result['duplicate_rows'] == 1
    assert compare_trades(local[::-1], official, window=False)['value_mismatch'] == 1


def test_compare_timestamp_range_and_missing_id():
    row = dict(a=41, T=800, p='100', q='1', m=False, f=90, l=95)
    for field in ('T', 'f', 'l'):
        changed = dict(row, **{field: row[field] + 1})
        assert compare_trades([changed], [row], window=False)['value_mismatch'] == 1
    local = [row, dict(row, a=None)]
    assert compare_trades(local, [row])['unidentified_rows'] == 1
    assert compare_trades([dict(row, a=None, p='100.00')], [row])['matched'] == 1


def test_day_audit_distinguishes_window_from_full_day():
    from audit_day import audit
    rows = [dict(a=i, T=1000+i, p='90', q='1', m=True) for i in range(4)]
    assert audit(rows, rows)['full_day_id_match']
    partial = audit(rows[1:3], rows)
    assert partial['window']['matched'] == 2
    assert partial['official_after'] == partial['official_before'] == 1
    assert not partial['full_day_id_match']
    assert audit([], rows)['local']['missing_total'] is None
    assert audit([dict(r, a=None) for r in rows], rows)['local_id_check'] == 'unavailable'
    gap = audit([rows[0], rows[-1]], rows)['local']['gaps'][0]
    assert gap['missing'] == 2 and 'previous_utc' in gap and 'next_utc' in gap


def test_official_ranges_never_assign_native_ids(tmp_path):
    from check_usdm_raw import check
    raw = tmp_path / 'raw.zip'
    with zipfile.ZipFile(raw, 'w') as z:
        z.writestr('raw.csv', 'id,price,qty,time,is_buyer_maker\n1,100,1,1000,true\n2,100,2,1001,true\n')
    agg = write_official(tmp_path, [(10, 100, 3, 1, 2, 1000, True)])
    rows = [dict(T=1000, p='100', q='1', m=True), dict(T=1001, p='100', q='2', m=True)]
    result = check(rows, raw, agg)
    assert result['matched_raw'] == 2 and result['intervals']['reproduced'] == 1
    assert not result['native_agg_id_match']
    assert result['official_raw_gap_segments'] == result['official_raw_missing_ids'] == 0
    assert check(rows[:1], raw, agg)['intervals']['boundary'] == 1
    assert check(rows + rows[:1], raw, agg)['intervals']['local_multiplicity_diff'] == 1


def test_aggtrade_ids_survive_both_market_pipelines(tmp_path):
    from sim_exchange.live_source import message_to_event
    msg = ('{"stream":"btcusdt@aggTrade","data":{"T":10,"p":"100","q":"1",'
           '"a":4157878226,"f":22,"l":24,"m":true}}')
    for market in ('spot', 'usdm'):
        row = message_to_event(market, 'BTCUSDT', msg, 11)
        ParquetEventStore(tmp_path).write_batch([row])
        saved, = local_trades(tmp_path, market, 'BTCUSDT')
        assert (saved['a'], saved['f'], saved['l']) == (4157878226, 22, 24)


def test_compare_falls_back_to_fields_without_ids(tmp_path):
    write_local(tmp_path, [0, 0], with_ids=False)
    path = write_official(tmp_path, [
        (1, "100", "1", 1, 1, 1000, False),
        (2, "100", "1", 2, 2, 1001, False),
    ])
    local = local_trades(tmp_path, "spot", "BTCUSDT")
    official = read_official_zip(path)
    result = compare_trades(local, official, window=False)
    assert result["mode"] == "fields"
    assert result["matched"] == 2
    assert result["value_mismatch"] == 0
