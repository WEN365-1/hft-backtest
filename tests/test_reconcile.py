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
        (4, "100", "1", 4, 4, 1003, False),
    ])
    local = local_trades(tmp_path, "spot", "BTCUSDT")
    official = read_official_zip(path)
    result = compare_trades(local, official, window=False)
    assert result["mode"] == "agg_trade_id"
    assert result["matched"] == 2
    assert result["missing_in_local"] == 1
    assert result["missing_in_official"] == 0
    assert result["value_mismatch"] == 1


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
