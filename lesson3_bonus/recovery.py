"""Repair missing BTCUSDT aggTrades in an isolated overlay, preserving live provenance.

Run at repository root: python -m lesson3_bonus.recovery
Use --check-summary to validate reports without raw data, --offline for a cached rerun; --fetch-raw obtains the two additional USD-M
trade archives to check price, side and quantity across first/last trade IDs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as csv
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from collect_agg_day import ENDPOINTS
from reconcile_trades import day_bounds, official_url

SYMBOL = "BTCUSDT"
DAYS = ("2026-12-23", "2026-12-24")
CACHE = Path("data/bonus_recovery")
EVIDENCE = Path("lesson3_submission/验证")
if not EVIDENCE.is_dir() and Path("验证").is_dir():
    EVIDENCE = Path("验证")
RESULTS = Path("lesson3_bonus/results")
FIELDS = ["a", "p", "q", "f", "l", "T", "m"]
TYPES = dict(a=pa.int64(), p=pa.decimal128(25, 10), q=pa.decimal128(25, 10),
             f=pa.int64(), l=pa.int64(), T=pa.int64(), m=pa.bool_())


def load(path):
    return json.loads(path.read_text(encoding="utf8"))


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf8")
    tmp.replace(path)


def session():
    client = requests.Session()
    client.mount("https://", HTTPAdapter(max_retries=Retry(
        total=3, backoff_factor=1, status_forcelist=(502, 503, 504),
        allowed_methods={"GET"}, respect_retry_after_header=True)))
    return client


def ranges(report):
    """This overlay targets validated interior gaps, never unobserved edges."""
    local, official, window = report["local"], report["official_day"], report["window"]
    if (local["rows"] != window["matched"] or local["rows"] != local["rows_with_id"]
            or local["duplicate_ids"] or window["value_mismatch"] or official["missing_total"]
            or official["duplicate_ids"] or report["official_before"] or report["official_after"]
            or (local["first_id"], local["last_id"]) != (official["first_id"], official["last_id"])):
        raise ValueError("需要首尾对齐且已录行逐笔匹配的原始报告")
    gaps = []
    previous = local["first_id"] - 1
    for item in local["gaps"]:
        first, last = item["previous_id"] + 1, item["next_id"] - 1
        if not (previous + 1 < first <= last < local["last_id"]
                and item["missing"] == last - first + 1):
            raise ValueError("缺口范围交叉、越界或数量不符")
        gaps.append((first, last))
        previous = last
    n = sum(b - a + 1 for a, b in gaps)
    if not n == local["missing_total"] == official["rows"] - local["rows"] == window["missing_in_local"]:
        raise ValueError("缺失数与全天记录不一致")
    return gaps


class History:
    """Cache only successful pages. Invalid or expired requests never become REST evidence."""
    def __init__(self, client, root=CACHE, offline=False):
        self.client = client
        self.root = root
        self.offline = offline
        self.due = 0.0

    def fetch(self, market, day, start, end):
        url, spacing, threshold = ENDPOINTS[market]
        rows = []
        lower, upper = day_bounds(day)
        while start <= end:
            limit = min(1000, end - start + 1)
            path = self.root / "pages" / day / market / f"{start}-{limit}.json"
            if path.exists():
                cached = load(path)
            elif self.offline:
                failure = path.with_suffix(".expired.json")
                if failure.exists() and load(failure).get("code") == -4166:
                    return rows, "REST_-4166"
                raise FileNotFoundError(f"缺少 REST 缓存 {path}，请联网运行")
            else:
                time.sleep(max(0, self.due - time.monotonic()))
                self.due = time.monotonic() + spacing
                response = self.client.get(url, params={"symbol": SYMBOL, "fromId": start,
                                                        "limit": limit}, timeout=25)
                if int(response.headers.get("x-mbx-used-weight-1m", 0)) >= threshold:
                    self.due = time.monotonic() + 62
                if response.status_code == 400 and response.json().get("code") == -4166:
                    save(path.with_suffix(".expired.json"), response.json())
                    return rows, "REST_-4166"
                response.raise_for_status()
                cached = {"download_ms": time.time_ns() // 1_000_000, "rows": response.json()}
            page = cached["rows"]
            if (not page or len(page) > limit or any(
                    row["a"] != start + i or not lower <= row["T"] < upper
                    or not isinstance(row["m"], bool) or row["f"] > row["l"]
                    or Decimal(row["p"]) <= 0 or Decimal(row["q"]) <= 0
                    for i, row in enumerate(page))):
                raise ValueError(f"{market} {day} REST 返回编号、日期或字段不正确，起点 {start}")
            if not path.exists():
                save(path, cached)
            rows.extend({**{k: row[k] for k in FIELDS}, "source": "REST",
                         "download_ms": cached["download_ms"]} for row in page)
            start += len(page)
        return rows, "ok"


def fetch_all(client, offline):
    pages = History(client, offline=offline)
    for day in reversed(DAYS):
        for market in ("usdm", "spot"):
            key = f"{market}_{day[5:].replace('-', '')}"
            report = load(EVIDENCE / f"{key}.json")
            if (report["market"], report["date"], report["symbol"]) != (market, day, SYMBOL):
                raise ValueError("报告与市场、日期不符")
            entries = []
            for first, last in reversed(ranges(report)):
                rows, status = pages.fetch(market, day, first, last)
                entries.append((first, last, rows, status))
                print(day, market, first, last, len(rows), status, flush=True)
            yield day, market, report, list(reversed(entries))


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def normalized(table):
    return pa.table({k: table[k].cast(dtype) for k, dtype in TYPES.items()})


def read_daily(path, market, digest):
    if checksum(path) != digest:
        raise ValueError(f"聚合日档校验失败 {path.name}")
    with ZipFile(path) as archive:
        name, = (n for n in archive.namelist() if n.endswith(".csv"))
        with archive.open(name) as f:
            columns = FIELDS + (["ignored"] if market == "spot" else [])
            records = csv.read_csv(f, read_options=csv.ReadOptions(
                column_names=columns, skip_rows=int(market == "usdm"), use_threads=False),
                convert_options=csv.ConvertOptions(column_types=TYPES, include_columns=FIELDS))
    if market == "spot":
        # Spot archive timestamps are microseconds in this sample, REST and live are ms.
        ts = records["T"]
        if pc.min(ts).as_py() > 10**14:
            records = records.set_column(5, "T", pc.divide(ts, 1000))
    return records.combine_chunks()


def read_live(raw, market, day):
    lo, hi = day_bounds(day)
    tables = []
    for path in sorted((raw / market / SYMBOL).rglob("batch=*.parquet")):
        with pq.ParquetFile(path) as file:
            t = file.read(columns=["event_type", "trade_ts_ms", "a", "p", "q", "f", "l", "m"])
        mask = pc.and_(pc.equal(t["event_type"], "trade"),
                       pc.and_(pc.greater_equal(t["trade_ts_ms"], lo), pc.less(t["trade_ts_ms"], hi)))
        t = t.filter(mask)
        if len(t):
            tables.append(t.remove_column(0))
    data = pa.concat_tables(tables).combine_chunks()
    return normalized(data.rename_columns(["T", "a", "p", "q", "f", "l", "m"]))


def build_patch(daily, entries):
    """Materialize missing IDs only. REST conflicts are fatal, never hidden by fallback."""
    first_id = daily["a"][0].as_py()
    patches, details = [], []
    for first, last, rows, status in entries:
        size = last - first + 1
        reference = daily.slice(first - first_id, size)
        if len(reference) != size or reference["a"].to_pylist() != list(range(first, last+1)):
            raise ValueError("日档缺少目标编号")
        if rows:
            rest = normalized(pa.Table.from_pylist(rows))
            if not rest.equals(reference.slice(0, len(rows))):
                raise ValueError(f"{first} 起 REST 与日档字段不一致，保留原始响应以供复核")
            patches.append(rest.append_column("source", pa.array(["REST"] * len(rows)))
                           .append_column("download_ms", pa.array([r["download_ms"] for r in rows])))
        remaining = size - len(rows)
        if remaining:
            patches.append(reference.slice(len(rows))
                           .append_column("source", pa.array(["daily_archive"] * remaining))
                           .append_column("download_ms", pa.nulls(remaining, pa.int64())))
        details.append(dict(first_id=first, last_id=last, rest=len(rows),
                            daily_archive=remaining, rest_status=status))
    if not patches:
        return (daily.slice(0, 0).append_column("source", pa.array([], pa.string()))
                .append_column("download_ms", pa.array([], pa.int64()))), details
    return pa.concat_tables(patches).combine_chunks(), details


def verify_union(live, patch, daily):
    if any(c.null_count for t in (live, patch.select(FIELDS), daily) for c in t.columns):
        raise ValueError("核验字段缺失")
    combined = pa.concat_tables([live, patch.select(FIELDS)]).sort_by([("a", "ascending")])
    if not combined.equals(daily):
        raise ValueError("实录加增量未与官方逐笔匹配，可能有重复、缺失或字段冲突")
    return len(combined)


def raw_file(client, day, fetch_raw):
    url = official_url("usdm", SYMBOL, day).replace("aggTrades", "trades")
    path = CACHE / url.split("/")[-1]
    meta = path.with_suffix(".zip.CHECKSUM")
    if fetch_raw and not meta.exists():
        response = client.get(url+".CHECKSUM", timeout=30)
        response.raise_for_status()
        meta.write_text(response.text, encoding="utf8")
    if fetch_raw and not path.exists():
        tmp = path.with_suffix(".zip.part")
        with client.get(url, timeout=90, stream=True) as response, tmp.open("wb") as f:
            response.raise_for_status()
            for chunk in response.iter_content(1 << 20):
                f.write(chunk)
        if checksum(tmp) != meta.read_text().split()[0]:
            raise ValueError("逐笔档下载校验失败")
        tmp.replace(path)
    if not (path.exists() and meta.exists()):
        return None
    if checksum(path) != meta.read_text().split()[0]:
        raise ValueError("逐笔档校验失败")
    return path


def cross_check(raw_path, patch):
    """Re-sum the constituent raw trades according to the archive's f/l boundaries."""
    import numpy as np
    targets = patch.filter(pc.equal(patch["source"], "daily_archive"))
    if not len(targets):
        return None
    first = targets["f"].to_numpy()
    last = targets["l"].to_numpy()
    if (first > last).any() or (first[1:] <= last[:-1]).any():
        raise ValueError("日档逐笔区间重叠、倒序或无效")
    selected = []
    with ZipFile(raw_path) as archive:
        name, = (n for n in archive.namelist() if n.endswith(".csv"))
        with archive.open(name) as f:
            batches = csv.open_csv(f, convert_options=csv.ConvertOptions(
                column_types={"id": pa.int64(), "price": TYPES["p"], "qty": TYPES["q"],
                              "is_buyer_maker": pa.bool_()},
                include_columns=["id", "price", "qty", "is_buyer_maker"]))
            for batch in batches:
                ids = batch["id"].to_numpy()
                index = np.searchsorted(first, ids, side="right") - 1
                mask = (index >= 0) & (ids <= last[index])
                if mask.any():
                    selected.extend(batch.filter(pa.array(mask)).to_pylist())
    trades = iter(selected)
    current = next(trades, None)
    status = Counter()
    unresolved = []
    covered = 0
    for row in targets.to_pylist():
        reason = "matched"
        missing = []
        quantity = Decimal(0)
        for expected in range(row["f"], row["l"]+1):
            if current is None or current["id"] != expected:
                missing.append(expected)
                reason = "missing_raw_id"
                continue
            if current["price"] != row["p"] or current["is_buyer_maker"] != row["m"]:
                reason = "price_or_side_mismatch"
            quantity += current["qty"]
            current = next(trades, None)
        if reason == "matched" and quantity != row["q"]:
            reason = "quantity_mismatch"
        if reason == "matched":
            covered += row["l"] - row["f"] + 1
        else:
            unresolved.append(dict(agg_id=row["a"], first=row["f"], last=row["l"],
                                   absent_ids=missing, reason=reason))
        status[reason] += 1
    if current is not None:
        raise ValueError("逐笔编号重复或乱序")
    return dict(archive=raw_path.name, sha256=checksum(raw_path), agg_intervals=dict(status),
                raw_rows_in_matched_intervals=covered, unresolved=unresolved)


def recover(client, day, market, report, entries, fetch_raw):
    root = Path("data/live_day") / day
    archive = root / "official" / f"{market}-{SYMBOL}-aggTrades-{day}.zip"
    digest = load(EVIDENCE / "official_checksums.json")[archive.name]["sha256"]
    daily = read_daily(archive, market, digest)
    patch, details = build_patch(daily, entries)
    path = CACHE / day / f"{market}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.tmp")
    pq.write_table(patch, tmp, compression="zstd")
    patch = pq.ParquetFile(tmp).read()
    live = read_live(root / "raw", market, day)
    matched = verify_union(live, patch, daily)
    if len(live) != report["local"]["rows"] or len(daily) != report["official_day"]["rows"]:
        raise ValueError("统计与原始报告不一致")
    tmp.replace(path)
    del daily, live
    raw = raw_file(client, day, fetch_raw) if market == "usdm" else None
    result = dict(date=day, market=market, symbol=SYMBOL, original=matched-len(patch),
                  gaps=len(entries), missing=len(patch), rest=sum(r["rest"] for r in details),
                  daily_archive=sum(r["daily_archive"] for r in details), merged_matched=matched,
                  official_sha256=digest, overlay_sha256=checksum(path),
                  raw_cross_check=cross_check(raw, patch) if raw else None, intervals=details)
    print(day, market, result["raw_cross_check"], matched, flush=True)
    return result


def check_summary():
    """Check report consistency only. No network or market records required."""
    summary = load(RESULTS / "recovery.json")
    hashes = load(EVIDENCE / "official_checksums.json")
    remaining = {(d, m) for d in DAYS for m in ENDPOINTS}
    totals = Counter()
    for row in summary["records"]:
        market, day = row["market"], row["date"]
        remaining.remove((day, market))
        report = load(EVIDENCE / f"{market}_{day[5:].replace('-', '')}.json")
        expected = ranges(report)
        intervals = row["intervals"]
        if expected != [(i["first_id"], i["last_id"]) for i in intervals]:
            raise ValueError("恢复区间与原始跳号清单不符")
        for i in intervals:
            if min(i["rest"], i["daily_archive"]) < 0 or (
                    i["rest"] + i["daily_archive"] != i["last_id"] - i["first_id"] + 1):
                raise ValueError("区间来源计数不符")
        raw = row["raw_cross_check"]
        if raw and sum(raw["agg_intervals"].values()) != row["daily_archive"]:
            raise ValueError("逐笔档核验数量不符")
        archive = f"{market}-{SYMBOL}-aggTrades-{day}.zip"
        if row["official_sha256"] != hashes[archive]["sha256"]:
            raise ValueError("日档校验摘要不符")
        counts = dict(original=report["local"]["rows"], missing=report["local"]["missing_total"],
                      gaps=len(expected), merged_matched=report["official_day"]["rows"],
                      rest=sum(i["rest"] for i in intervals),
                      daily_archive=sum(i["daily_archive"] for i in intervals))
        if any(row[k] != v for k, v in counts.items()):
            raise ValueError("各市场日统计不符")
        totals.update(counts)
    if remaining or dict(totals) != summary["totals"]:
        raise ValueError("缺少市场日或两日合计不符")
    print("Summary consistent (no raw records read):", dict(totals))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--offline", action="store_true", help="仅用已缓存接口页和本地日档")
    mode.add_argument("--fetch-raw", action="store_true", help="下载合约逐笔日档用于复算")
    mode.add_argument("--check-summary", action="store_true", help="只检查汇总与原对账的一致性，无需原始数据")
    args = parser.parse_args()
    if args.check_summary:
        return check_summary()
    if not Path("data/live_day").is_dir():
        parser.error("需要采集机的 data/live_day 原始行情与日档。无原始数据时请阅读 results/recovery.json。")
    with session() as client:
        records = [recover(client, *args_for_day, args.fetch_raw)
                   for args_for_day in fetch_all(client, args.offline)]
    fields = ["original", "gaps", "missing", "rest", "daily_archive", "merged_matched"]
    totals = {key: sum(row[key] for row in records) for key in fields}
    result = dict(totals=totals, records=records, fields=FIELDS,
                  note="REST 数据独立请求，日档补入部分只证明恢复完整性。原实录未改写。补入行没有实时接收时间，不能用于实盘时序回放。")
    save(RESULTS / "recovery.json", result)
    print(totals)


if __name__ == "__main__":
    main()
