"""成交编号检查与官方 aggTrades 对账。

用法：
  python reconcile_trades.py scan --data-root data/lesson2_real_24h_v2 --market spot
  python reconcile_trades.py download --market spot --date 2026-10-28 --out-dir data/official
  python reconcile_trades.py compare --data-root data/lesson2_real_24h_v2 --market spot \
      --date 2026-10-28 --zip data/official/BTCUSDT-aggTrades-2026-10-28.zip
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import zipfile
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterable

import pyarrow.parquet as pq

from sim_exchange.storage import ParquetEventStore

BASE = "https://data.binance.vision/data"
SPOT_PATH = "spot/daily/aggTrades/{symbol}/{symbol}-aggTrades-{date}.zip"
USDM_PATH = "futures/um/daily/aggTrades/{symbol}/{symbol}-aggTrades-{date}.zip"


def day_bounds(date: str) -> tuple[int, int]:
    dt = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start = int(dt.timestamp() * 1000)
    return start, start + 86_400_000


def official_url(market: str, symbol: str, date: str) -> str:
    template = SPOT_PATH if market == "spot" else USDM_PATH
    return f"{BASE}/{template.format(symbol=symbol.upper(), date=date)}"


def _num(value, default=0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def local_trades(root: str | Path, market: str, symbol: str,
                 date: str | None = None) -> list[dict]:
    start, end = day_bounds(date) if date else (None, None)
    store = ParquetEventStore(root)
    rows = []
    for path in store.files(market, symbol):
        pf = pq.ParquetFile(path)
        names = set(pf.schema_arrow.names)
        columns = [x for x in ("event_type", "recv_ts_ms", "trade_ts_ms",
                               "replay_ts_ms", "p", "q", "m", "a", "f", "l", "t")
                   if x in names]
        for batch in pf.iter_batches(batch_size=8192, columns=columns):
            for row in batch.to_pylist():
                if row.get("event_type") != "trade":
                    continue
                ts = row.get("trade_ts_ms") or row.get("replay_ts_ms") or row.get("recv_ts_ms")
                if ts is None:
                    continue
                if start is not None and not (start <= ts < end):
                    continue
                rows.append({"a": row.get("a"), "p": row.get("p"), "q": row.get("q"),
                             "T": ts, "m": row.get("m"), "f": row.get("f"),
                             "l": row.get("l"), "t": row.get("t")})
    return rows


@dataclass
class GapReport:
    rows: int = 0
    rows_with_id: int = 0
    first_id: int | None = None
    last_id: int | None = None
    missing_total: int = 0
    duplicate_ids: int = 0
    gaps: list[dict] = field(default_factory=list)
    id_field: str = "a"

    def as_dict(self) -> dict:
        return asdict(self)


def scan_gaps(rows: Iterable[dict], id_field: str = "a") -> GapReport:
    report = GapReport(rows=0, id_field=id_field)
    ids: dict[int, dict] = {}
    for row in rows:
        report.rows += 1
        value = row.get(id_field)
        if value is None:
            continue
        try:
            key = int(value)
        except (TypeError, ValueError):
            continue
        report.rows_with_id += 1
        if key in ids:
            report.duplicate_ids += 1
        else:
            ids[key] = row
    if not ids:
        return report
    ordered = sorted(ids)
    report.first_id, report.last_id = ordered[0], ordered[-1]
    for prev, nxt in zip(ordered, ordered[1:]):
        if nxt == prev + 1:
            continue
        missing = nxt - prev - 1
        if missing <= 0:
            continue
        report.missing_total += missing
        report.gaps.append({
            "previous_id": prev,
            "next_id": nxt,
            "missing": missing,
            "previous_ts_ms": ids[prev].get("T"),
            "next_ts_ms": ids[nxt].get("T"),
        })
    return report


# ---------------------------------------------------------------- 官方文件
def download_official(market: str, symbol: str, date: str, out_dir: str | Path,
                      proxy: str | None = None, force: bool = False) -> Path:
    import requests

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{market}-{symbol.upper()}-aggTrades-{date}.zip"
    if path.exists() and not force:
        return path
    proxies = {"http": proxy, "https": proxy} if proxy else None
    response = requests.get(official_url(market, symbol, date), timeout=60,
                            proxies=proxies, stream=True)
    response.raise_for_status()
    tmp = path.with_suffix(".zip.tmp")
    with tmp.open("wb") as fh:
        for chunk in response.iter_content(1 << 20):
            if chunk:
                fh.write(chunk)
    tmp.replace(path)
    return path


def read_official_zip(path: str | Path) -> list[dict]:
    path = Path(path)
    with zipfile.ZipFile(path) as zf:
        names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not names:
            raise ValueError(f"压缩包里没有 CSV: {path}")
        raw = zf.read(names[0])
    text = raw.decode("utf-8-sig")
    first = text.splitlines()[0] if text else ""
    # 官方日文件有表头；兼容无表头/旧格式。
    has_header = any(ch.isalpha() for ch in first.split(",")[0])
    rows = []
    if has_header:
        reader = csv.DictReader(io.StringIO(text))
        for item in reader:
            rows.append(_normalize_official(item))
    else:
        reader = csv.reader(io.StringIO(text))
        for item in reader:
            if len(item) < 7:
                continue
            rows.append({"a": _int(item[0]), "p": item[1], "q": item[2],
                         "f": _int(item[3]), "l": _int(item[4]),
                         "T": (_int(item[5]) // 1000 if _int(item[5]) and _int(item[5]) > 10**14 else _int(item[5])),
                         "m": str(item[6]).lower() == "true"})
    return [r for r in rows if r["a"] is not None and r["T"] is not None]


def _normalize_official(item: dict) -> dict:
    def pick(*names):
        for name in names:
            if name in item and item[name] not in (None, ""):
                return item[name]
        return None

    ts = _int(pick("transact_time", "T", "time"))
    # 2026 年部分官方文件把 transact_time 存成微秒；本地统一用毫秒。
    if ts is not None and ts > 10**14:
        ts //= 1000
    return {
        "a": _int(pick("agg_trade_id", "a", "id")),
        "p": pick("price", "p"),
        "q": pick("quantity", "q", "qty"),
        "f": _int(pick("first_trade_id", "f")),
        "l": _int(pick("last_trade_id", "l")),
        "T": ts,
        "m": str(pick("is_buyer_maker", "m")).lower() == "true",
    }


def _dec(value) -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def _same_value(left: dict, right: dict) -> bool:
    return (left.get('T') == right.get('T')
            and _dec(left['p']) == _dec(right['p'])
            and _dec(left['q']) == _dec(right['q'])
            and left['m'] == right['m']
            and all(left.get(k) is None or left[k] == right.get(k) for k in ('f', 'l')))


def compare_trades(local: list[dict], official: list[dict],
                   window: bool = True, max_samples: int = 20) -> dict:
    """优先按 aggTrade ID 对账；本地没有 ID 时退回字段级匹配。"""
    local_has_ids = any(row.get("a") is not None for row in local)
    if window and local:
        lo, hi = min(r['T'] for r in local), max(r['T'] for r in local)
        official = [r for r in official if lo <= r['T'] <= hi]
    official_by_id = {int(row['a']): row for row in official}
    if len(official_by_id) != len(official):
        raise ValueError('官方文件存在重复编号，请先核验来源')

    result = {
        "mode": "agg_trade_id" if local_has_ids else "fields",
        "local_rows": len(local), "official_rows": len(official_by_id),
        "matched": 0, "missing_in_local": 0, "missing_in_official": 0,
        "value_mismatch": 0, "samples": [],
    }

    if local_has_ids:
        local_by_id = {}
        conflicts = set()
        unidentified = 0
        for row in local:
            if row.get('a') is None:
                unidentified += 1
                continue
            key = int(row['a'])
            if key in local_by_id and not _same_value(local_by_id[key], row):
                conflicts.add(key)
            local_by_id[key] = row
        result['unidentified_rows'] = unidentified
        result['duplicate_rows'] = len(local) - unidentified - len(local_by_id)
        result['conflicting_ids'] = sorted(conflicts)
        result["missing_in_local"] = len(set(official_by_id) - set(local_by_id))
        result["missing_in_official"] = len(set(local_by_id) - set(official_by_id))
        for key in sorted(set(local_by_id) & set(official_by_id)):
            if key not in conflicts and _same_value(local_by_id[key], official_by_id[key]):
                result["matched"] += 1
            else:
                result["value_mismatch"] += 1
                if len(result["samples"]) < max_samples:
                    result["samples"].append({"id": key, "local": local_by_id[key],
                                              "official": official_by_id[key]})
    else:
        # 旧批次没有保存 a：只能按 (T,p,q,m) 多重集匹配，结果明确标为字段级。
        from collections import Counter
        def fields(row):
            return row['T'], _dec(row['p']), _dec(row['q']), row['m']
        lc, oc = Counter(map(fields, local)), Counter(map(fields, official))
        matched = sum((lc & oc).values())
        result["matched"] = matched
        result["missing_in_local"] = sum((oc - lc).values())
        result["missing_in_official"] = sum((lc - oc).values())
        result["value_mismatch"] = 0
        for key, count in list((lc - oc).items())[:max_samples]:
            result['samples'].append({'missing_in_official': list(map(str, key)), 'count': count})
    result["match_rate_local"] = (result["matched"] / len(local)) if local else None
    result["match_rate_official"] = (result["matched"] / len(official_by_id)) if official_by_id else None
    return result


def aggregate_minutes(rows: Iterable[dict], bucket_ms: int = 60_000) -> dict[int, dict]:
    groups: dict[int, dict] = {}
    for row in rows:
        ts = row.get("T")
        if ts is None:
            continue
        key = int(ts) // bucket_ms
        qty = _num(row.get("q"))
        price = _num(row.get("p"))
        item = groups.setdefault(key, {"qty": 0.0, "notional": 0.0,
                                       "buy_qty": 0.0, "sell_qty": 0.0, "count": 0})
        item["qty"] += qty
        item["notional"] += qty * price
        item["buy_qty" if not row.get("m") else "sell_qty"] += qty
        item["count"] += 1
    for item in groups.values():
        item["vwap"] = item["notional"] / item["qty"] if item["qty"] else None
    return groups


def compare_aggregate(local: list[dict], official: list[dict]) -> dict:
    """按分钟聚合对账；用于逐笔口径不同（trade vs aggTrade）的旧批次。"""
    left, right = aggregate_minutes(local), aggregate_minutes(official)
    common = sorted(set(left) & set(right))
    diffs = []
    for key in common:
        if right[key]["qty"] > 0:
            diffs.append(abs(left[key]["qty"] - right[key]["qty"]) / right[key]["qty"])
    diffs.sort()
    worst = max(common, key=lambda k: abs(left[k]["qty"] - right[k]["qty"]) /
                right[k]["qty"] if right[k]["qty"] else 0.0) if common else None
    local_overlap = sum(left[k]["qty"] for k in common)
    official_overlap = sum(right[k]["qty"] for k in common)
    return {
        "mode": "minute_aggregate",
        "local_rows": len(local), "official_rows": len(official),
        "local_minutes": len(left), "official_minutes": len(right),
        "common_minutes": len(common),
        "local_volume": sum(x["qty"] for x in left.values()),
        "official_volume": sum(x["qty"] for x in right.values()),
        "local_overlap_volume": local_overlap,
        "official_overlap_volume": official_overlap,
        "overlap_volume_diff_pct": ((local_overlap - official_overlap) / official_overlap
                                    if official_overlap else None),
        "volume_diff_pct": ((sum(x["qty"] for x in left.values())
                             - sum(x["qty"] for x in right.values()))
                            / sum(x["qty"] for x in right.values())
                            if sum(x["qty"] for x in right.values()) else None),
        "minute_qty_diff_mean": sum(diffs) / len(diffs) if diffs else None,
        "minute_qty_diff_p95": diffs[int(len(diffs) * 0.95)] if diffs else None,
        "minute_qty_diff_max": max(diffs) if diffs else None,
        "worst_minute": worst,
        "worst_minute_detail": ({"local": left[worst], "official": right[worst]}
                                if worst is not None else None),
    }


def markdown_aggregate(result: dict, market: str, symbol: str, date: str | None) -> str:
    lines = [f"# {market} {symbol} 分钟聚合对账", ""]
    if date:
        lines.append(f"- 日期（UTC）：{date}")
    lines += [
        f"- 本地成交行数：{result['local_rows']}",
        f"- 官方成交行数：{result['official_rows']}",
        f"- 重叠分钟：{result['common_minutes']}",
        f"- 本地总量：{result['local_volume']:.6f}",
        f"- 官方总量：{result['official_volume']:.6f}",
        f"- 重叠分钟本地量：{result['local_overlap_volume']:.6f}",
        f"- 重叠分钟官方量：{result['official_overlap_volume']:.6f}",
        f"- 重叠分钟总量差：{result['overlap_volume_diff_pct']:.6%}" if result["overlap_volume_diff_pct"] is not None else "- 重叠分钟总量差：n/a",
        f"- 全日总量差（含本地未覆盖时段）：{result['volume_diff_pct']:.6%}" if result["volume_diff_pct"] is not None else "- 全日总量差：n/a",
        f"- 分钟量差均值：{result['minute_qty_diff_mean']:.6%}" if result["minute_qty_diff_mean"] is not None else "- 分钟量差均值：n/a",
        f"- 分钟量差 P95：{result['minute_qty_diff_p95']:.6%}" if result["minute_qty_diff_p95"] is not None else "- 分钟量差 P95：n/a",
        f"- 分钟量差最大：{result['minute_qty_diff_max']:.6%}" if result["minute_qty_diff_max"] is not None else "- 分钟量差最大：n/a",
        "",
        "> 分钟聚合只能证明总量/均价一致，不能替代逐笔 ID 对账。",
    ]
    return "\n".join(lines)


def markdown_report(result: dict, market: str, symbol: str, date: str | None,
                    gaps: GapReport | None = None) -> str:
    lines = [f"# {market} {symbol} 聚合成交对账", ""]
    if date:
        lines.append(f"- 日期（UTC）：{date}")
    lines.append(f"- 本地行数：{result['local_rows']}")
    lines.append(f"- 官方窗口内行数：{result['official_rows']}")
    lines.append(f"- 对账模式：{result['mode']}")
    lines.append(f"- 匹配：{result['matched']}")
    lines.append(f"- 本地缺少：{result['missing_in_local']}")
    lines.append(f"- 官方缺少：{result['missing_in_official']}")
    lines.append(f"- 字段不一致：{result['value_mismatch']}")
    if result.get("match_rate_local") is not None:
        lines.append(f"- 本地匹配率：{result['match_rate_local']:.6f}")
    if gaps and gaps.rows_with_id:
        lines.append(f"- 本地 ID 跳号：{len(gaps.gaps)} 段，共缺 {gaps.missing_total} 笔")
        for gap in gaps.gaps[:10]:
            lines.append(f"  - {gap['previous_id']} → {gap['next_id']}，缺 {gap['missing']} 笔")
    elif gaps and gaps.rows:
        lines.append("- 本地 ID 跳号：未检查（本地没有 aggTrade ID）")
    lines.append("")
    lines.append("> 字段级模式只说明成交元组的多重集差异；没有 aggTrade ID 时不能声称逐笔对齐。")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("scan")
    p.add_argument("--data-root", required=True)
    p.add_argument("--market", choices=["spot", "usdm"], required=True)
    p.add_argument("--symbol", default="BTCUSDT")
    p.add_argument("--date")
    p.add_argument("--out")

    p = sub.add_parser("download")
    p.add_argument("--market", choices=["spot", "usdm"], required=True)
    p.add_argument("--symbol", default="BTCUSDT")
    p.add_argument("--date", required=True)
    p.add_argument("--out-dir", default="data/official")
    p.add_argument("--proxy")
    p.add_argument("--force", action="store_true")

    p = sub.add_parser("compare")
    p.add_argument("--data-root", required=True)
    p.add_argument("--market", choices=["spot", "usdm"], required=True)
    p.add_argument("--symbol", default="BTCUSDT")
    p.add_argument("--date", required=True)
    p.add_argument("--zip", required=True)
    p.add_argument("--out")
    p.add_argument("--no-window", action="store_true")

    p = sub.add_parser("aggregate")
    p.add_argument("--data-root", required=True)
    p.add_argument("--market", choices=["spot", "usdm"], required=True)
    p.add_argument("--symbol", default="BTCUSDT")
    p.add_argument("--date", required=True)
    p.add_argument("--zip", required=True)
    p.add_argument("--out")

    args = parser.parse_args()
    if args.command == "download":
        path = download_official(args.market, args.symbol, args.date,
                                 args.out_dir, args.proxy, args.force)
        print(path)
        return

    rows = local_trades(args.data_root, args.market, args.symbol,
                        getattr(args, "date", None))
    if args.command == "scan":
        report = scan_gaps(rows)
        payload = report.as_dict()
        payload["market"], payload["symbol"] = args.market, args.symbol
        payload['date'] = args.date
        if not report.rows or report.rows_with_id != report.rows:
            payload['warning'] = '没有成交或编号不全，无法核实完整跳号情况。'
            if not report.rows_with_id:
                payload['missing_total'] = None
        text = json.dumps(payload, ensure_ascii=False, indent=2)
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(text, encoding="utf-8")
        print(text)
        return

    official = read_official_zip(args.zip)
    if args.command == "aggregate":
        result = compare_aggregate(rows, official)
        result["market"], result["symbol"], result["date"] = args.market, args.symbol, args.date
        text = json.dumps(result, ensure_ascii=False, indent=2)
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(text, encoding="utf-8")
            Path(args.out).with_suffix(".md").write_text(
                markdown_aggregate(result, args.market, args.symbol, args.date),
                encoding="utf-8")
        print(text)
        return

    result = compare_trades(rows, official, window=not args.no_window)
    gaps = scan_gaps(rows)
    result["gaps"] = gaps.as_dict()
    result["market"], result["symbol"], result["date"] = args.market, args.symbol, args.date
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text, encoding="utf-8")
        Path(args.out).with_suffix(".md").write_text(
            markdown_report(result, args.market, args.symbol, args.date, gaps),
            encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
