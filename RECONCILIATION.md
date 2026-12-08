# 聚合成交对账说明（作业三）

对账日期：2026-10-28（UTC）；本地数据：`data/lesson2_real_24h_v2`；官方文件：`data.binance.vision` 日度 aggTrades。  
结论先行：**现货逐笔字段完全一致；U 本位旧批次是逐笔 `trade` 口径，只能做分钟聚合对账，聚合总量差 0.013%；新采集器已改 aggTrade，并用 850 笔新样本验证编号连续。**

## 一、现货：官方日文件逐笔对账

| 项目 | 数值 |
|---|---:|
| 本地成交行数 | 552,536 |
| 官方文件在本地时间窗内的行数 | 552,536 |
| 匹配 | 552,536 |
| 本地缺少 | 0 |
| 官方缺少 | 0 |
| 价格/数量/方向不一致 | 0 |
| 本地匹配率 | 100.0000% |

- 对账模式：字段级（`trade_ts_ms, price, quantity, is_buyer_maker` 多重集）。旧批次写入时还没有 `a` 列，所以不能按 ID 对齐；但 55 万行**零差异**，说明本地现货确实是 aggTrade 口径，只是当时没保存编号。
- 官方文件把 `transact_time` 存成**微秒**（16 位），本地统一毫秒；工具已自动除以 1000，否则会出现“官方 0 行”的假差异。

## 二、新采样：现货 aggTrade 编号连续性

2026-12-08 用新采集器录了 80 秒现货（`data/lesson3_spot_smoke`）：

| 项目 | 数值 |
|---|---:|
| 成交行数 | 850 |
| 有 aggTrade ID 的行数 | 850 |
| 首/末 ID | 4,157,878,226 / 4,157,879,075 |
| 跳号段 | 0 |
| 缺失笔数 | 0 |
| 重复 ID | 0 |
| 与官方 REST 同 ID 对比 | 850/850 匹配，0 字段不一致 |

这证明新链路从 WS 消息到 Parquet 都保留了 `a`，且 `scan` 能在有编号时正确检查跳号。旧批次没有 `a` 时，`scan` 会明确返回 `rows_with_id=0` 并给出警告，不会伪报“0 跳号”。

## 三、U 本位：旧批次是 trade，只能分钟聚合

| 项目 | 数值 |
|---|---:|
| 本地成交行数（逐笔 trade） | 1,612,233 |
| 官方 aggTrade 行数（全日） | 961,120 |
| 本地覆盖分钟 | 1,031 |
| 官方覆盖分钟 | 1,440 |
| 重叠分钟 | 1,031 |
| 重叠分钟本地量 | 71,590.610 |
| 重叠分钟官方量 | 71,599.986 |
| 重叠分钟总量差 | **-0.0131%** |
| 分钟量差均值 | 0.0688% |
| 分钟量差 P95 | 0.0284% |
| 分钟量差最大 | 35.20%（1 个缺口分钟） |
| 最差分钟 VWAP | 本地 80,460.94 / 官方 80,461.11 |

解释：

1. 旧 24 小时批次的 U 本位成交是逐笔 `trade`（1,612,233 行），官方日文件是 aggTrade（961,120 行），**行级本来就不该一一对应**；用 `compare` 跑字段级会得到 0 匹配，这是口径差异，不是数据错误。
2. 按分钟聚合后，重叠的 1,031 分钟总量只差 **0.0131%**，分钟量差 P95 为 **0.0284%**；说明两套数据描述的是同一批成交，差异来自聚合粒度、个别缺口和尾部分钟。
3. 最大 35.20% 的分钟是录制缺口；旧批次 24 小时里存在连接中断，不能用它声称“全天无缝”。
4. 本机 `fapi.binance.com` REST 返回 **451**，无法重新做 U 本位实时 aggTrade 采样；`record_market.py` / `backfill_usdm_trades.py` 已改为保存 `a/f/l`，换到可访问环境即可直接跑 `scan` 和逐笔 `compare`。

## 四、复现命令

```powershell
# 下载官方日文件
.venv\Scripts\python.exe reconcile_trades.py download --market spot --date 2026-10-28 --out-dir data/official
.venv\Scripts\python.exe reconcile_trades.py download --market usdm --date 2026-10-28 --out-dir data/official

# 现货逐笔（字段级，旧批次无 a）
.venv\Scripts\python.exe reconcile_trades.py compare --data-root data/lesson2_real_24h_v2 --market spot --date 2026-10-28 --zip data/official/spot-BTCUSDT-aggTrades-2026-10-28.zip --out output/lesson3/spot_compare.json

# U 本位分钟聚合（旧批次 trade 口径）
.venv\Scripts\python.exe reconcile_trades.py aggregate --data-root data/lesson2_real_24h_v2 --market usdm --date 2026-10-28 --zip data/official/usdm-BTCUSDT-aggTrades-2026-10-28.zip --out output/lesson3/usdm_aggregate.json

# 新采样编号扫描
.venv\Scripts\python.exe reconcile_trades.py scan --data-root data/lesson3_spot_smoke --market spot --out output/lesson3/spot_smoke_scan.json
```

## 五、边界

- 字段级对账不能证明“逐笔 ID 对齐”；它只证明成交元组的多重集一致。要证明 ID 对齐，本地必须有 `a`。
- 分钟聚合不能替代逐笔对账；它只能说明总量/均价一致。
- 官方日文件是 UTC 日；本地 `trade_ts_ms` 也是 UTC 毫秒，未做时区偏移。
- 对账只覆盖 BTCUSDT；其他交易对复用同一工具，但需要各自下载官方文件。
