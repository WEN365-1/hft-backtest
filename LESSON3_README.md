# 作业三：完善模拟交易所

本分支在作业二行情链路之上补齐了下单、撤单、撮合、成交回报与账户，并把缺页行为、成交编号对账和接口细节按作业要求落地。

## 一、作业要求与实现位置

| 作业要求 | 实现 | 验收 |
|---|---|---|
| 缺页期间照常推送成交；启动前没快照也推 | `sim_exchange/exchange.py`：`_held` 只拦 `depth`，`trade` 始终 `_publish` | `test_trade_is_pushed_during_gap_and_before_first_snapshot` |
| 现货/U 本位统一 aggTrade 并保存编号 | `live_source.py` 保留 `a/f/l`；`storage.py` 增加 `a/f/l/t` 列；`record_market.py`、`backfill_usdm_trades.py` 写入编号 | `test_live_message_uses_same_unified_trade_schema`、`test_reconcile.py` |
| 按编号检查一天成交、列出跳号 | `reconcile_trades.py scan` | 新采样 850 笔连续编号，0 跳号 |
| 下载官方 aggTrades 逐笔对账 | `reconcile_trades.py download/compare/aggregate` | `RECONCILIATION.md` |
| 回调能拿到 exchange、查盘口/下单/撤单 | `SimExchange._notify` 按回调签名传入 exchange；`book/place_order/cancel_order` | `test_callback_can_query_book_and_place_order_via_exchange` |
| 事件不可变、不再逐订阅者复制 | `events.freeze`：dict→MappingProxyType、list→tuple；`_publish` 只冻结一次 | `test_events_are_immutable_and_shared_without_copy` |
| 取消订阅 | `subscribe()` 返回 `Subscription`，`unsubscribe()` 支持按句柄或策略 | `test_unsubscribe_removes_one_strategy_only` |
| 最优买卖价订阅 | `market.symbol.bbo`，最优价或数量变化才推 | `test_bbo_pushes_only_when_best_price_or_quantity_changes` |
| 回放只读指定市场 | `ParquetReplaySource(..., markets={"spot"})`；`SimExchange(..., markets=...)` | `test_replay_can_read_only_selected_market` |
| 下单/撤单/查询订单与持仓 | `place_order/cancel_order/open_orders/order/position/account` | `test_matching.py` 全部场景 |
| 订单/回报延迟，接口可换分布 | `LatencyModel` + `FixedLatency`；`MatchEngine` 接受 `sample()` 模型 | `test_order_never_fills_before_arrival_or_reports_before_latency` |
| 市价/可成交限价逐档吃单，自吃量在下次盘口更新前锁定 | `MatchEngine._execute_taker` + `_self_consumed` | `test_market_buy_walks_two_ask_levels`、`test_two_consecutive_market_orders...` |
| 挂单四种成交情况 | `_arrive`、`_match_crossed`、`on_trade` | `test_resting_buy_fills_when...` 三组 + 同价队列测试 |
| 队列/撤单两模型、队列不超总量 | `_update_side_queue`：`back` / `pro_rata`，任何分支 `min(ahead, new_total)` | `test_queue_models_differ...` |
| 撤单延迟，撤单前仍可成交 | `cancel()` 调度 `cancel_latency`；`_cancel_arrive` 只撤剩余 | `test_partial_fill_then_cancel_arrives_after_fill`、`test_cancel_and_trade_same_timestamp_trade_wins` |
| 手续费分市场/ maker-taker | `FeeSchedule`：spot 0.1%/0.1%，usdm 0.02%/0.05% | 测试中的 fees 断言 |
| 订单状态与成交回调 | `on_order`、`on_fill`，话题 `market.symbol.order/fill` | 所有撮合测试 |
| 账户现金/持仓/手续费/已实现/未实现 | `account.py`：现货现金流、U 本位已实现盈亏；`snapshot()` | `test_market_buy_walks_two_ask_levels`、实验输出 |
| 至少 8 个手算场景 | `tests/test_matching.py` 10 个场景 | 52 tests 全通过 |
| 旧策略在新交易所重跑并解释差异 | `run_lesson3_experiments.py` + `LegacyImbalanceStrategy` | `LESSON3_RESULTS.md` |
| 买一/卖一挂单策略，两种队列模型比较 | `QuoteBothSidesStrategy` | `LESSON3_RESULTS.md` |
| 订单到达前不成交、回报到达前看不到 | 调度器 + `report_latency` | `test_order_never_fills_before_arrival_or_reports_before_latency` |

## 二、结构

```
sim_exchange/
  events.py       不可变事件
  account.py      费用、持仓、现金、已实现/未实现
  matching.py     订单状态机、调度器、撮合、排队、撤单模型
  exchange.py     行情重建、gap/trade 推送、BBO、订阅、订单 API
  strategies.py   旧策略迁移版、双边挂单策略
reconcile_trades.py   编号扫描 / 官方文件下载 / 逐笔与分钟聚合对账
run_lesson3_experiments.py  旧回测器 vs 新交易所、两种撤单模型
tests/test_matching.py          10 个手算撮合场景
tests/test_lesson3_interfaces.py 接口/缺页/不可变/市场过滤
tests/test_reconcile.py         对账工具
```

### 时钟与调度

`SimExchange.run()` 用行情事件的 `recv_ts_ms`（有 `replay_ts_ms` 时优先）作为交易所时钟：

1. 处理 `< ts` 的到期动作（订单到达、撤单到达、回报投递）；
2. 应用当前行情事件；
3. 处理 `<= ts` 的到期动作。

订单在 `now + order_latency.sample()` 到达；撤单在 `now + cancel_latency.sample()` 到达；成交/订单回报在 `now + report_latency.sample()` 投递。账户在成交时立即记账，策略在回报到达时才看到。

### 撮合与排队

- 市价/可成交限价：按到达时盘口逐档吃；`_self_consumed` 记录自己吃掉的量，下一次该侧盘口更新前后续订单不能重复吃。
- 挂单：到达时 `queue_ahead = 该价位总量`；同价主动成交先扣 `queue_ahead`，扣完才成交。
- 四种挂单成交：到达即交叉、之后卖一降到买价、主动卖穿价、主动卖同价且队列耗尽。
- 撤单模型：
  - `back`：撤单都发生在自己后面，前方只被成交消耗；仍强制 `queue_ahead <= new_total`。
  - `pro_rata`：按撤单前 `ahead / old_total` 比例分摊撤单。
- 盘口减少中扣除已发生的主动成交量，剩余才算撤单，避免成交/撤单重复扣减。

## 三、运行

```powershell
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\python.exe demo_sim_exchange.py --data-root data/lesson2_demo
.venv\Scripts\python.exe run_lesson3_experiments.py --minutes 10
```

对账：

```powershell
.venv\Scripts\python.exe reconcile_trades.py scan --data-root data/lesson3_spot_smoke --market spot
.venv\Scripts\python.exe reconcile_trades.py download --market spot --date 2026-10-28 --out-dir data/official
.venv\Scripts\python.exe reconcile_trades.py compare --data-root data/lesson2_real_24h_v2 --market spot --date 2026-10-28 --zip data/official/spot-BTCUSDT-aggTrades-2026-10-28.zip
.venv\Scripts\python.exe reconcile_trades.py aggregate --data-root data/lesson2_real_24h_v2 --market usdm --date 2026-10-28 --zip data/official/usdm-BTCUSDT-aggTrades-2026-10-28.zip
```

## 四、策略 API 示例

```python
from sim_exchange import OrderRequest, SimExchange

ex = SimExchange(source, order_latency_ms=50, cancel_latency_ms=50,
                 report_latency_ms=10, cancel_model="pro_rata")
ex.subscribe(strategy, ["usdm.BTCUSDT.book", "usdm.BTCUSDT.bbo",
                        "usdm.BTCUSDT.order", "usdm.BTCUSDT.fill"])

order_id = ex.place_order(OrderRequest("usdm", "BTCUSDT", "BUY", "LIMIT",
                                       0.001, 60000.0, "my-order"))
ex.cancel_order(order_id)
book = ex.book("usdm", "BTCUSDT")
orders = ex.open_orders("usdm", "BTCUSDT")
position = ex.position("usdm", "BTCUSDT")
account = ex.account()
```

## 五、已知边界

- 合成数据只用于工程验收，收益数字没有策略含义；对比实验用同一段合成数据，重点看“净额是否一致”和“成交率差异”。
- L2 没有订单 ID，`queue_ahead` 是估计；两种撤单模型是边界/近似，不是真实队列还原。
- `self_consumed` 只约束撮合，不修改推给策略的市场盘口；这是“自身冲击”的简化。
- 同一价位多个本方订单各自维护队列，未实现共享队列；作业验收场景未要求，代码注释已标明。
- 现货按现金流记账，U 本位按已实现盈亏记账；未实现资金费、强平、ADL、VIP 返佣。
- 本机 U 本位 REST 返回 451，无法重新做实时 U 本位 aggTrade 采样；旧 24 小时批次是逐笔 `trade`，对账说明里明确区分。

## 六、提交

- 分支：`sim-exchange`
- 提交内容：代码、测试、`RECONCILIATION.md`、`LESSON3_RESULTS.md`、本说明。
- 不提交：`data/` 下的原始行情、官方 zip、运行输出。
