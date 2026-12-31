# 作业三：完善模拟交易所

本分支在作业二行情链路之上补齐了下单、撤单、撮合、成交回报与账户，并把缺页行为、成交编号对账和接口细节按作业要求落地。

加分项见[双日实录研究](lesson3_bonus/双日实录研究.pdf)、[复核与运行说明](lesson3_bonus/README.md)。下载后打开 lesson3_bonus/demo.html 可以离线比较只差 1 毫秒的撤单结果。

## 一、作业要求与实现位置

| 作业要求 | 实现 | 验收 |
|---|---|---|
| 缺页期间照常推送成交；启动前没快照也推 | `sim_exchange/exchange.py`：`_held` 只拦 `depth`，`trade` 始终 `_publish` | `test_trade_is_pushed_during_gap_and_before_first_snapshot` |
| 现货/U 本位统一 aggTrade 并保存编号 | `live_source.py` 保留 `a/f/l`；`storage.py` 增加 `a/f/l/t` 列；`record_market.py`、`backfill_usdm_trades.py` 写入编号 | `test_live_message_uses_same_unified_trade_schema`、`test_reconcile.py` |
| 按编号检查一天成交、列出跳号 | `reconcile_trades.py scan` | 两日实录共 58 处跳号，逐处见 live_gap_events.json |
| 下载官方 aggTrades 逐笔对账 | `reconcile_trades.py download/compare/aggregate` | `RECONCILIATION.md` |
| 回调能拿到 exchange、查盘口/下单/撤单 | `SimExchange._notify` 按回调签名传入 exchange；`book/place_order/cancel_order` | `test_callback_can_query_book_and_place_order_via_exchange` |
| 事件不可变、不再逐订阅者复制 | `events.freeze`：dict→MappingProxyType、list→tuple；`_publish` 只冻结一次 | `test_events_are_immutable_and_shared_without_copy` |
| 取消订阅 | `subscribe()` 返回 `Subscription`，`unsubscribe()` 支持按句柄或策略 | `test_unsubscribe_removes_one_strategy_only` |
| 最优买卖价订阅 | `market.symbol.bbo`，最优价或数量变化才推 | `test_bbo_pushes_only_when_best_price_or_quantity_changes` |
| 回放只读指定市场 | `ParquetReplaySource(..., markets={"spot"})`；`SimExchange(..., markets=...)` | `test_replay_can_read_only_selected_market` |
| 下单/撤单/查询订单与持仓 | `place_order/cancel_order/open_orders/order/position/account` | `test_matching.py` 全部场景 |
| 订单/回报延迟，接口可换分布 | `LatencyModel` + `FixedLatency`；`MatchEngine` 接受 `sample()` 模型 | `test_order_never_fills_before_arrival_or_reports_before_latency` |
| 市价/可成交限价逐档吃单，自吃量在该档更新前锁定 | `MatchEngine._execute_taker` + `_self_consumed` | `test_market_buy_walks_two_ask_levels`、`test_two_consecutive_market_orders...` |
| 挂单四种成交情况 | `_arrive`、`_match_crossed`、`on_trade` | `test_resting_buy_fills_when...` 三组 + 同价队列测试 |
| 队列/撤单两模型、队列不超总量 | `_update_side_queue`：`back` / `pro_rata`，任何分支 `min(ahead, new_total)` | `test_queue_models_differ...` |
| 撤单延迟，撤单前仍可成交 | `cancel()` 调度 `cancel_latency`；`_cancel_arrive` 只撤剩余 | `test_partial_fill_then_cancel_arrives_after_fill`、`test_cancel_and_trade_same_timestamp_trade_wins` |
| 手续费分市场/ maker-taker | `FeeSchedule`：spot 0.1%/0.1%，usdm 0.02%/0.05% | 测试中的 fees 断言 |
| 订单状态与成交回调 | `on_order`、`on_fill`，话题 `market.symbol.order/fill` | 所有撮合测试 |
| 账户现金/持仓/手续费/已实现/未实现 | `account.py`：现货现金流、U 本位已实现盈亏；`snapshot()` | `test_market_buy_walks_two_ask_levels`、实验输出 |
| 至少 8 个手算场景 | `tests/test_matching.py` 17 个场景 | 基础版 64 项，加分版合计 82 项 |
| 旧策略在新交易所重跑并解释差异 | `run_lesson3_experiments.py` + `LegacyImbalanceStrategy` | `LESSON3_RESULTS.md` |
| 买一/卖一挂单策略，两种队列模型比较 | `QuoteBothSidesStrategy` | `LESSON3_RESULTS.md` |
| 订单到达前不成交、回报到达前看不到 | 调度器 + `report_latency` | `test_order_never_fills_before_arrival_or_reports_before_latency` |

## 二、复现与验收

在仓库根目录执行以下命令，使用 Python 3.12。

```sh
python -m pip install -r requirements.txt
python -m pytest -q
python run_lesson3_experiments.py --minutes 10
python -m lesson3_bonus.summarize --check
python -m lesson3_bonus.recovery --check-summary
```

本分支共 82 项测试，其中基础版 64 项、加分研究 18 项。[基础版测试存档](lesson3_submission/验证/test_summary.json) 记录最初的 64 项。最后两条命令根据已提交的分段统计和对账摘要复核研究结果，无需下载原始行情。

[阅读与复现](lesson3_submission/00_阅读与复现.txt) 包含各市场的复核命令。[对账说明](lesson3_submission/01_成交对账说明.pdf) 和 [实验结果](lesson3_submission/02_实验结果说明.pdf) 各一页。基础作业的汇总见 [验证目录](lesson3_submission/验证/)，旧版 output/lesson3 中的抽样报告仅作历史记录。

12 月 18 日全天记录来自 REST 历史分页。12 月 19 日实时样本约 49 秒。2026 年 12 月 23、24 日（UTC）双市场共实录 7,306,918 笔，均与官方匹配。官方共 7,364,065 笔，58 处跳号共漏录 57,147 笔，覆盖率 99.224%。联网运行 `python live_day.py` 可采集并核对下一完整日。
