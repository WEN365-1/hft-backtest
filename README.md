# 作业三 · 完善模拟交易所

在作业二的行情回放上，我让策略能查盘口、下单、撤单，并在成交后收到回报。模拟交易所负责撮合、计算手续费和更新持仓。**64 项测试全部通过，其中 17 项专门验证撮合。**

[按原题查看代码和测试](LESSON3_README.md) · [成交对账说明（1 页）](lesson3_submission/01_成交对账说明.pdf) · [实验结果说明（1 页）](lesson3_submission/02_实验结果说明.pdf)

## 按题目顺序看实现

| 原题 | 实现与例子 | 代码与证据 |
|---|---|---|
| 一、缺页期间照常推送成交 | 第 3 毫秒发现订单簿缺页，先暂停报价。第 4 毫秒收到的市场成交仍发给策略，第 6 毫秒新快照恢复报价。 | [行情推送](sim_exchange/exchange.py) · [缺页测试](tests/test_lesson3_interfaces.py#L49-L65) |
| 二、成交编号与对账 | 2026 年 12 月 23、24 日（UTC）录到 7,306,918 笔现货和 U 本位合约聚合成交，所录内容全部匹配。官方共 7,364,065 笔，漏录 57,147 笔，覆盖率为 99.224%。 | [对账方法](RECONCILIATION.md) · [58 处缺口](lesson3_submission/验证/live_gap_events.json) |
| 三、接口补全 | 交易所调用 `on_book(event, exchange)` 把报价交给策略。策略通过 `exchange` 查盘口和下单，还能按订单号撤单。 | [策略示例](sim_exchange/strategies.py) · [回调示例](tests/test_lesson3_interfaces.py#L116-L139) |
| 四、撮合 | 订单在第 10 毫秒成交，第 15 毫秒才收到回报。第 14 毫秒策略主动查持仓，看到的仍是 0。 | [撮合引擎](sim_exchange/matching.py) · [账户](sim_exchange/account.py) · [延迟测试](tests/test_matching.py#L239-L265) |

## 验收实验

两项实验使用同一批 10 分钟合成行情。上面的双市场实录用于成交对账。

- **旧策略迁移**　新旧回测各完成 92 次往返。第一张订单在第 750 毫秒到达，新模拟交易所当时就撮合，旧程序等到第 800 毫秒收到下一条行情才处理。
- **双边挂单**　撤单从队尾先撤改为按比例分摊后，成交率从 10.70% 升到 11.37%。新增手续费超过了新增毛利，最终多亏约 0.4604 USDT。

[实验结果与差异解释](LESSON3_RESULTS.md) · [实验记录](lesson3_submission/验证/experiment_results.json) · [测试记录](lesson3_submission/验证/test_summary.json)

## 离线复现

在仓库根目录使用 Python 3.12。安装依赖后，以下测试和合成实验无需原始行情或交易密钥。

```sh
python -m pip install -r requirements.txt
python -m pytest -q
python run_lesson3_experiments.py --minutes 10
```

[阅读与复现](lesson3_submission/00_阅读与复现.txt) 提供各项复核步骤。按题目要求，原始行情和官方日档保留在本机。

---

# 作业二 · 模拟交易所与成交模拟（历史记录）

以下内容记录作业二交付时的行情系统与验证范围。[查看当时的完整版本](https://github.com/WEN365-1/hft-backtest/tree/44cd06c411101c93d618a272d2740c2eae30cfff)

**作业二当时通过 33 项测试**，双市场数据跨度为 24.00173 小时，1,457 次同编号有效比较全部一致。

## 一 模拟交易所 行情部分

### 概念理解

我把这部分理解为一条可以重复使用的数据链路：**采集 → 存储 → 回放 → 维护订单簿 → 推送给策略**。

| 概念 | 我的理解 |
|---|---|
| 订单簿 | 按价格汇总当前未成交的买卖数量，买价从高到低、卖价从低到高排列。 |
| 快照与增量 | 快照提供一个起点；增量只报告变化价位，数量是更新后的总量。 |
| 回放 | 按本地收到消息的顺序重播，使策略只能使用当前及之前的信息。 |
| 订阅推送 | 策略登记需要的数据，由模拟交易所调用订单簿、成交和状态回调。 |

### 我实现的代码

| 作业要求 | 对应代码 | 实现内容 |
|---|---|---|
| 采集 | [record_market.py](record_market.py)、[live_source.py](sim_exchange/live_source.py) | 现货与U本位行情、三个时间字段、分钟快照、gap记录和自动重连。 |
| 存储 | [storage.py](sim_exchange/storage.py) | Parquet按市场、交易对、日期、小时分区，批次追加，不覆盖旧数据。 |
| 回放 | [sources.py](sim_exchange/sources.py) | 指定时间段、分批读取、多文件归并，支持播放速度控制。 |
| 订单簿与推送 | [orderbook.py](sim_exchange/orderbook.py)、[exchange.py](sim_exchange/exchange.py) | 区分两市场同步规则；缺页暂停与恢复；多策略订阅、数据和异常隔离。 |
| 示例策略 | [strategies.py](sim_exchange/strategies.py) | 计算中间价、价差和过去1秒主动买卖量差，按市场和交易对分别维护。 |
| 接口预留 | [interfaces.py](sim_exchange/interfaces.py) | 按本次范围预留订单、风控、回报和账户数据结构。 |

作业二完成了行情部分，作业三在此基础上实现了下单和撮合。行情测试见[tests/test_sim_exchange.py](tests/test_sim_exchange.py)。

## 二 系统结构图

[查看系统结构图](docs/system_architecture.svg)

我补全了行情采集、存储、模拟交易所、订单簿、策略、风控、订单管理、账户和监控的关系，标明箭头传递的数据，以及回测与实盘共用、替换和后续实现的部分。

## 三 高频回测成交模拟学习笔记

[查看成交模拟笔记与撮合伪代码](LESSON2_NOTES.md)

我按照作业中的三个问题整理了笔记：

1. 市价单和限价单分别如何判断成交。
2. 只有L2数据时如何估计排队位置，不同撤单假设有什么区别。
3. 行情延迟、下单进入延迟和响应延迟对结果有什么影响。

最后附上我对下一步撮合模块的设计：订单到达、主动成交、被动排队、部分成交、撤单和成交回报的处理顺序。

## 四 结果与验证

| 验证项 | 最终结果 | 对应证据 |
|---|---|---|
| 关键逻辑测试 | **33项通过** | [测试输出](output/lesson2/submission_test_results.txt) |
| 双市场录制 | 六个必需频道覆盖均至少23.99小时，总跨度24.00173小时 | [完整验证报告](output/lesson2/real_24h_validation.json) |
| 订单簿核验 | **1457次同编号有效比较全部一致**，比较范围见备注1 | [最终验收摘要](output/lesson2/final_acceptance.json) |
| 双策略一致性 | 真实60秒片段中，两策略各3624次回调、121条样本，内容全部一致 | [双策略验证](output/lesson2/submission_two_strategies.json) |
| 现货实时演示 | 最终同步，gap=0，回调异常=0 | [实网结果](output/lesson2/submission_spot_vision_live.json) |
| 自动恢复 | 主动关闭一条真实WS连接后，记录gap、重连取快照并恢复同步 | [断连恢复结果](output/lesson2/submission_spot_controlled_disconnect.json) |

运行与复算方法见[使用说明](LESSON2_README.md)，现场演示命令见[实时演示说明](docs/LIVE_DEMO.md)。

## 备注

1. 订单簿结果只统计同编号有效比较：现货1426次、U本位31次；另1393张快照被跨过编号、2张待比较，不计分母。它不是全时刻订单簿准确率。
2. 作业二的 U 本位成交使用逐笔 trade。当时本机 U 本位 REST 返回 451，完整实网演示只覆盖现货。作业三使用 aggTrade 完成了双市场两日录制与[逐笔对账](RECONCILIATION.md)。
3. 已验证的是采集连接异常恢复与主动关闭WS后的恢复，没有执行人工整机断网实验。详细时间线见[网络恢复证据](docs/NETWORK_RECOVERY_TIMELINE.md)。
4. 原始行情按作业要求不提交。修复前基线1,455/1,457≈99.86%保存在baseline_20261103；版本变更和完整复核记录留在PR，不作为正文内容。

其他资料：[详细复核记录](SUBMISSION_REVIEW.md)；[第一课项目说明](docs/LESSON1_README.md)。
