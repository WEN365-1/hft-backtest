# 作业三 · 完善模拟交易所

策略现在可以订阅行情、查盘口、下单和撤单。模拟交易所按订单到达时的盘口撮合，更新账户，再把成交结果发回策略。**全部 82 项测试通过**，其中基础作业 64 项，加分研究新增 18 项。

[按题目逐项查看实现与测试](LESSON3_README.md) · [成交对账说明（1 页）](lesson3_submission/01_成交对账说明.pdf) · [实验结果说明（1 页）](lesson3_submission/02_实验结果说明.pdf) · [加分研究（4 页）](lesson3_bonus/双日实录研究.pdf)

## 作业三的验收结果

| 验收问题 | 结果 | 复核材料 |
|---|---|---|
| 订单簿缺页时，策略还能收到成交吗？ | 可以。测试中第 3 毫秒缺页，第 4 毫秒收到市场成交，第 6 毫秒恢复报价。 | [行情和接口测试](tests/test_lesson3_interfaces.py) |
| 实录成交与官方日档一致吗？ | 2026 年 12 月 23、24 日（UTC），BTCUSDT 现货和 U 本位合约共录到 7,306,918 笔，所录内容全部匹配。官方共 7,364,065 笔，原始覆盖率为 99.224%。 | [逐笔对账](RECONCILIATION.md) · [58 处缺口](lesson3_submission/验证/live_gap_events.json) |
| 会提前知道成交，或重复使用盘口数量吗？ | 回报送达前，策略查到的仍是旧持仓。同一档已用完且未刷新时，第二笔市价单成交量为 0。这两项都在 17 个撮合测试中。 | [撮合测试](tests/test_matching.py) · [撮合引擎](sim_exchange/matching.py) |
| 同一策略换执行方式，结果怎样变化？ | 在 10 分钟合成行情上，新旧回测各完成 92 次往返。双边挂单改用按比例分摊撤单后，成交率从 10.70% 升到 11.37%，扣费后多亏约 0.4604 USDT。 | [实验结果与差异解释](LESSON3_RESULTS.md) |

## 加分研究

从两天实录中选取 24 个五分钟时段，每段比较 23 种设置，共 552 次模拟。行情来自实录，订单成交由模拟器计算。基准设置在 24 段中均亏损。另行补采的 57,147 笔成交单独保存，未用于这些时段的回测，原始录制的覆盖率保持不变。

- [研究设计和复核方法](lesson3_bonus/README.md) · [分段汇总](lesson3_bonus/results/study.json) · [补采来源](lesson3_bonus/results/recovery.json)
- 下载 [撤单竞争演示](lesson3_bonus/demo.html) 后用浏览器打开，比较对手的成交晚 1 毫秒时，撤单结果怎样变化。演示使用合成行情。

## 离线复核

在仓库根目录使用 Python 3.12。安装依赖后，以下测试和汇总复核无需原始行情或交易密钥。

```sh
python -m pip install -r requirements.txt
python -m pytest -q
python -m lesson3_bonus.summarize --check
python -m lesson3_bonus.recovery --check-summary
```

[基础版测试存档](lesson3_submission/验证/test_summary.json) 记录最初的 64 项测试。[实验复现步骤](lesson3_submission/00_阅读与复现.txt) 说明怎样运行策略对比。原始录制与官方行情文件留在本机。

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
