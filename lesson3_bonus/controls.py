"""离线回放用的延迟与风控。一个新账户只运行一个下单策略。

示例（source 为回放源）：
    ex = SimExchange(source, order_latency_ms=LognormalLatency(50, seed=41),
                     cancel_latency_ms=LognormalLatency(50, seed=42),
                     report_latency_ms=LognormalLatency(10, seed=43))
    q = RiskManagedQuote(max_loss=5.0)
    ex.subscribe(q, ['usdm.BTCUSDT.' + s for s in ('book','fill','order','status')])
    ex.run()
    print(q.risk_stats())
"""
from __future__ import annotations

import math
import random

from sim_exchange.interfaces import OrderRequest
from sim_exchange.strategies import QuoteBothSidesStrategy


class LognormalLatency:
    """有上限的右偏延迟情景。每次调用独立抽样，参数未经真实订单校准。

    median_ms 是截顶、取整前的中位数，sigma 是自然对数的标准差。
    延迟单位为毫秒。不同通道请用独立实例及不同种子。
    """

    def __init__(self, median_ms=50, sigma=0.5, seed=42, cap_ms=500):
        if not math.isfinite(median_ms) or median_ms <= 0:
            raise ValueError("median_ms 必须为有限正数，固定零延迟请传 0 给交易所")
        if not math.isfinite(sigma) or sigma < 0:
            raise ValueError("sigma 必须是有限非负数")
        if type(cap_ms) is not int or cap_ms < 1:
            raise ValueError("cap_ms 必须是正整数")
        self._mu = math.log(median_ms)
        self._sigma = sigma
        self._cap = cap_ms
        self._log_cap = math.log(cap_ms)
        self._rng = random.Random(seed)

    def sample(self) -> int:
        draw = self._rng.gauss(self._mu, self._sigma)
        return self._cap if draw >= self._log_cap else round(math.exp(draw))


class RiskManagedQuote(QuoteBothSidesStrategy):
    """单账户、单品种双边挂单。仅根据已经送达的回报管理风险。

    同方向的委托从发出到终态回报一直占用额度，买卖风险分别计算。
    账户相对起始权益亏损达到 max_loss 时，本轮永久停报并请求撤单。
    不主动平仓，未送达的成交和余仓价格变动仍可使损失超过阈值。
    异常价差、空边、锁盘、交叉盘及失同步暂停报价，正常后可恢复。
    """

    def __init__(self, market='usdm', symbol='BTCUSDT', qty=0.001,
                 max_position=0.01, max_loss=5.0, max_spread_bps=20.0,
                 initial_cash=100_000.0):
        for name, value in [('qty', qty), ('max_position', max_position),
                            ('max_loss', max_loss), ('max_spread_bps', max_spread_bps)]:
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} 必须为有限正数")
        if not math.isfinite(initial_cash):
            raise ValueError("初始资金必须有限")
        super().__init__(market, symbol, qty, max_position)
        self.max_loss = max_loss
        self.max_spread_bps = max_spread_bps
        self.initial_cash = initial_cash
        self.halted = False
        self._closing = False
        self._pause = None
        self._waiting_ready = False
        self._canceling = set()
        self._counts = dict(loss_stops=0, gap_pauses=0, book_pauses=0, resumes=0,
                            risk_cancels=0, position_blocks=0, peak_abs_position=0.0,
                            peak_abs_exposure=0.0, stop_pnl=None)

    def risk_stats(self):
        return dict(self._counts, halted=self.halted, paused=self._pause is not None)

    def _cancel(self, exchange, oid, risk=False):
        if oid not in self._canceling and exchange.cancel_order(oid):
            self._canceling.add(oid)
            if risk:
                self._counts['risk_cancels'] += 1

    def _cancel_all(self, exchange, risk=True):
        for oid, _ in self.active.values():
            self._cancel(exchange, oid, risk)

    def stop_quoting(self, exchange):
        """收盘阶段只撤单，继续接收回报和检查损失。"""
        self._closing = True
        self._cancel_all(exchange, risk=False)

    def _suspend(self, exchange, cause):
        if self._pause != cause:
            self._counts[cause + '_pauses'] += 1
        self._pause = cause
        self._cancel_all(exchange)

    def on_status(self, event, exchange):
        if (event['market'], event['symbol']) != (self.market, self.symbol):
            return
        if event['state'] == 'gap':
            self._waiting_ready = True
            self._suspend(exchange, 'gap')
        elif event['state'] == 'ready':
            self._waiting_ready = False  # 等待第一张有效盘口后再恢复

    def _valid(self, book):
        if not book.get('synced') or not book['bids'] or not book['asks']:
            return False
        bid, bqty = book['bids'][0]
        ask, aqty = book['asks'][0]
        if not all(math.isfinite(x) and x > 0 for x in (bid, bqty, ask, aqty)):
            return False
        return 0 < (ask - bid) * 20_000 / (ask + bid) <= self.max_spread_bps

    def _check_loss(self, exchange):
        if self.halted or self._pause is not None:
            return
        pnl = exchange.account()['equity'] - self.initial_cash
        if not math.isfinite(pnl) or pnl <= -self.max_loss:
            self.halted = True
            self._counts['stop_pnl'] = pnl if math.isfinite(pnl) else None
            self._counts['loss_stops'] += 1
            self._cancel_all(exchange)

    def on_fill(self, event, exchange):
        if (event['market'], event['symbol']) != (self.market, self.symbol):
            return
        super().on_fill(event, exchange)
        self._counts['peak_abs_position'] = max(self._counts['peak_abs_position'],
                                                abs(self.position))
        self._check_loss(exchange)

    def on_order(self, event, exchange):
        if (event['market'], event['symbol']) != (self.market, self.symbol):
            return
        super().on_order(event, exchange)
        if event['status'] in {'CANCELED', 'FILLED', 'REJECTED'}:
            self._canceling.discard(event['order_id'])

    def on_book(self, event, exchange):
        if (event['market'], event['symbol']) != (self.market, self.symbol):
            return
        book = event['book']
        if self._waiting_ready:
            return
        if not self._valid(book):
            self._suspend(exchange, 'book')
            return
        if self._pause:
            self._pause = None
            if not self.halted and not self._closing:
                self._counts['resumes'] += 1
        self._check_loss(exchange)
        if self.halted or self._closing:
            return
        for side, price, sign in [('BUY', book['bids'][0][0], 1),
                                  ('SELL', book['asks'][0][0], -1)]:
            # 每侧至多一笔在途或挂单。撤单回报到达前，不重用这一侧的额度。
            if side in self.active:
                oid, old_price = self.active[side]
                if price != old_price:
                    self._cancel(exchange, oid)
                continue
            # 只假设本侧全部成交，不能借用对侧尚未成交的额度。
            potential = self.position + sign * self.qty
            if abs(potential) > self.max_position + 1e-12:
                self._counts['position_blocks'] += 1
                continue
            req = OrderRequest(self.market, self.symbol, side, 'LIMIT', self.qty,
                               price, f'q-{self.orders_placed}')
            self.active[side] = (exchange.place_order(req), price)
            self._counts['peak_abs_exposure'] = max(self._counts['peak_abs_exposure'],
                                                    abs(potential))
            self.orders_placed += 1
            self.quoted_qty += self.qty
