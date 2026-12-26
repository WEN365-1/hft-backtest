"""离线撮合器驱动真实回调，覆盖限仓、延迟、撤单竞争和异常行情恢复。"""
import pytest

from lesson3_bonus.controls import LognormalLatency, RiskManagedQuote
from sim_exchange import SimExchange


def event(kind, ts, **attrs):
    return dict(market='usdm', symbol='BTCUSDT', event_type=kind, recv_ts_ms=ts, **attrs)


def snapshot(ts=0):
    return event('snapshot', ts, last_update_id=100, bids=[[100, 1]], asks=[[100.1, 1]])


def update(ts, uid, bids=(), asks=()):
    return event('depth', ts, U=uid-1, u=uid, pu=uid-1, bids=bids, asks=asks)


def sell(ts, qty):
    return event('trade', ts, trade_ts_ms=ts, p=99.99, m=True, q=qty)


def run(rows, strategy, order=1, cancel=1, report=0):
    class Source:
        def events(self):
            yield from rows

    ex = SimExchange(Source(), initial_cash=strategy.initial_cash,
                     order_latency_ms=order, cancel_latency_ms=cancel, report_latency_ms=report)
    ex.subscribe(strategy, ['usdm.BTCUSDT.' + k for k in ('book', 'status', 'order', 'fill')])
    assert ex.run().callback_errors == 0
    return ex


def test_random_delay_is_seeded_bounded_and_drives_order_arrival():
    def draws(seed):
        model = LognormalLatency(50, sigma=0.8, seed=seed, cap_ms=90)
        return [model.sample() for _ in range(500)]

    a = draws(7)
    assert a == draws(7) and a != draws(8)
    assert min(a) >= 0 and max(a) == 90 and len(set(a)) > 30
    q = RiskManagedQuote()
    ex = run([snapshot()], q, order=LognormalLatency(50, 0.8, 7, 90))
    assert [o['arrival_ts_ms'] for o in ex.open_orders()] == a[:2]


def test_delayed_cancel_cannot_free_limit_before_ack_or_hide_partial_fill():
    q = RiskManagedQuote(max_position=0.001)
    # 买价变动导致申请撤单。撤单到达前旧单部分成交，回报前不得补挂买单。
    rows = [snapshot(), update(5, 101, bids=[[100.01, 2]]), sell(6, 0.0006),
            update(9, 102), update(17, 103), update(30, 104)]
    ex = run(rows, q, cancel=10, report=5)
    assert q.orders_placed == 2
    assert ex.order('usdm-1')['status'] == 'CANCELED'
    assert q.position == pytest.approx(0.0006)
    assert q.risk_stats()['position_blocks'] > 0
    assert q.risk_stats()['peak_abs_exposure'] == pytest.approx(0.001)


def test_full_position_allows_reducing_side_but_never_adds_to_long():
    q = RiskManagedQuote(max_position=0.001)
    ex = run([snapshot(), sell(5, 0.001), update(6, 101), sell(7, 1.0)], q)
    assert q.position == pytest.approx(0.001)
    assert [o['side'] for o in ex.open_orders()] == ['SELL']
    assert q.risk_stats()['peak_abs_position'] == pytest.approx(0.001)


def test_loss_from_price_move_cancels_other_side_and_halts_permanently():
    q = RiskManagedQuote(max_loss=0.005, initial_cash=500)
    ex = run([snapshot(), sell(2, 0.001),
              update(10, 101, bids=[[100, 0], [90, 1]], asks=[[100.1, 0], [90.1, 1]]),
              update(20, 102, bids=[[90, 0], [100, 1]], asks=[[90.1, 0], [100.1, 1]])], q)
    state = q.risk_stats()
    assert state['halted'] and state['loss_stops'] == 1
    assert state['stop_pnl'] == pytest.approx(-0.00995 - 0.00002)
    assert state['risk_cancels'] == 1 and ex.open_orders() == []
    assert q.orders_placed == 2 and q.position == pytest.approx(0.001)


def test_fees_trigger_loss_only_when_fill_is_reported():
    q = RiskManagedQuote(max_loss=0.00001)
    # 买入后中间价仅比买价高 0.005，毛浮盈 0.000005 小于手续费 0.00002。
    row = snapshot()
    row['asks'] = [[100.01, 1]]
    ex = run([row, sell(3, 0.001), update(5, 101)], q, report=7)
    assert q.risk_stats()['stop_pnl'] == pytest.approx(-0.000015)
    # 买单在 3 ms 成交，10 ms 到达策略，撤单在 11 ms 生效。
    assert ex.order('usdm-2')['exchange_ts_ms'] == 11
    assert not ex.open_orders()


def test_disconnect_cancels_quotes_and_requires_fresh_snapshot():
    q = RiskManagedQuote()
    ex = run([snapshot(), event('gap', 3), sell(8, 2), snapshot(20)], q)
    assert q.risk_stats()['gap_pauses'] == q.risk_stats()['resumes'] == 1
    assert q.risk_stats()['risk_cancels'] == 2
    assert not q.fills
    assert [o['arrival_ts_ms'] for o in ex.open_orders()] == [21, 21]


@pytest.mark.parametrize('abnormal_ask', [[], [[105, 1]], [[100, 1]], [[99.99, 1]]])
def test_empty_wide_locked_or_crossed_book_disables_new_orders(abnormal_ask):
    q = RiskManagedQuote()
    row = snapshot()
    row['asks'] = abnormal_ask
    ex = run([row, update(10, 101, asks=[[p, 0] for p, _ in abnormal_ask] + [[100.1, 2]])], q)
    assert q.risk_stats()['book_pauses'] == q.risk_stats()['resumes'] == 1
    assert [o['arrival_ts_ms'] for o in ex.open_orders()] == [11, 11]


def test_close_cancels_once_and_does_not_requote():
    class ClosingQuote(RiskManagedQuote):
        def on_book(self, event, exchange):
            if event['recv_ts_ms'] >= 5:
                self.stop_quoting(exchange)
            super().on_book(event, exchange)

    q = ClosingQuote()
    ex = run([snapshot(), update(5, 101), update(20, 102)], q)
    assert q.orders_placed == 2 and not ex.open_orders()
    assert q.risk_stats()['risk_cancels'] == 0
