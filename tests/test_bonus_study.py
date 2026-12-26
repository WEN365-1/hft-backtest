"""Hand-check the economic sign, time boundaries and aggregation of the study."""
import pytest

from lesson3_bonus.study import markouts
from lesson3_bonus.timing import timing
from lesson3_bonus.summarize import labels, aggregate


def fill(ts, side, price=100, qty=1):
    return dict(exchange_ts_ms=ts, report_ts_ms=ts+500, side=side, price=price,
                quantity=qty, fee=0.01, is_maker=True)


def test_trade_direction_execution_edge_and_fee_are_separate():
    trades = [fill(1000,'BUY',99), fill(1000,'SELL',101,2)]
    marks = markouts(trades, [1000,1099,1100], [100,120,98])
    buy, sell = marks['100_BUY'], marks['100_SELL']
    assert (buy['move'],buy['edge'],buy['adverse']) == (-2,1,1)
    assert (sell['move'],sell['edge'],sell['adverse']) == (4,2,0)
    total = labels([{'markouts':marks}],100,'all')
    assert total['move_bp'] == pytest.approx(2/300*10000)
    assert total['net_bp'] == pytest.approx((2+3-0.02)/300*10000)
    assert marks['1000_all']['n'] == 0


def test_skip_stale_quotes_and_never_bridge_a_missing_target():
    fills = [fill(300,'BUY'),fill(990,'BUY'),fill(1900,'BUY'),fill(2600,'BUY')]
    times = [0,950,1300,1900,2251,2600]
    prices = [100,100,101,101,103,102]
    # 300 has stale input, 990 has +210ms lag, 1900 has +251ms lag, 2600 is censored.
    assert markouts(fills,times,prices)['100_all']['n'] == 1
    result = timing(fills,times,prices)['100']
    assert result['strict_n']==0 and result['hist']=={310:1}


def test_amount_weighted_ratios_and_window_pairing():
    common = dict(orders=10,canceled=0,fees=0,gross=0,taker=0,drawdown=0,peak_abs=0,
                  risk=None,fills=1)
    a=dict(common,utc='2026-12-23T00:15Z',quoted=10,filled=1,net=-2,notional=100)
    b=dict(common,utc='2026-12-24T00:15Z',quoted=100,filled=20,net=1,notional=2000)
    out=aggregate([a,b], {b['utc']:dict(net=2),a['utc']:dict(net=-4)})
    assert out['fill_pct']==pytest.approx(100*21/110)
    assert out['per_10k']==pytest.approx(-10000/2100)
    assert out['net_wins']==1 and out['net_ties']==0
