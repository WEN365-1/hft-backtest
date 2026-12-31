from collect_agg_day import collect, day_bounds, ENDPOINTS
from reconcile_trades import local_trades


def test_page_boundary_resume_and_exclusive_midnight(monkeypatch, tmp_path):
    date = '2026-10-28'
    start, end = day_bounds(date)
    calls = []
    monkeypatch.setitem(ENDPOINTS, 'spot', ('dummy', 0, 5100))
    def row(i, t):
        return dict(a=i, p='101.1', q='0.5', T=t, m=True, f=i, l=i)
    class Page:
        headers = {}
        def raise_for_status(self):
            pass
        def json(self):
            if len(calls) == 1:
                return [row(10, start), row(11, start)]
            if len(calls) == 2:
                return [row(12, start), row(13, end)]
            return [row(13, end)]
    class Session:
        def get(self, url, params, timeout):
            calls.append(params)
            return Page()
    assert collect(Session(), 'spot', date, tmp_path) == 3
    assert calls[1]['fromId'] == 12
    assert collect(Session(), 'spot', date, tmp_path) == 0
    assert calls[2]['fromId'] == 13
    assert [r['a'] for r in sorted(local_trades(tmp_path, 'spot', 'BTCUSDT'), key=lambda r:r['a'])] == [10, 11, 12]
