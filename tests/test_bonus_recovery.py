from zipfile import ZipFile

import pyarrow as pa
import pytest

from lesson3_bonus.recovery import (
    History, build_patch, cross_check, day_bounds, normalized, verify_union,
)


def trade(i):
    return dict(a=i, p="101.50", q="0.2", f=2*i, l=2*i+1,
                m=False, T=day_bounds("2026-12-23")[0]+i, download_ms=99)


def test_recovery_is_separate_and_cached_rest_is_distinct_from_archive():
    daily = normalized(pa.Table.from_pylist([trade(i) for i in range(4)]))
    live = daily.take([0, 3])
    patch, intervals = build_patch(daily, [(1, 2, [trade(1)], "REST_-4166")])
    assert patch["source"].to_pylist() == ["REST", "daily_archive"]
    assert patch["download_ms"].to_pylist() == [99, None]
    assert intervals[0]["rest"] == intervals[0]["daily_archive"] == 1
    assert verify_union(live, patch, daily) == 4
    assert live["a"].to_pylist() == [0, 3]
    with pytest.raises(ValueError, match="重复"):
        verify_union(daily, patch, daily)


def test_conflicting_rest_data_is_not_replaced_by_archive():
    daily = normalized(pa.Table.from_pylist([trade(9)]))
    with pytest.raises(ValueError, match="字段不一致"):
        build_patch(daily, [(9, 9, [dict(trade(9), q="0.3")], "ok")])


def test_pagination_stops_at_last_id_and_cache_substitutes_for_network(tmp_path):
    class Client:
        calls = []

        def get(self, url, params, timeout):
            start = params["fromId"]
            self.calls.append((start, params["limit"]))

            class Response:
                headers = {}
                status_code = 200

                def raise_for_status(self):
                    pass

                def json(self):
                    return [trade(i) for i in range(start, start+params["limit"])]

            return Response()

    client = Client()
    args = ("spot", "2026-12-23", 201, 1201)
    rows, status = History(client, root=tmp_path).fetch(*args)
    assert client.calls == [(201, 1000), (1201, 1)]
    assert status == "ok" and [r["a"] for r in rows] == list(range(201, 1202))
    assert History(None, root=tmp_path, offline=True).fetch(*args) == (rows, status)


def test_missing_constituent_is_reported_even_when_aggregate_exists(tmp_path):
    daily = normalized(pa.Table.from_pylist([trade(1), trade(2)]))
    patch, _ = build_patch(daily, [(1, 2, [], "REST_-4166")])
    archive = tmp_path / "raw.zip"
    with ZipFile(archive, "w") as z:
        z.writestr("raw.csv", "id,price,qty,is_buyer_maker\n"
                   "2,101.5,0.15,false\n3,101.5,0.05,false\n5,101.5,0.2,false\n")
    report = cross_check(archive, patch)
    assert report["agg_intervals"] == {"matched": 1, "missing_raw_id": 1}
    assert report["unresolved"][0]["absent_ids"] == [4]
    assert report["raw_rows_in_matched_intervals"] == 2
