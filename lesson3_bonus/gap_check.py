"""Replay a recorded disconnection separately from the matched clean windows."""
from datetime import datetime, timezone
from pathlib import Path
import json

from sim_exchange.exchange import SimExchange
from sim_exchange.sources import ParquetReplaySource
from .controls import RiskManagedQuote
from .study import TOPICS, HERE

DAY = '2026-12-23'
START = int(datetime.fromisoformat(DAY+'T02:00:30+00:00').timestamp()*1000)


class Recorder(RiskManagedQuote):
    def __init__(self):
        super().__init__(max_loss=100.0)
        self.trace = []
        self.waiting = False

    def record(self, tag, exchange):
        self.trace.append(dict(event=tag,
            utc=datetime.fromtimestamp(exchange._engine.now/1000, timezone.utc).isoformat(),
            submitted=self.orders_placed, active=len(self.active),
            risk_cancels=self.risk_stats()['risk_cancels']))

    def on_status(self, event, exchange):
        if event['state']=='gap':
            self.record('gap',exchange)
            self.waiting=True
        super().on_status(event, exchange)
        if event['state']=='ready':
            self.record('ready',exchange)

    def on_book(self, event, exchange):
        ts=event['recv_ts_ms']
        if ts < START:
            return
        if ts>=START+178000:
            self.stop_quoting(exchange)
        super().on_book(event,exchange)
        if self.waiting and not self.risk_stats()['paused']:
            self.record('resumed_on_valid_book',exchange)
            self.waiting=False


def main():
    source=ParquetReplaySource(Path('data/live_day')/DAY/'raw',START-90000,
                               START+179999,markets={'usdm'})
    ex=SimExchange(source,order_latency_ms=50,cancel_latency_ms=50,report_latency_ms=10)
    q=Recorder()
    ex.subscribe(q,TOPICS)
    st=ex.run()
    counts=q.risk_stats()
    if st.callback_errors or not st.gaps or not counts['resumes'] or counts['halted'] or q.waiting:
        raise ValueError('Expected a live gap, a valid recovery, and no loss stop.')
    first=next(r for r in q.trace if r['event']=='gap')
    ready=next(r for r in q.trace if r['event']=='ready')
    if not (0<first['submitted']==ready['submitted']<q.orders_placed):
        raise ValueError('Unexpected order count during gap or no post-gap activity')
    data=dict(start_utc='2026-12-23T02:00:30Z',seconds=180,loss_threshold=100,
              gaps=st.gaps,callbacks_failed=st.callback_errors,final_orders=q.orders_placed,
              trace=q.trace,controls=counts)
    (HERE/'results/gap_check.json').write_text(json.dumps(data,indent=2)+'\n',encoding='utf8')
    print(data)


if __name__=='__main__':
    main()
