"""The console consumer's stats correctly flag late, duplicate and out-of-order events."""
from simulator.config import DRIVER_TOPIC
from simulator.consumer import StreamStats
from simulator.core import iso_ts


def ev(eid, driver, t):
    return {"event_id": eid, "driver_id": driver, "timestamp": iso_ts(t)}


def test_stream_stats():
    s = StreamStats(late_threshold=3.0)
    now = 1_765_000_100.0
    s.observe(DRIVER_TOPIC, ev("a", "d1", now - 0.2), now)
    s.observe(DRIVER_TOPIC, ev("b", "d1", now - 0.1), now)
    s.observe(DRIVER_TOPIC, ev("b", "d1", now - 0.1), now)   # duplicate
    s.observe(DRIVER_TOPIC, ev("c", "d1", now - 20), now)    # late + out of order
    w = s.roll()
    assert (w["count"], w["dup"], w["late"], w["out_of_order"]) == (4, 1, 1, 1)
    assert s.totals["count"] == 4
