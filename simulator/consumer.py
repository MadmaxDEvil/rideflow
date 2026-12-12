"""Console consumer: reads both topics and reports what actually arrived in Kafka.

    python -m simulator.consumer                 # live stats every 5 s
    python -m simulator.consumer --print 5       # also print 5 sample events per interval
    python -m simulator.consumer --duration 60   # exit after 60 s with a JSON summary

Per interval it shows events/s per topic, how many events were late (timestamp more
than --late-threshold seconds older than arrival), how many were duplicates (event_id
seen before), how many were out of order per key (older timestamp than the previous
event for that driver), and how many ride requests came from the surge venue zone.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections import OrderedDict
from datetime import datetime

from .config import DRIVER_TOPIC, REQUEST_TOPIC


def parse_ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


class SeenSet:
    """Bounded LRU set of event ids (enough to catch duplicates a few seconds apart)."""

    def __init__(self, cap: int = 2_000_000):
        self.cap = cap
        self.d: OrderedDict[str, None] = OrderedDict()

    def add(self, k: str) -> bool:
        """Returns True if k was already present."""
        if k in self.d:
            return True
        self.d[k] = None
        if len(self.d) > self.cap:
            self.d.popitem(last=False)
        return False


class StreamStats:
    def __init__(self, late_threshold: float = 3.0, venue_zones: frozenset[str] = frozenset()):
        self.late_threshold = late_threshold
        self.venue_zones = venue_zones
        self.seen = SeenSet()
        self.last_ts: dict[str, float] = {}
        self.reset()
        self.totals = {"count": 0, DRIVER_TOPIC: 0, REQUEST_TOPIC: 0, "late": 0, "dup": 0,
                       "out_of_order": 0, "venue_requests": 0}

    def reset(self):
        self.win = {"count": 0, DRIVER_TOPIC: 0, REQUEST_TOPIC: 0, "late": 0, "dup": 0,
                    "out_of_order": 0, "venue_requests": 0, "max_delay": 0.0}

    def observe(self, topic: str, ev: dict, arrival: float):
        w = self.win
        w["count"] += 1
        w[topic] = w.get(topic, 0) + 1
        ts = parse_ts(ev["timestamp"])
        delay = arrival - ts
        w["max_delay"] = max(w["max_delay"], delay)
        if delay > self.late_threshold:
            w["late"] += 1
        if self.seen.add(ev["event_id"]):
            w["dup"] += 1
        key = ev.get("driver_id") or ev.get("request_id")
        prev = self.last_ts.get(key)
        if prev is not None and ts < prev:
            w["out_of_order"] += 1
        else:
            self.last_ts[key] = ts
        if topic == REQUEST_TOPIC and self.venue_zones:
            from .geo import zone_of
            if zone_of(ev["pickup_lat"], ev["pickup_lon"]) in self.venue_zones:
                w["venue_requests"] += 1

    def roll(self):
        w = self.win
        for k in self.totals:
            self.totals[k] += w.get(k, 0)
        self.reset()
        return w


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m simulator.consumer")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topics", default=f"{DRIVER_TOPIC},{REQUEST_TOPIC}")
    p.add_argument("--group", default=f"rideflow-console-{int(time.time())}")
    p.add_argument("--from-beginning", action="store_true")
    p.add_argument("--every", type=float, default=5.0, help="seconds between stat lines")
    p.add_argument("--print", type=int, default=0, dest="n_print", help="sample events to print per interval")
    p.add_argument("--late-threshold", type=float, default=3.0)
    p.add_argument("--venue", default="msg", help="surge venue to count requests for")
    p.add_argument("--duration", type=float, default=None)
    a = p.parse_args(argv)

    from confluent_kafka import Consumer

    from . import geo

    c = Consumer({
        "bootstrap.servers": a.bootstrap,
        "group.id": a.group,
        "auto.offset.reset": "earliest" if a.from_beginning else "latest",
        "enable.auto.commit": True,
    })
    c.subscribe(a.topics.split(","))
    stats = StreamStats(a.late_threshold, geo.venue_zones(geo.VENUES[a.venue]))
    start = last = time.time()
    printed = 0
    print(f"[consumer] reading {a.topics} from {a.bootstrap}", file=sys.stderr)
    try:
        while True:
            msgs = c.consume(num_messages=5000, timeout=0.5)
            now = time.time()
            for m in msgs:
                if m.error():
                    continue
                ev = json.loads(m.value())
                stats.observe(m.topic(), ev, now)
                if printed < a.n_print:
                    print(f"{m.topic():16s} {m.value().decode()}")
                    printed += 1
            if now - last >= a.every:
                w = stats.roll()
                dt = now - last
                last, printed = now, 0
                print(
                    f"[consumer] {w['count'] / dt:7.0f} ev/s  "
                    f"driver_location={w[DRIVER_TOPIC] / dt:6.0f}/s  ride_request={w[REQUEST_TOPIC] / dt:5.0f}/s  "
                    f"late={w['late'] / max(1, w['count']):.1%}  dup={w['dup'] / max(1, w['count']):.1%}  "
                    f"out_of_order={w['out_of_order']}  venue_requests={w['venue_requests']}  "
                    f"max_delay={w['max_delay']:.1f}s",
                    flush=True,
                )
            if a.duration and now - start >= a.duration:
                break
    except KeyboardInterrupt:
        pass
    finally:
        stats.roll()
        c.close()
        el = time.time() - start
        t = stats.totals
        print(json.dumps({**t, "seconds": round(el, 1), "avg_rate": round(t["count"] / el, 1)}))


if __name__ == "__main__":
    main()
