"""End to end through a real Kafka. Skipped unless KAFKA_BOOTSTRAP is set, e.g.

    docker compose up -d kafka-1 kafka-2 kafka-3
    KAFKA_BOOTSTRAP=localhost:9092 pytest tests/test_kafka_integration.py
"""
import json
import os
import time
import uuid

import pytest

from simulator.config import DRIVER_TOPIC, REQUEST_TOPIC, SimConfig
from simulator.runner import Runner

BOOT = os.environ.get("KAFKA_BOOTSTRAP")
pytestmark = pytest.mark.skipif(not BOOT, reason="set KAFKA_BOOTSTRAP to run against Kafka")


def test_5000_events_per_second_land_in_kafka():
    from confluent_kafka import Consumer, TopicPartition

    cfg = SimConfig(rate=5000, duration=10, bootstrap=BOOT, stats_every=1e9)
    runner = Runner(cfg, quiet=True)  # creates topics if missing

    c = Consumer({"bootstrap.servers": BOOT, "group.id": f"it-{uuid.uuid4()}",
                  "auto.offset.reset": "latest", "enable.auto.commit": False})
    c.subscribe([DRIVER_TOPIC, REQUEST_TOPIC])
    deadline = time.time() + 20
    while not c.assignment() and time.time() < deadline:
        c.poll(0.2)
    # Pin to the current end of every partition so we only count this run.
    ends = []
    for tp in c.assignment():
        lo, hi = c.get_watermark_offsets(tp, timeout=10)
        ends.append(TopicPartition(tp.topic, tp.partition, hi))
    c.assign(ends)

    summary = runner.run()
    assert summary["sink_errors"] == 0
    assert summary["measured_rate"] == pytest.approx(5000, rel=0.03)

    got, dup_ids, seen = 0, 0, set()
    deadline = time.time() + 30
    while got < summary["total"] and time.time() < deadline:
        for m in c.consume(5000, timeout=1.0):
            if m.error():
                continue
            got += 1
            eid = json.loads(m.value())["event_id"]
            dup_ids += eid in seen
            seen.add(eid)
    c.close()
    assert got == summary["total"]          # nothing lost between simulator and Kafka
    # Only the deliberate duplicates (a few have their original in the unsent warm-up window,
    # so the consumer sees them only once).
    assert 0.8 * summary["dup"] <= dup_ids <= summary["dup"]
