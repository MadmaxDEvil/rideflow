"""Where events go: Kafka (default), stdout, a JSONL file, or nowhere (benchmarks/tests)."""
from __future__ import annotations

import sys
import time

from .config import DRIVER_TOPIC, REQUEST_TOPIC, SimConfig


class Sink:
    def send(self, topic: str, key: str, value: bytes) -> None: ...
    def poll(self) -> None: ...
    def close(self) -> None: ...
    errors = 0


class NullSink(Sink):
    def __init__(self):
        self.count = 0

    def send(self, topic, key, value):
        self.count += 1


class MemorySink(Sink):
    def __init__(self):
        self.messages: list[tuple[str, str, bytes]] = []

    def send(self, topic, key, value):
        self.messages.append((topic, key, value))


class StdoutSink(Sink):
    def send(self, topic, key, value):
        sys.stdout.write(f"{topic}\t{value.decode()}\n")


class FileSink(Sink):
    def __init__(self, path: str):
        self.f = open(path, "w", buffering=1 << 20)

    def send(self, topic, key, value):
        self.f.write('{"topic":"%s","event":%s}\n' % (topic, value.decode()))

    def close(self):
        self.f.close()


class KafkaSink(Sink):
    def __init__(self, cfg: SimConfig):
        from confluent_kafka import Producer

        self.errors = 0
        self.producer = Producer({
            "bootstrap.servers": cfg.bootstrap,
            "client.id": "rideflow-simulator",
            "acks": "all",                 # survive a broker loss (topics use RF=3, min ISR 2)
            "enable.idempotence": True,    # no broker-side dupes from retries; our dupes are deliberate
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.size": 256 * 1024,
            "queue.buffering.max.messages": 500_000,
        })
        if cfg.create_topics:
            ensure_topics(cfg)

    def _on_delivery(self, err, msg):
        if err is not None:
            self.errors += 1

    def send(self, topic, key, value):
        while True:
            try:
                self.producer.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
                return
            except BufferError:  # local queue full: let librdkafka drain
                self.producer.poll(0.05)

    def poll(self):
        self.producer.poll(0)

    def close(self):
        self.producer.flush(30)


def ensure_topics(cfg: SimConfig, timeout: float = 30.0) -> None:
    """Create driver_location and ride_request if missing (RF capped at broker count)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": cfg.bootstrap})
    deadline = time.time() + timeout
    while True:
        try:
            md = admin.list_topics(timeout=5)
            break
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(1)
    brokers = len(md.brokers)
    rf = max(1, min(cfg.replication, brokers))
    want = [t for t in (DRIVER_TOPIC, REQUEST_TOPIC) if t not in md.topics]
    if not want:
        return
    cfgs = {"min.insync.replicas": str(min(2, rf))}
    futs = admin.create_topics([NewTopic(t, cfg.partitions, rf, config=cfgs) for t in want])
    for t, f in futs.items():
        try:
            f.result()
            print(f"[sim] created topic {t} partitions={cfg.partitions} rf={rf}", file=sys.stderr)
        except Exception as e:  # already exists (race) is fine
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


def make_sink(cfg: SimConfig) -> Sink:
    if cfg.sink == "kafka":
        return KafkaSink(cfg)
    if cfg.sink == "stdout":
        return StdoutSink()
    if cfg.sink == "file":
        return FileSink(cfg.out_file)
    if cfg.sink == "null":
        return NullSink()
    raise ValueError(f"unknown sink {cfg.sink!r}")
