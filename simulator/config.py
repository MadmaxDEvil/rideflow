"""Simulator configuration. Every knob can be set by CLI flag or SIM_* env var."""
from __future__ import annotations

import math
import os
from dataclasses import dataclass, field, fields

DRIVER_TOPIC = "driver_location"
REQUEST_TOPIC = "ride_request"

VEHICLE_TYPES = ("standard", "shared", "comfort", "xl", "black")
VEHICLE_WEIGHTS = (0.50, 0.10, 0.18, 0.14, 0.08)
SURGE_VEHICLE_WEIGHTS = (0.42, 0.08, 0.17, 0.25, 0.08)  # groups leaving a game: more XL


@dataclass
class SimConfig:
    # --- throughput ---------------------------------------------------------
    rate: float = 5000.0            # target events/s, both topics, duplicates included
    request_share: float = 0.10     # share of base (non-duplicate) events that are ride requests
    ping_interval: float = 3.0      # seconds between pings of one driver
    min_drivers: int = 2000         # never simulate fewer drivers than this
    drivers: int | None = None      # force an exact fleet size (overrides derivation)
    tick: float = 0.1               # scheduler tick, seconds

    # --- data quality faults ------------------------------------------------
    gps_noise_m: float = 8.0        # 1-sigma GPS jitter in metres
    gps_outlier_frac: float = 0.002  # share of pings with a 150-400 m multipath jump
    late_frac: float = 0.05         # share of events held back and delivered late
    late_min_s: float = 5.0         # late events arrive this many seconds after their timestamp ...
    late_max_s: float = 60.0        # ... up to this many
    dup_frac: float = 0.02          # share of events sent twice (same event_id / request_id)
    dup_max_delay_s: float = 2.0    # duplicate is re-sent within this many seconds

    # --- surge (demo story: a game ends at a NYC venue) ------------------------
    surge_venue: str = "msg"         # msg | yankee | citi_field | barclays
    surge: bool = False             # start with surge on
    surge_at: float | None = None   # seconds after start to switch surge on
    surge_duration: float = 300.0   # seconds surge lasts once switched on (0 = until stopped)
    surge_rps: float = 250.0        # extra ride requests/s from the venue zone during surge
    surge_pull: float = 0.25        # share of idle drivers within 6 km who head to the venue (per minute)

    # --- run -----------------------------------------------------------------
    duration: float | None = None   # seconds to run (None = forever)
    seed: int | None = 42
    warmup: bool = True             # pre-fill the late-event queue so the rate is on target from t=0
    stats_every: float = 5.0        # seconds between console stat lines

    # --- sink ----------------------------------------------------------------
    sink: str = "kafka"             # kafka | stdout | null | file
    bootstrap: str = "localhost:9092"
    out_file: str = "events.jsonl"
    create_topics: bool = True
    partitions: int = 6
    replication: int = 3

    # derived (filled by finalize)
    n_drivers: int = field(default=0, init=False)
    request_rps: float = field(default=0.0, init=False)

    def finalize(self) -> "SimConfig":
        for name, lo, hi in (("request_share", 0, 1), ("late_frac", 0, 1),
                             ("dup_frac", 0, 1), ("gps_outlier_frac", 0, 1)):
            v = getattr(self, name)
            if not lo <= v <= hi:
                raise ValueError(f"{name} must be in [{lo}, {hi}], got {v}")
        if self.rate <= 0 or self.tick <= 0 or self.ping_interval <= 0:
            raise ValueError("rate, tick and ping_interval must be > 0")
        if self.late_max_s < self.late_min_s:
            raise ValueError("late_max_s must be >= late_min_s")
        base = self.rate / (1.0 + self.dup_frac)  # duplicates count toward the target
        if self.drivers is not None:
            n = int(self.drivers)
        else:
            n = max(self.min_drivers,
                    int(math.ceil(base * (1 - self.request_share) * self.ping_interval)))
        self.n_drivers = n
        self.request_rps = max(0.0, base - n / self.ping_interval)
        return self

    @property
    def expected_rate(self) -> float:
        """Long-run events/s the config will produce (outside surge)."""
        return (self.n_drivers / self.ping_interval + self.request_rps) * (1 + self.dup_frac)

    @classmethod
    def from_env(cls, **overrides) -> "SimConfig":
        cfg = cls()
        for f in fields(cls):
            if not f.init:
                continue
            env = os.environ.get("SIM_" + f.name.upper())
            if env is None:
                continue
            setattr(cfg, f.name, _coerce(getattr(cfg, f.name), f.type, env))
        for k, v in overrides.items():
            if v is not None:
                setattr(cfg, k, v)
        return cfg


def _coerce(current, ftype, raw: str):
    t = str(ftype)
    if "bool" in t:
        return raw.strip().lower() in ("1", "true", "yes", "on")
    if "int" in t:
        return int(raw)
    if "float" in t:
        return float(raw)
    return raw
