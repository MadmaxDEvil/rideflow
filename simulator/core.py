"""Event generation core. Pure logic: given a clock, produce the messages to send.

The runner (runner.py) owns real-time pacing and the sink; tests drive `step()`
with a synthetic clock so they are fast and deterministic.
"""
from __future__ import annotations

import heapq
import itertools
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import numpy as np
import orjson
from faker import Faker
from zoneinfo import ZoneInfo

from . import geo
from .config import (DRIVER_TOPIC, REQUEST_TOPIC, SURGE_VEHICLE_WEIGHTS, VEHICLE_TYPES,
                     VEHICLE_WEIGHTS, SimConfig)
from .fleet import STATUS_NAMES, Fleet

_TZ = ZoneInfo(geo.TIMEZONE)


@dataclass(slots=True)
class Message:
    topic: str
    key: str
    value: bytes
    late: bool = False   # delivered after a hold-back (old timestamp, out of order)
    dup: bool = False    # second copy of an event already sent


@dataclass
class Counters:
    sent: dict = field(default_factory=lambda: {DRIVER_TOPIC: 0, REQUEST_TOPIC: 0})
    late: int = 0
    dup: int = 0
    surge_requests: int = 0

    @property
    def total(self) -> int:
        return sum(self.sent.values())


def iso_ts(epoch_s: float) -> str:
    """ISO-8601 UTC with milliseconds, e.g. 2026-12-12T05:40:01.123Z."""
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).isoformat(timespec="milliseconds") \
        .replace("+00:00", "Z")


class Simulator:
    def __init__(self, cfg: SimConfig, start_time: float):
        cfg.finalize()
        self.cfg = cfg
        self.rng = np.random.default_rng(cfg.seed)
        self.fake = Faker("en_US")
        self.fake.seed_instance(cfg.seed)
        self._uuid_rng = np.random.default_rng(None if cfg.seed is None else cfg.seed + 1)

        driver_ids = self._unique_ids("DRV-NY-#######", cfg.n_drivers)
        self.fleet = Fleet(cfg.n_drivers, self.rng, driver_ids, cfg.ping_interval, cfg.tick)
        self.rider_pool = self._unique_ids("RDR-########", max(20000, int(cfg.request_rps * 120)))

        if cfg.surge_venue not in geo.VENUES:
            raise ValueError(f"unknown surge_venue {cfg.surge_venue!r}; pick one of {sorted(geo.VENUES)}")
        self.venue = geo.VENUES[cfg.surge_venue]
        self.venue_zones = geo.venue_zones(self.venue)
        self.start_time = start_time
        self.now = start_time
        self.tick_no = 0
        self.counters = Counters()
        self._held: list[tuple[float, int, Message]] = []  # (release_time, seq, msg)
        self._seq = itertools.count()
        self._req_carry = 0.0
        self._surge_carry = 0.0
        self.surge_on = cfg.surge
        self._surge_until = (start_time + cfg.surge_duration) if (cfg.surge and cfg.surge_duration) else None
        self._surge_scheduled = cfg.surge_at is not None

    # ------------------------------------------------------------------ ids
    def _unique_ids(self, pattern: str, n: int) -> list[str]:
        seen: set[str] = set()
        out: list[str] = []
        while len(out) < n:
            s = self.fake.bothify(pattern)
            if s not in seen:
                seen.add(s)
                out.append(s)
        return out

    def _uuid(self) -> str:
        return str(uuid.UUID(bytes=self._uuid_rng.bytes(16), version=4))

    # ---------------------------------------------------------------- surge
    def set_surge(self, on: bool, duration: float | None = None):
        self.surge_on = on
        if on:
            d = self.cfg.surge_duration if duration is None else duration
            self._surge_until = self.now + d if d else None
        else:
            self._surge_until = None

    def toggle_surge(self):
        self.set_surge(not self.surge_on)

    def _update_surge(self):
        if self._surge_scheduled and self.now - self.start_time >= self.cfg.surge_at:
            self._surge_scheduled = False
            self.set_surge(True)
        if self.surge_on and self._surge_until is not None and self.now >= self._surge_until:
            self.set_surge(False)

    # ----------------------------------------------------------------- step
    def step(self, now: float | None = None) -> list[Message]:
        """Advance one tick and return the messages to send now (in send order)."""
        cfg = self.cfg
        self.now = self.start_time + self.tick_no * cfg.tick if now is None else now
        self._update_surge()
        out: list[Message] = []
        local = datetime.fromtimestamp(self.now, tz=_TZ)
        hour = local.hour + local.minute / 60

        # 1. driver pings for this phase bucket
        b = self.tick_no % self.fleet.n_buckets
        idx = self.fleet.advance_bucket(b, hour, cfg.surge_pull if self.surge_on else 0.0, self.venue)
        if len(idx):
            self._emit_drivers(idx, out)

        # 2. everyday ride requests (Poisson around the configured rate)
        n_req = self._poisson(cfg.request_rps * cfg.tick, "_req_carry")
        if n_req:
            self._emit_requests(n_req, out, surge=False)

        # 3. surge flood from the venue zone
        if self.surge_on:
            n_s = self._poisson(cfg.surge_rps * cfg.tick, "_surge_carry")
            if n_s:
                self._emit_requests(n_s, out, surge=True)
                self.counters.surge_requests += n_s

        # 4. release held-back late events and duplicates that are due
        while self._held and self._held[0][0] <= self.now:
            _, _, m = heapq.heappop(self._held)
            out.append(m)

        for m in out:
            self.counters.sent[m.topic] += 1
            if m.late:
                self.counters.late += 1
            if m.dup:
                self.counters.dup += 1
        self.tick_no += 1
        return out

    def _poisson(self, mean: float, carry_attr: str) -> int:
        # Deterministic carry keeps the long-run rate exact; small Poisson jitter keeps it organic.
        carry = getattr(self, carry_attr) + mean
        n = int(carry)
        setattr(self, carry_attr, carry - n)
        if n > 3:
            n = max(0, n + int(self.rng.integers(-1, 2)))
        return n

    # -------------------------------------------------------- serialisation
    def _dispatch(self, topic: str, key: str, payload: dict, out: list[Message],
                  late_mask: bool, dup_mask: bool, dup_delay: float, late_delay: float):
        value = orjson.dumps(payload)
        if late_mask:
            m = Message(topic, key, value, late=True)
            heapq.heappush(self._held, (self.now + late_delay, next(self._seq), m))
        else:
            out.append(Message(topic, key, value))
        if dup_mask:
            # The duplicate follows the original (which may itself be late).
            base = self.now + (late_delay if late_mask else 0.0)
            d = Message(topic, key, value, late=late_mask, dup=True)
            heapq.heappush(self._held, (base + dup_delay, next(self._seq), d))

    def _fault_masks(self, n: int):
        cfg = self.cfg
        rng = self.rng
        late = rng.random(n) < cfg.late_frac
        dup = rng.random(n) < cfg.dup_frac
        late_d = rng.uniform(cfg.late_min_s, cfg.late_max_s, n)
        dup_d = rng.uniform(0.05, max(cfg.dup_max_delay_s, 0.05), n)
        return late, dup, late_d, dup_d

    def _emit_drivers(self, idx: np.ndarray, out: list[Message]):
        cfg = self.cfg
        f = self.fleet
        rng = self.rng
        n = len(idx)
        # GPS noise: gaussian jitter plus rare multipath jumps.
        sig_km = cfg.gps_noise_m / 1000.0
        dn = rng.normal(0, sig_km, n)
        de = rng.normal(0, sig_km, n)
        outl = rng.random(n) < cfg.gps_outlier_frac
        if outl.any():
            k = outl.sum()
            ang = rng.uniform(0, 2 * np.pi, k)
            r = rng.uniform(0.15, 0.4, k)
            dn[outl] += r * np.cos(ang)
            de[outl] += r * np.sin(ang)
        lat, lon = geo.offset_km(f.lat[idx], f.lon[idx], dn, de)
        speed = np.where(f.speed[idx] > 0, f.speed[idx] + rng.normal(0, 1.5, n), 0.0).clip(0)
        late, dup, late_d, dup_d = self._fault_masks(n)
        ts = iso_ts(self.now)
        status = f.status[idx]
        for j in range(n):
            d = int(idx[j])
            did = f.ids[d]
            payload = {
                "event_id": self._uuid(),
                "driver_id": did,
                "lat": round(float(lat[j]), 6),
                "lon": round(float(lon[j]), 6),
                "speed_kmph": round(float(speed[j]), 1),
                "status": STATUS_NAMES[status[j]],
                "timestamp": ts,
            }
            self._dispatch(DRIVER_TOPIC, did, payload, out, late[j], dup[j], dup_d[j], late_d[j])

    def _emit_requests(self, n: int, out: list[Message], surge: bool):
        rng = self.rng
        if surge:
            p_lat, p_lon = geo.sample_near(rng, self.venue.lat, self.venue.lon, 0.3, n)
            # Fans head home: anywhere in the city, often the outer boroughs.
            d_lat, d_lon = geo.sample_demand_points(rng, n, hotspot_share=0.5, sigma_km=2.0)
            weights = SURGE_VEHICLE_WEIGHTS
        else:
            p_lat, p_lon = geo.sample_demand_points(rng, n)
            d_lat, d_lon = geo.sample_demand_points(rng, n, hotspot_share=0.6, sigma_km=1.5)
            weights = VEHICLE_WEIGHTS
        # Trips shorter than 1 km get re-drawn once (nobody books 300 m rides).
        short = geo.haversine_km(p_lat, p_lon, d_lat, d_lon) < 1.0
        if short.any():
            d_lat[short], d_lon[short] = geo.sample_uniform(rng, int(short.sum()))
        vt = rng.choice(len(VEHICLE_TYPES), size=n, p=weights)
        riders = rng.integers(0, len(self.rider_pool), n)
        late, dup, late_d, dup_d = self._fault_masks(n)
        ts = iso_ts(self.now)
        for j in range(n):
            rid = self.fake.uuid4()  # Faker-generated request id
            payload = {
                "event_id": self._uuid(),
                "request_id": rid,
                "rider_id": self.rider_pool[int(riders[j])],
                "pickup_lat": round(float(p_lat[j]), 6),
                "pickup_lon": round(float(p_lon[j]), 6),
                "drop_lat": round(float(d_lat[j]), 6),
                "drop_lon": round(float(d_lon[j]), 6),
                "vehicle_type": VEHICLE_TYPES[int(vt[j])],
                "timestamp": ts,
            }
            self._dispatch(REQUEST_TOPIC, rid, payload, out, late[j], dup[j], dup_d[j], late_d[j])

    @property
    def held_count(self) -> int:
        return len(self._held)
