"""Driver fleet: vectorised movement and status model.

Each driver pings every `ping_interval` seconds. Drivers are split into phase
buckets so that pings are spread evenly over time; at each tick one bucket is
advanced by one ping interval and emitted.

Movement: a driver heads for a destination at a traffic-dependent speed
(straight-line progress = road speed / ROAD_FACTOR, since streets are a grid and detours add up).
- idle: cruises (or waits, ~35%) near demand hotspots; may go offline or get a trip.
- on_trip: drives to a drop point 2-15 km away; becomes idle on arrival.
- offline: stationary, comes back online after a while.
"""
from __future__ import annotations

import numpy as np

from . import geo

IDLE, ON_TRIP, OFFLINE = 0, 1, 2
STATUS_NAMES = ("idle", "on_trip", "offline")

ROAD_FACTOR = 1.35  # road distance / straight-line distance


def traffic_factor(hour_of_day: float) -> float:
    """Speed multiplier for NYC traffic: slow in the 7-10 and 16-19 rush hours, fast at night."""
    h = hour_of_day % 24
    if 0 <= h < 6:
        return 1.5
    if 7 <= h < 10 or 16 <= h < 19:
        return 0.7
    return 1.0


class Fleet:
    def __init__(self, n: int, rng: np.random.Generator, ids: list[str], ping_interval: float,
                 tick: float):
        self.n = n
        self.rng = rng
        self.ids = ids
        self.ping_interval = ping_interval
        self.n_buckets = max(1, int(round(ping_interval / tick)))

        self.lat, self.lon = geo.sample_demand_points(rng, n, hotspot_share=0.6, sigma_km=2.0)
        r = rng.random(n)
        self.status = np.where(r < 0.50, ON_TRIP, np.where(r < 0.90, IDLE, OFFLINE)).astype(np.int8)
        self.dest_lat = np.empty(n)
        self.dest_lon = np.empty(n)
        self.via_lat = np.zeros((n, 2))  # bridge entry / exit when the route crosses water
        self.via_lon = np.zeros((n, 2))
        self.leg = np.full(n, 2, dtype=np.int8)  # 0: to bridge entry, 1: across, 2: to destination
        everyone = np.arange(n)
        self._set_dest(everyone, *self._new_wander_dest(everyone))
        trip = np.flatnonzero(self.status == ON_TRIP)
        self._set_dest(trip, *self._new_trip_dest(trip))
        # Per-driver temperament: some drive faster than others.
        self.speed_bias = rng.normal(1.0, 0.12, n).clip(0.7, 1.4)
        self.parked = rng.random(n) < 0.35  # idle drivers who wait in place
        self.speed = np.zeros(n)
        # Phase bucket of each driver: spread pings evenly over the interval.
        self.bucket = (np.arange(n) % self.n_buckets).astype(np.int32)
        rng.shuffle(self.bucket)
        self._bucket_members = [np.flatnonzero(self.bucket == b) for b in range(self.n_buckets)]

    # ------------------------------------------------------------------ dests
    def _set_dest(self, idx: np.ndarray, lat: np.ndarray, lon: np.ndarray):
        """Set destinations; if a trip crosses a river, route it over the best bridge/tunnel."""
        if len(idx) == 0:
            return
        self.dest_lat[idx], self.dest_lon[idx] = lat, lon
        self.leg[idx] = 2
        src = geo.landmass(self.lat[idx], self.lon[idx])
        dst = geo.landmass(lat, lon)
        cross = np.flatnonzero((src >= 0) & (dst >= 0) & (src != dst))
        for j in cross:
            options = geo.CROSSINGS.get((int(src[j]), int(dst[j])))
            if not options:
                continue
            d = int(idx[j])
            best = min(options, key=lambda o: (
                geo.haversine_km(self.lat[d], self.lon[d], *o[1])
                + geo.haversine_km(o[2][0], o[2][1], lat[j], lon[j])))
            self.via_lat[d] = (best[1][0], best[2][0])
            self.via_lon[d] = (best[1][1], best[2][1])
            self.leg[d] = 0

    def _new_wander_dest(self, idx: np.ndarray):
        """Idle cruising target: somewhere 0.5-3 km away, biased to demand hotspots."""
        k = len(idx)
        lat, lon = geo.sample_demand_points(self.rng, k, hotspot_share=0.7, sigma_km=1.0)
        # Keep wandering local: if the sampled hotspot is far, use a nearby point instead.
        far = geo.haversine_km(self.lat[idx], self.lon[idx], lat, lon) > 4.0
        if far.any():
            sub = idx[far]
            la = np.empty(len(sub))
            lo = np.empty(len(sub))
            for j, d in enumerate(sub):
                a, b = geo.sample_near(self.rng, self.lat[d], self.lon[d], 1.5, 1)
                la[j], lo[j] = a[0], b[0]
            lat[far], lon[far] = la, lo
        return lat, lon

    def _new_trip_dest(self, idx: np.ndarray):
        """Drop point for a trip: a demand point 2-15 km from the driver."""
        k = len(idx)
        lat = np.empty(k)
        lon = np.empty(k)
        todo = np.arange(k)
        for _ in range(8):
            if len(todo) == 0:
                break
            la, lo = geo.sample_demand_points(self.rng, len(todo), hotspot_share=0.6, sigma_km=1.5)
            d = geo.haversine_km(self.lat[idx[todo]], self.lon[idx[todo]], la, lo)
            ok = (d >= 2.0) & (d <= 15.0)
            lat[todo[ok]], lon[todo[ok]] = la[ok], lo[ok]
            todo = todo[~ok]
        if len(todo):  # accept whatever we got last
            lat[todo], lon[todo] = la[~ok], lo[~ok]
        return lat, lon

    # ---------------------------------------------------------------- dynamics
    def advance_bucket(self, b: int, hour_of_day: float, surge_pull: float = 0.0,
                       venue: "geo.Hotspot | None" = None) -> np.ndarray:
        """Move every driver in bucket b forward by one ping interval. Returns their indices."""
        idx = self._bucket_members[b]
        if len(idx) == 0:
            return idx
        rng = self.rng
        dt = self.ping_interval
        st = self.status[idx]

        # --- status transitions (per-ping hazards) ---
        u = rng.random(len(idx))
        p_trip = dt / 240.0      # idle -> on_trip: mean ~4 min idle
        p_off = dt / (4 * 3600)  # idle -> offline: mean 4 h online
        p_on = dt / (25 * 60)    # offline -> idle: mean 25 min break
        to_trip = (st == IDLE) & (u < p_trip)
        to_off = (st == IDLE) & (u >= p_trip) & (u < p_trip + p_off)
        to_on = (st == OFFLINE) & (u < p_on)
        if to_trip.any():
            j = idx[to_trip]
            self.status[j] = ON_TRIP
            self._set_dest(j, *self._new_trip_dest(j))
        self.status[idx[to_off]] = OFFLINE
        if to_on.any():
            j = idx[to_on]
            self.status[j] = IDLE
            self._set_dest(j, *self._new_wander_dest(j))
            self.parked[j] = rng.random(len(j)) < 0.35

        # --- surge: some idle drivers near the venue head there (drivers chase surge) ---
        if surge_pull > 0 and venue is not None:
            st = self.status[idx]
            idle = idx[st == IDLE]
            if len(idle):
                d = geo.haversine_km(self.lat[idle], self.lon[idle], venue.lat, venue.lon)
                near = idle[(d < 6.0) & (d > 0.6)]
                # Per-ping probability tuned so ~surge_pull of them react within a minute.
                pull = near[rng.random(len(near)) < surge_pull * dt / 60.0]
                if len(pull):
                    self._set_dest(pull, *geo.sample_near(rng, venue.lat, venue.lon, 0.3, len(pull)))
                    self.parked[pull] = False

        # --- speed ---
        st = self.status[idx]
        tf = traffic_factor(hour_of_day)
        base = np.where(st == ON_TRIP, rng.normal(20, 6, len(idx)), rng.normal(12, 4, len(idx)))
        speed = (base * tf * self.speed_bias[idx]).clip(3, 65)
        # Signals and jams: sometimes a moving car is crawling or stopped.
        stopped = rng.random(len(idx)) < 0.12
        speed[stopped] = rng.uniform(0, 4, stopped.sum())
        speed[(st == OFFLINE) | ((st == IDLE) & self.parked[idx])] = 0.0
        # Smooth with the previous speed so a car doesn't jump 0 -> 60 in 3 s.
        speed = 0.5 * self.speed[idx] + 0.5 * speed
        self.speed[idx] = speed

        # --- move toward destination ---
        step_km = speed * dt / 3600.0 / ROAD_FACTOR
        lat0, lon0 = self.lat[idx], self.lon[idx]
        leg = self.leg[idx]
        on_route = leg < 2
        li = np.minimum(leg, 1)
        t_lat = np.where(on_route, self.via_lat[idx, li], self.dest_lat[idx])
        t_lon = np.where(on_route, self.via_lon[idx, li], self.dest_lon[idx])
        dist = geo.haversine_km(lat0, lon0, t_lat, t_lon)
        reached = dist <= np.maximum(step_km, 0.02)
        frac = np.where(reached, 1.0, step_km / np.maximum(dist, 1e-9))
        new_lat = lat0 + (t_lat - lat0) * frac
        new_lon = lon0 + (t_lon - lon0) * frac
        # Reaching a bridge waypoint just advances the route; only the final leg is an arrival.
        self.leg[idx[reached & on_route]] += 1
        arrived = reached & ~on_route
        # Small lateral wiggle (lanes, turns) while moving, but stay on land.
        moving = (speed > 1) & (self.leg[idx] != 1)
        wig = rng.normal(0, 0.004, (2, len(idx))) * moving
        wl, wo = geo.offset_km(new_lat, new_lon, wig[0], wig[1])
        ok = geo.on_land(wl, wo)
        new_lat = np.where(ok, wl, new_lat)
        new_lon = np.where(ok, wo, new_lon)
        self.lat[idx], self.lon[idx] = new_lat, new_lon

        # --- arrivals ---
        if arrived.any():
            a = idx[arrived]
            done_trip = a[self.status[a] == ON_TRIP]
            self.status[done_trip] = IDLE
            self.parked[done_trip] = rng.random(len(done_trip)) < 0.35
            idle_now = a[self.status[a] == IDLE]
            if len(idle_now):
                self._set_dest(idle_now, *self._new_wander_dest(idle_now))
        return idx
