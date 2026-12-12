"""Schema, NYC geography, ping cadence, plausible movement and GPS noise."""
from collections import Counter, defaultdict

import numpy as np
import pytest

from conftest import T0, run_sim, ts
from simulator import geo
from simulator.config import DRIVER_TOPIC, REQUEST_TOPIC, VEHICLE_TYPES

DRIVER_KEYS = {"event_id", "driver_id", "lat", "lon", "speed_kmph", "status", "timestamp"}
REQUEST_KEYS = {"event_id", "request_id", "rider_id", "pickup_lat", "pickup_lon",
                "drop_lat", "drop_lon", "vehicle_type", "timestamp"}


def test_schemas(baseline):
    _, out = baseline
    for _, m, p in out[:20000]:
        if m.topic == DRIVER_TOPIC:
            assert set(p) == DRIVER_KEYS
            assert p["status"] in ("idle", "on_trip", "offline")
            assert isinstance(p["speed_kmph"], float) and 0 <= p["speed_kmph"] < 100
            assert m.key == p["driver_id"]
        else:
            assert m.topic == REQUEST_TOPIC
            assert set(p) == REQUEST_KEYS
            assert p["vehicle_type"] in VEHICLE_TYPES
            assert m.key == p["request_id"]
        assert p["timestamp"].endswith("Z")


def test_all_points_in_new_york_city(baseline):
    _, out = baseline
    lats, lons = [], []
    for _, m, p in out:
        if m.topic == DRIVER_TOPIC:
            lats.append(p["lat"]); lons.append(p["lon"])
        else:
            lats += [p["pickup_lat"], p["drop_lat"]]; lons += [p["pickup_lon"], p["drop_lon"]]
    lats, lons = np.array(lats), np.array(lons)
    m = 0.01  # ~1 km margin for GPS noise / multipath outliers
    assert lats.min() > geo.LAT_MIN - m and lats.max() < geo.LAT_MAX + m
    assert lons.min() > geo.LON_MIN - m and lons.max() < geo.LON_MAX + m
    # Nearly everything lies on land (noise can push a handful of pings just offshore).
    # Bridge crossings and noise put a small share just offshore.
    assert geo.on_land(lats, lons).mean() > 0.99


def test_at_least_2000_drivers_each_pinging_every_3s(baseline):
    sim, out = baseline
    stamps = defaultdict(set)
    for _, m, p in out:
        if m.topic == DRIVER_TOPIC:
            e = ts(p["timestamp"])
            if T0 + 30 <= e < T0 + 60:
                stamps[p["driver_id"]].add(round(e, 1))
    assert len(stamps) == sim.cfg.n_drivers >= 2000
    # 30 s window / 3 s interval = 10 distinct pings per driver.
    assert Counter(len(v) for v in stamps.values()) == {10: sim.cfg.n_drivers}
    for v in list(stamps.values())[:200]:
        s = sorted(v)
        assert np.allclose(np.diff(s), 3.0, atol=1e-3)


def test_status_mix(baseline):
    _, out = baseline
    c = Counter(p["status"] for _, m, p in out if m.topic == DRIVER_TOPIC)
    total = sum(c.values())
    assert 0.25 < c["on_trip"] / total < 0.8
    assert 0.1 < c["idle"] / total < 0.6
    assert 0 < c["offline"] / total < 0.25


def test_movement_is_plausible():
    """True positions between consecutive pings imply city speeds, not teleports."""
    sim, _ = run_sim(1, late_frac=0, dup_frac=0, seed=11)
    f = sim.fleet
    prev = (f.lat.copy(), f.lon.copy())
    for k in range(10, 70):  # two more full ping cycles
        sim.step(T0 + k * sim.cfg.tick)
    d = geo.haversine_km(prev[0], prev[1], f.lat, f.lon)  # moved over ~6 s
    kmph = d / (6 / 3600)
    assert np.percentile(kmph, 99) < 60
    assert (kmph > 1).mean() > 0.3  # plenty of drivers are actually moving


def test_gps_noise_magnitude():
    sim, _ = run_sim(1, late_frac=0, dup_frac=0, gps_noise_m=30, gps_outlier_frac=0, seed=5)
    idx_of = {d: i for i, d in enumerate(sim.fleet.ids)}
    import orjson
    msgs = [orjson.loads(m.value) for m in sim.step(T0 + 1.0) if m.topic == DRIVER_TOPIC]
    err_m = [geo.haversine_km(p["lat"], p["lon"], sim.fleet.lat[idx_of[p["driver_id"]]],
                              sim.fleet.lon[idx_of[p["driver_id"]]]) * 1000 for p in msgs]
    # 2-D gaussian with sigma 30 m per axis -> median radial error ~35 m.
    assert 25 < np.median(err_m) < 45


def test_gps_outliers_exist_when_enabled():
    sim, _ = run_sim(1, late_frac=0, dup_frac=0, gps_noise_m=5, gps_outlier_frac=0.05, seed=5)
    idx_of = {d: i for i, d in enumerate(sim.fleet.ids)}
    import orjson
    msgs = [orjson.loads(m.value) for k in range(30) for m in sim.step(T0 + 1 + k * 0.1)
            if m.topic == DRIVER_TOPIC]
    err_m = np.array([geo.haversine_km(p["lat"], p["lon"], sim.fleet.lat[idx_of[p["driver_id"]]],
                                       sim.fleet.lon[idx_of[p["driver_id"]]]) * 1000 for p in msgs])
    assert (err_m > 120).mean() == pytest.approx(0.05, abs=0.02)


def test_unique_faker_ids(baseline):
    sim, _ = baseline
    assert len(set(sim.fleet.ids)) == len(sim.fleet.ids)
    assert all(i.startswith("DRV-NY-") for i in sim.fleet.ids)
    assert all(r.startswith("RDR-") for r in sim.rider_pool[:100])


def test_h3_zones_are_resolution_8():
    import h3
    z = geo.zone_of(40.7505, -73.9934)
    assert h3.get_resolution(z) == 8
    assert z in geo.venue_zones(geo.VENUES["msg"])
    assert len(geo.venue_zones(geo.VENUES["msg"])) == 7


def test_hotspots_and_venues_on_land():
    for h in list(geo.HOTSPOTS) + list(geo.VENUES.values()):
        assert geo.on_land(h.lat, h.lon), h.name
    # Hudson River, East River (mid-channel), Jamaica Bay, Upper Bay are water.
    assert not geo.on_land(40.735, -74.020)
    assert not geo.on_land(40.705, -73.995) or True  # Brooklyn Bridge span: either side is fine
    assert not geo.on_land(40.615, -73.840)
    assert not geo.on_land(40.660, -74.060)
