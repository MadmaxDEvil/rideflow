"""Surge mode floods the venue zone (default Madison Square Garden) with ride requests."""
import numpy as np
import pytest

from conftest import T0, run_sim
from simulator import geo
from simulator.config import REQUEST_TOPIC, SimConfig
from simulator.core import Simulator


def venue_requests(out, zones, t_from, t_to):
    return sum(1 for t, m, p in out if m.topic == REQUEST_TOPIC and t_from <= t < t_to
               and geo.zone_of(p["pickup_lat"], p["pickup_lon"]) in zones)


def test_surge_floods_venue_zone_on_schedule():
    sim, out = run_sim(90, late_frac=0, dup_frac=0, surge_at=30, surge_duration=30,
                       surge_rps=200, seed=21)
    zones = sim.venue_zones
    before = venue_requests(out, zones, T0, T0 + 30) / 30
    during = venue_requests(out, zones, T0 + 30, T0 + 60) / 30
    after = venue_requests(out, zones, T0 + 60, T0 + 90) / 30
    assert during > before + 150  # most of the 200 extra req/s land in the venue's zones
    assert during > 5 * before
    assert after == pytest.approx(before, abs=max(5, before))  # surge switched itself off
    assert sim.counters.surge_requests == pytest.approx(200 * 30, rel=0.05)


@pytest.mark.parametrize("venue", ["msg", "yankee", "citi_field", "barclays"])
def test_each_venue_can_surge(venue):
    sim, out = run_sim(10, late_frac=0, dup_frac=0, surge=True, surge_venue=venue, surge_rps=100,
                       seed=2)
    assert venue_requests(out, sim.venue_zones, T0, T0 + 10) > 600


def test_surge_pulls_idle_drivers_toward_venue():
    def stats(sim):
        f = sim.fleet
        dest = geo.haversine_km(f.dest_lat, f.dest_lon, sim.venue.lat, sim.venue.lon)
        here = geo.haversine_km(f.lat, f.lon, sim.venue.lat, sim.venue.lon)
        return int((dest < 0.8).sum()), int((here < 1.5).sum())

    base, _ = run_sim(120, late_frac=0, dup_frac=0, seed=4)
    surge, _ = run_sim(120, late_frac=0, dup_frac=0, surge=True, surge_duration=0, seed=4)
    (b_dest, b_near), (s_dest, s_near) = stats(base), stats(surge)
    assert s_dest > 2 * b_dest      # many more drivers are now heading to the venue
    assert s_near > b_near          # and they are already closing in


def test_manual_toggle():
    sim = Simulator(SimConfig(rate=1000, late_frac=0, dup_frac=0), T0)
    assert not sim.surge_on
    sim.toggle_surge()
    assert sim.surge_on
    sim.toggle_surge()
    assert not sim.surge_on


def test_unknown_venue_rejected():
    with pytest.raises(ValueError):
        Simulator(SimConfig(rate=1000, surge_venue="wembley"), T0)
