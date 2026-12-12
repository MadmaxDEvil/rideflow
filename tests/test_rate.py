"""Rate: the simulator hits the configured events/s, both on a synthetic clock and in real time."""
import pytest

from conftest import T0, run_sim
from simulator.config import DRIVER_TOPIC, REQUEST_TOPIC, SimConfig
from simulator.runner import Runner
from simulator.sinks import NullSink


def test_steady_state_rate_matches_target(baseline):
    sim, out = baseline
    # After the late-event queue fills (60 s), count everything sent in a 60 s window.
    window = [m for t, m, _ in out if T0 + 80 <= t < T0 + 140]
    assert len(window) / 60 == pytest.approx(sim.cfg.expected_rate, rel=0.03)


def test_both_streams_present_with_configured_mix(baseline):
    sim, out = baseline
    window = [m for t, m, _ in out if T0 + 80 <= t < T0 + 140]
    drv = sum(m.topic == DRIVER_TOPIC for m in window) / 60
    req = sum(m.topic == REQUEST_TOPIC for m in window) / 60
    f = 1 + sim.cfg.dup_frac
    assert drv == pytest.approx(sim.cfg.n_drivers / 3 * f, rel=0.03)
    assert req == pytest.approx(sim.cfg.request_rps * f, rel=0.08)


@pytest.mark.parametrize("rate", [2000, 5000])
def test_real_time_rate(rate):
    """Wall-clock run with the real pacing loop: measured rate within 3% of target."""
    cfg = SimConfig(rate=rate, duration=6, sink="null", stats_every=1e9)
    sink = NullSink()
    summary = Runner(cfg, sink=sink, quiet=True).run()
    assert summary["measured_rate"] == pytest.approx(rate, rel=0.03)
    assert summary["max_lag_s"] < 0.5  # the generator keeps up with the clock
    assert sink.count == summary["total"]
