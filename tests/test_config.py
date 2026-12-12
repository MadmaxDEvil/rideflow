import pytest

from simulator.config import SimConfig


def test_5000_target_derives_fleet_and_request_rate():
    cfg = SimConfig(rate=5000).finalize()
    assert cfg.n_drivers >= 2000
    assert cfg.expected_rate == pytest.approx(5000, rel=0.001)
    assert cfg.request_rps > 0


def test_minimum_2000_drivers_even_at_low_rate():
    cfg = SimConfig(rate=300).finalize()
    assert cfg.n_drivers == 2000
    assert cfg.request_rps == 0  # 2,000 drivers alone already exceed 300/s


@pytest.mark.parametrize("rate", [1000, 2500, 5000, 10000])
def test_rate_is_configurable(rate):
    cfg = SimConfig(rate=rate).finalize()
    assert cfg.expected_rate == pytest.approx(rate, rel=0.001)


def test_invalid_fractions_rejected():
    with pytest.raises(ValueError):
        SimConfig(late_frac=1.5).finalize()
    with pytest.raises(ValueError):
        SimConfig(dup_frac=-0.1).finalize()


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("SIM_RATE", "1234")
    monkeypatch.setenv("SIM_LATE_FRAC", "0.2")
    monkeypatch.setenv("SIM_SURGE", "true")
    monkeypatch.setenv("SIM_SURGE_VENUE", "yankee")
    cfg = SimConfig.from_env(dup_frac=0.1)
    assert (cfg.rate, cfg.late_frac, cfg.surge, cfg.surge_venue, cfg.dup_frac) == (1234, 0.2, True, "yankee", 0.1)
