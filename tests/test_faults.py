"""Late (out-of-order) and duplicate events, at the configured fractions."""
from collections import Counter, defaultdict

import pytest

from conftest import T0, run_sim, ts


def deliveries_by_event(out, t_from, t_to):
    """event_id -> list of (emit_time, event_timestamp) for events stamped in [t_from, t_to)."""
    d = defaultdict(list)
    for t, m, p in out:
        e = ts(p["timestamp"])
        if t_from <= e < t_to:
            d[p["event_id"]].append((t, e))
    return d


def test_late_fraction_and_lateness_range(baseline):
    sim, out = baseline
    cfg = sim.cfg
    # Events stamped in the first 60 s: all their late copies have arrived by 150 s.
    d = deliveries_by_event(out, T0, T0 + 60)
    first = [min(v)[0] - v[0][1] for v in d.values()]  # delay of first delivery
    late = [x for x in first if x > 1.0]
    assert len(late) / len(first) == pytest.approx(cfg.late_frac, abs=0.01)
    assert min(late) >= cfg.late_min_s - 1e-6
    assert max(late) <= cfg.late_max_s + 1e-6


def test_late_events_arrive_out_of_order(baseline):
    _, out = baseline
    last = {}
    ooo = 0
    for _, _, p in out:
        if "driver_id" not in p:
            continue
        e = ts(p["timestamp"])
        if p["driver_id"] in last and e < last[p["driver_id"]]:
            ooo += 1
        last[p["driver_id"]] = max(e, last.get(p["driver_id"], e))
    assert ooo > 100


def test_duplicate_fraction_and_identity(baseline):
    sim, out = baseline
    d = deliveries_by_event(out, T0, T0 + 60)
    n_twice = sum(len(v) == 2 for v in d.values())
    assert all(len(v) <= 2 for v in d.values())
    assert n_twice / len(d) == pytest.approx(sim.cfg.dup_frac, abs=0.006)
    # A duplicate is byte-identical to the original (same event_id, request_id, timestamp).
    by_id = defaultdict(set)
    for _, m, p in out:
        by_id[p["event_id"]].add(m.value)
    assert all(len(v) == 1 for v in by_id.values())


def test_duplicates_follow_original_within_max_delay(baseline):
    sim, out = baseline
    d = deliveries_by_event(out, T0, T0 + 60)
    gaps = [abs(v[1][0] - v[0][0]) for v in d.values() if len(v) == 2]
    assert gaps and max(gaps) <= sim.cfg.dup_max_delay_s + sim.cfg.tick


def test_request_duplicates_share_request_id(baseline):
    _, out = baseline
    c = Counter(p["request_id"] for _, _, p in out if "request_id" in p)
    assert any(n == 2 for n in c.values())


def test_flags_match_counters(baseline):
    sim, out = baseline
    assert sum(m.late for _, m, _ in out) == sim.counters.late
    assert sum(m.dup for _, m, _ in out) == sim.counters.dup


def test_faults_can_be_switched_off():
    sim, out = run_sim(30, late_frac=0, dup_frac=0, seed=3)
    ids = [p["event_id"] for _, _, p in out]
    assert len(ids) == len(set(ids))
    assert all(abs(t - ts(p["timestamp"])) < 1e-3 for t, _, p in out)
    assert sim.counters.late == sim.counters.dup == 0
