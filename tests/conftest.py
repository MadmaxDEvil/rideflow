import os
import sys
from datetime import datetime

import orjson
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from simulator.config import SimConfig  # noqa: E402
from simulator.core import Simulator  # noqa: E402

T0 = 1_765_000_000.0  # fixed synthetic clock start


def ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def run_sim(seconds: float, **kw):
    """Drive the simulator on a synthetic clock. Returns (sim, [(emit_time, Message, payload)])."""
    kw.setdefault("rate", 1000)
    kw.setdefault("sink", "null")
    cfg = SimConfig(**kw)
    sim = Simulator(cfg, T0)
    out = []
    for k in range(int(round(seconds / cfg.tick))):
        t = T0 + k * cfg.tick
        for m in sim.step(t):
            out.append((t, m, orjson.loads(m.value)))
    return sim, out


@pytest.fixture(scope="session")
def baseline():
    """150 s at 1,000 ev/s with 10% late and 5% duplicates (exaggerated to measure them well)."""
    return run_sim(150, late_frac=0.10, dup_frac=0.05, seed=7)
