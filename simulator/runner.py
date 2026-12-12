"""Real-time loop: paces Simulator.step() to wall-clock ticks and pushes to a sink."""
from __future__ import annotations

import json
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .config import DRIVER_TOPIC, REQUEST_TOPIC, SimConfig
from .core import Simulator
from .sinks import Sink, make_sink


class Runner:
    def __init__(self, cfg: SimConfig, sink: Sink | None = None, log=sys.stderr, quiet=False):
        self.cfg = cfg.finalize()
        self.sink = sink if sink is not None else make_sink(cfg)
        self.log = log
        self.quiet = quiet
        self.sim = Simulator(cfg, start_time=time.time())
        self._stop = threading.Event()
        self._lock = threading.Lock()  # guards surge toggles from the control server
        self.max_lag = 0.0
        self.summary: dict = {}

    def stop(self, *_):
        self._stop.set()

    def toggle_surge(self, *_):
        with self._lock:
            self.sim.toggle_surge()
        self._say(f"[sim] surge {'ON' if self.sim.surge_on else 'OFF'} ({self.sim.venue.name}, zone {self._zone()})")

    def set_surge(self, on: bool):
        with self._lock:
            self.sim.set_surge(on)
        self._say(f"[sim] surge {'ON' if on else 'OFF'} ({self.sim.venue.name}, zone {self._zone()})")

    @staticmethod
    def _zone():
        from .geo import zone_of
        return zone_of(self.sim.venue.lat, self.sim.venue.lon)

    def _say(self, s: str):
        if not self.quiet:
            print(s, file=self.log, flush=True)

    def status(self) -> dict:
        c = self.sim.counters
        elapsed = max(1e-9, self.sim.now - self.sim.start_time)
        return {
            "elapsed_s": round(elapsed, 1),
            "sent": dict(c.sent),
            "total": c.total,
            "avg_rate": round(c.total / elapsed, 1),
            "late": c.late,
            "dup": c.dup,
            "held_back": self.sim.held_count,
            "surge_on": self.sim.surge_on,
            "surge_venue": self.sim.venue.name,
            "surge_requests": c.surge_requests,
            "drivers": self.cfg.n_drivers,
            "target_rate": self.cfg.rate,
            "max_lag_s": round(self.max_lag, 3),
            "sink_errors": getattr(self.sink, "errors", 0),
        }

    def _warm_up(self):
        """Pre-run the simulator over the last `late_max_s` seconds without sending anything.

        Late events are held back for up to late_max_s; without a warm-up the first minute
        would run ~late_frac below target while that buffer fills. After warm-up the
        held-back queue is in steady state (its events carry timestamps from before the
        start, which is exactly what a late event is), so the rate is on target from t=0.
        """
        cfg, sim = self.cfg, self.sim
        if not cfg.warmup or (cfg.late_frac <= 0 and cfg.dup_frac <= 0):
            return
        span = (cfg.late_max_s if cfg.late_frac > 0 else 0) + cfg.dup_max_delay_s
        t0 = time.time() - span
        sim.start_time = t0
        surge, sched = sim.surge_on, sim._surge_scheduled
        sim.surge_on, sim._surge_scheduled = False, False
        n = int(span / cfg.tick)
        for k in range(n):
            sim.step(t0 + k * cfg.tick)
        # Warm-up took real time; shift release times so the queue lines up with the real start.
        # (Order is preserved, so the heap stays valid. Warm-up events end up a few seconds
        # later than late_max_s, which is still just a late event.)
        shift = time.time() - (t0 + n * cfg.tick)
        sim._held = [(t + shift, seq, m) for t, seq, m in sim._held]
        sim.counters = type(sim.counters)()
        sim.surge_on, sim._surge_scheduled = surge, sched
        self._say(f"[sim] warm-up done ({span:.0f}s simulated, {sim.held_count} late/dup events queued)")

    def run(self) -> dict:
        cfg = self.cfg
        sim = self.sim
        self._say(
            f"[sim] target {cfg.rate:.0f} ev/s -> {cfg.n_drivers} drivers "
            f"({cfg.n_drivers / cfg.ping_interval:.0f} pings/s) + {cfg.request_rps:.0f} requests/s, "
            f"late {cfg.late_frac:.1%}, dup {cfg.dup_frac:.1%}, gps noise {cfg.gps_noise_m} m, sink={cfg.sink}"
        )
        self._warm_up()
        start = time.time()
        sim.start_time = start
        sim.now = start
        k = 0
        if sim.surge_on and cfg.surge_duration:
            sim.set_surge(True)
        next_stats = start + cfg.stats_every
        last_total, last_t = 0, start
        send = self.sink.send
        try:
            while not self._stop.is_set():
                scheduled = start + k * cfg.tick
                k += 1
                if cfg.duration is not None and scheduled - start >= cfg.duration:
                    break
                now = time.time()
                if scheduled > now:
                    time.sleep(scheduled - now)
                else:
                    self.max_lag = max(self.max_lag, now - scheduled)
                with self._lock:
                    was = sim.surge_on
                    msgs = sim.step(scheduled)
                if sim.surge_on != was:
                    self._say(f"[sim] surge {'ON' if sim.surge_on else 'OFF'} "
                              f"({sim.venue.name}, zone {self._zone()})")
                for m in msgs:
                    send(m.topic, m.key, m.value)
                self.sink.poll()
                now = time.time()
                if now >= next_stats:
                    c = sim.counters
                    rate = (c.total - last_total) / (now - last_t)
                    last_total, last_t = c.total, now
                    next_stats += cfg.stats_every
                    self._say(
                        f"[sim] {now - start:7.1f}s  {rate:7.0f} ev/s  total={c.total}  "
                        f"drv={c.sent[DRIVER_TOPIC]} req={c.sent[REQUEST_TOPIC]}  late={c.late} "
                        f"dup={c.dup} held={sim.held_count}  surge={'ON' if sim.surge_on else 'off'}  "
                        f"lag={max(0.0, now - scheduled):.3f}s"
                    )
        finally:
            self.sink.close()
        self.summary = self.status()
        self.summary["wall_s"] = round(time.time() - start, 2)
        self.summary["measured_rate"] = round(sim.counters.total / max(1e-9, k * cfg.tick), 1)
        self._say("[sim] done " + json.dumps(self.summary))
        return self.summary


def serve_control(runner: Runner, port: int) -> ThreadingHTTPServer:
    """Tiny HTTP control plane for the demo: GET /status, POST /surge/on, POST /surge/off."""

    class H(BaseHTTPRequestHandler):
        def _json(self, code, obj):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.rstrip("/") in ("", "/status"):
                return self._json(200, runner.status())
            self._json(404, {"error": "not found"})

        def do_POST(self):
            p = self.path.rstrip("/")
            if p == "/surge/on":
                runner.set_surge(True)
            elif p == "/surge/off":
                runner.set_surge(False)
            elif p == "/surge/toggle":
                runner.toggle_surge()
            else:
                return self._json(404, {"error": "not found"})
            self._json(200, runner.status())

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("0.0.0.0", port), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def install_signals(runner: Runner):
    signal.signal(signal.SIGINT, runner.stop)
    signal.signal(signal.SIGTERM, runner.stop)
    if hasattr(signal, "SIGUSR1"):
        signal.signal(signal.SIGUSR1, runner.toggle_surge)
