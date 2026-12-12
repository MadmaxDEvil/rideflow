"""CLI: python -m simulator [options]. Every option can also be set as SIM_<NAME> env var."""
from __future__ import annotations

import argparse
import os

from .config import SimConfig
from .runner import Runner, install_signals, serve_control


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m simulator",
                                description="RideFlow NYC event simulator -> Kafka")
    a = p.add_argument
    a("--rate", type=float, help="target events/s, both topics, duplicates included (default 5000)")
    a("--request-share", type=float, help="share of events that are ride requests (default 0.10)")
    a("--drivers", type=int, help="exact fleet size (default: derived from --rate, min 2000)")
    a("--min-drivers", type=int, help="minimum fleet size (default 2000)")
    a("--ping-interval", type=float, help="seconds between driver pings (default 3)")
    a("--gps-noise-m", type=float, help="GPS jitter, 1-sigma metres (default 8)")
    a("--gps-outlier-frac", type=float, help="share of pings with a 150-400 m jump (default 0.002)")
    a("--late-frac", type=float, help="share of events delivered late/out of order (default 0.05)")
    a("--late-min-s", type=float, help="min lateness in seconds (default 5)")
    a("--late-max-s", type=float, help="max lateness in seconds (default 60)")
    a("--dup-frac", type=float, help="share of events sent twice (default 0.02)")
    a("--surge", action="store_true", default=None, help="start with venue surge on")
    a("--surge-venue", choices=["msg", "yankee", "citi_field", "barclays"],
      help="venue that floods with requests in surge mode (default msg = Madison Square Garden)")
    a("--surge-at", type=float, help="switch surge on N seconds after start")
    a("--surge-duration", type=float, help="surge length in seconds, 0 = until stopped (default 300)")
    a("--surge-rps", type=float, help="extra venue-zone requests/s during surge (default 250)")
    a("--duration", type=float, help="run for N seconds then exit (default: forever)")
    a("--seed", type=int, help="random seed (default 42)")
    a("--sink", choices=["kafka", "stdout", "file", "null"], help="where to send events (default kafka)")
    a("--bootstrap", help="Kafka bootstrap servers (default localhost:9092)")
    a("--out-file", help="output path for --sink file")
    a("--partitions", type=int, help="partitions when creating topics (default 6)")
    a("--replication", type=int, help="replication factor when creating topics (default 3)")
    a("--no-warmup", dest="warmup", action="store_false", default=None,
      help="skip pre-filling the late-event queue (rate starts ~late_frac low)")
    a("--stats-every", type=float, help="seconds between stat lines (default 5)")
    a("--control-port", type=int, default=int(os.environ.get("SIM_CONTROL_PORT", "0")),
      help="serve GET /status and POST /surge/on|off on this port (0 = off)")
    return p


def main(argv=None):
    args = vars(build_parser().parse_args(argv))
    port = args.pop("control_port")
    cfg = SimConfig.from_env(**args)
    runner = Runner(cfg)
    install_signals(runner)
    if port:
        serve_control(runner, port)
        print(f"[sim] control: http://localhost:{port}/status  POST /surge/on  /surge/off")
    runner.run()


if __name__ == "__main__":
    main()
