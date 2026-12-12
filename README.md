# RideFlow event simulator (New York City)

Step 1 of RideFlow: a Python simulator that produces the two live streams of a NYC ride-hailing
app into Kafka, at a configurable rate (5,000+ events/s), with realistic dirt in the data:
GPS noise, late / out-of-order events and duplicates. A **surge mode** floods one venue zone
(default **Madison Square Garden**) with ride requests for the demo story: *the game ends, the
crowd pours out, demand spikes, nearby drivers are pulled in*.

```
simulator ──► Kafka (3 brokers, RF 3, min ISR 2)
                ├─ driver_location   key = driver_id    6 partitions
                └─ ride_request      key = request_id   6 partitions
```

## Quick start

```bash
# 1. Kafka (3 brokers, KRaft) + the simulator at 5,000 events/s
docker compose up -d
docker compose logs -f simulator          # events/s, late, dup, surge every 5 s

# 2. Watch what actually lands in Kafka
pip install -r requirements.txt
python -m simulator.consumer --print 2    # live events/s, late %, dup %, out-of-order, venue requests

# 3. Demo: the game ends at Madison Square Garden
curl -X POST localhost:8088/surge/on      # flood the MSG zone (auto-off after 5 min)
curl localhost:8088/status                # counters as JSON
curl -X POST localhost:8088/surge/off
```

Running the simulator from a venv instead of Docker:

```bash
docker compose up -d kafka-1 kafka-2 kafka-3
python -m simulator --rate 5000 --control-port 8088
python -m simulator --sink stdout --rate 50 --duration 5     # eyeball events, no Kafka needed
python -m simulator --sink null --duration 30                # pure throughput benchmark
```

Kafka UI (optional): `docker compose --profile ui up -d` and open http://localhost:8080.

## Event schemas

`driver_location` (every driver pings every 3 s):

```json
{"event_id":"6bbb1803-…","driver_id":"DRV-NY-7558867","lat":40.734799,"lon":-73.975505,
 "speed_kmph":21.2,"status":"on_trip","timestamp":"2026-12-12T05:48:58.521Z"}
```

`ride_request`:

```json
{"event_id":"c80da53c-…","request_id":"841bb256-…","rider_id":"RDR-75063957",
 "pickup_lat":40.712127,"pickup_lon":-73.951263,"drop_lat":40.753359,"drop_lon":-73.927263,
 "vehicle_type":"comfort","timestamp":"2026-12-12T05:49:06.521Z"}
```

* `timestamp` is **event time** (ISO-8601 UTC, ms). Late events keep their original timestamp, so
  downstream jobs must use event-time windows with a watermark.
* `event_id` is unique per event; a **duplicate is byte-identical** to the original (same
  `event_id`, and for requests the same `request_id`), so it can be dropped by key.
* `status` ∈ `idle | on_trip | offline`; `vehicle_type` ∈ `standard | shared | comfort | xl | black`.
* Zones are **H3 resolution 8** (`simulator.geo.zone_of(lat, lon)`); the simulator does not add a
  zone field, the stream ETL computes it from the GPS ping.

## How it works

| Part | What it does |
|---|---|
| `simulator/geo.py` | Coarse land polygons for Manhattan, the Bronx and Brooklyn + Queens; 20 demand hotspots weighted like TLC pickups (Midtown, Penn, Grand Central, JFK, LGA, Williamsburg…); bridges/tunnels between boroughs; 4 surge venues; H3 res 8 helpers. |
| `simulator/fleet.py` | Vectorised (numpy) fleet. Drivers drive toward a destination at rush-hour-aware NYC speeds (slower 7–10 and 16–19 ET, faster at night), crossing rivers only over real bridges/tunnels. Idle drivers cruise or wait near hotspots, get trips (2–15 km), finish them, go offline and come back. |
| `simulator/core.py` | Each 100 ms tick: one phase bucket of drivers pings (so 3 s pings are spread evenly), Poisson ride requests, surge requests, and release of held-back late / duplicate events. Faker makes driver, rider and request ids. |
| `simulator/runner.py` | Real-time pacing against the wall clock, stats lines, HTTP control (`/status`, `/surge/on`, `/surge/off`), SIGUSR1 toggles surge. |
| `simulator/sinks.py` | Kafka (idempotent producer, `acks=all`, lz4, creates topics RF 3 / min ISR 2), stdout, file, null. |
| `simulator/consumer.py` | Console consumer that measures what arrived: events/s per topic, late %, dup %, out-of-order count, venue-zone requests. |

### Rate

`--rate` is the total events/s across both topics, **duplicates included**. The fleet size is
derived from it: `drivers = rate × (1 − request_share) × 3 s` (never below `--min-drivers 2000`),
the rest are ride requests. At the default 5,000 ev/s that is **13,236 drivers (≈4,410 pings/s)
+ ≈490 requests/s**. Surge adds `--surge-rps` (default 250) requests/s on top.

Late events are held back up to 60 s, so the simulator pre-runs ("warm-up") the last minute
before it starts sending; the rate is on target from the first second instead of ramping up.

### Data-quality faults (all configurable)

| Fault | Default | Flag |
|---|---|---|
| GPS jitter | 8 m (1σ) | `--gps-noise-m` |
| GPS multipath jumps (150–400 m) | 0.2 % of pings | `--gps-outlier-frac` |
| Late / out-of-order events, 5–60 s old on arrival | 5 % | `--late-frac`, `--late-min-s`, `--late-max-s` |
| Duplicates, re-sent within 2 s | 2 % | `--dup-frac` |

### Surge mode (demo story)

`--surge` (start on), `--surge-at 120` (switch on after 2 min), `POST /surge/on`, or
`docker compose kill -s USR1 simulator`. While on:

* `--surge-rps` extra requests/s are picked up within ~300 m of the venue (its H3 cell and ring-1
  neighbours), heading home across all boroughs, with more XL rides (groups).
* Idle drivers within 6 km start heading to the venue (`--surge-pull`, share per minute), so the
  supply side reacts too.
* Venue: `--surge-venue msg | yankee | citi_field | barclays` (default `msg`).

Every flag also works as an env var: `SIM_RATE=8000`, `SIM_LATE_FRAC=0.1`, `SIM_SURGE_VENUE=yankee`…
Run `python -m simulator --help` for the full list.

## Tests

```bash
pip install -r requirements-dev.txt
pytest                                                    # 38 tests, ~2 min
KAFKA_BOOTSTRAP=localhost:9092 pytest tests/test_kafka_integration.py   # end to end through Kafka
```

| File | Proves |
|---|---|
| `test_rate.py` | 5,000 and 2,000 ev/s in real time within 3 %, generator keeps up with the clock; steady-state rate and topic mix on a synthetic clock |
| `test_faults.py` | late fraction ≈ configured, lateness within 5–60 s, out-of-order per driver, duplicate fraction ≈ configured, duplicates byte-identical and within 2 s, faults can be switched off |
| `test_data.py` | schemas, all points in NYC (≥ 99 % on land), ≥ 2,000 drivers each pinging exactly every 3 s, status mix, plausible speeds, GPS noise magnitude and outliers, unique Faker ids, H3 res 8 |
| `test_surge.py` | scheduled surge floods the venue zone (> 5× normal) and switches off; all 4 venues; drivers pulled toward the venue |
| `test_consumer.py` | consumer stats flag late, duplicate and out-of-order events |
| `test_kafka_integration.py` | 10 s at 5,000 ev/s into a real 3-broker Kafka: every event arrives, no producer errors, only the deliberate duplicates |

## Measured locally

10-minute run on a 4-core Linux box, `docker compose up -d` (3 Kafka brokers + simulator at the
default 5,000 ev/s), measured independently by `python -m simulator.consumer --every 30` reading
back from Kafka. Surge at Madison Square Garden switched on at minute 6 via `POST /surge/on` and
off two minutes later.

| Metric (consumer side, 600 s) | Value |
|---|---|
| events received | 3,032,912 |
| average rate | **5,050 ev/s** (4,988–5,027 per 30 s window outside surge, ≈5,250 during surge) |
| driver_location / ride_request | ≈4,500/s / ≈500/s (≈750/s during surge) |
| late (timestamp > 3 s old on arrival) | 5.0 % (configured 5 %), max ≈61 s |
| duplicates (event_id seen before) | 2.0 % (configured 2 %) |
| requests from the MSG zone per 30 s | ≈1,650 normally → ≈9,300 in surge (5.6×) |
| producer errors | 0 |
| simulator lag behind wall clock | ≈20 ms |
