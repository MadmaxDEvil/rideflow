# RideFlow – Step 1: Event simulator (New York City)

This step makes the live data for RideFlow.

| File | What it does |
|---|---|
| `simulator.py` | Creates the two live streams (`driver_location` and `ride_request`) and sends them to Kafka at 5,000 events per second, with GPS noise, late events and duplicate events. Where and how fast things happen comes from real NYC taxi trips. |
| `output.py` | Reads the streams back and shows you what is arriving: events per second, % late, % duplicates and some sample events. |
| `test_simulator.py` | Tests that check the rate, the late events, the duplicates, the GPS noise, the surge mode and the real-data shaping. |
| `stream_trips.py` | Sends the real TLC taxi trips from a parquet file into Kafka (topic `taxi_trips`) one row at a time, with a delay. |
| `prepare_data.py` | Reads a month of TLC trips and writes `nyc_profile.json` (busy zones, where trips go, speed per hour). |
| `reference_data.py` | Builds the batch reference data from the TLC file: `data/base_fares.csv` and `data/trip_history.parquet` (30 days of trips). |
| `nyc_zones.csv`, `nyc_h3_zones.csv`, `nyc_profile.json` | The 263 TLC taxi zones, the H3 resolution-8 zone map (1,058 cells → taxi zone), and the patterns learned from January 2026 yellow-taxi trips. |

`docker-compose.yml` starts Kafka (3 brokers).

## Real data (NYC TLC trip records)

Download a month from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
(we used `yellow_tripdata_2026-01.parquet`: 3,724,889 trips, 3,486,904 left after cleaning).

```bash
# Learn the city's patterns for the simulator (already done, result is in nyc_profile.json)
python prepare_data.py yellow_tripdata_2026-01.parquet

# Replay the real trips into Kafka, row by row
python stream_trips.py yellow_tripdata_2026-01.parquet                 # 10 trips/s (0.1 s delay)
python stream_trips.py yellow_tripdata_2026-01.parquet --delay 0.01    # 100 trips/s
python stream_trips.py yellow_tripdata_2026-01.parquet --speedup 60    # real timing, 60x faster
python stream_trips.py yellow_tripdata_2026-01.parquet --limit 5 --print   # look at 5 rows, no Kafka
```

## Reference data (batch)

All of it comes from the TLC file:

```bash
python reference_data.py yellow_tripdata_2026-01.parquet      # about 7 seconds
```

- **Zone map:** `nyc_h3_zones.csv` maps every H3 resolution-8 cell in NYC (1,058 cells) to its TLC taxi zone and borough.
- **Base fare per vehicle type:** `data/base_fares.csv`. "standard" is fitted on 2.2 million real metered fares:
  $2.23 + $1.57/km + $0.52/min. The others are multiples of it: shared ×0.75, comfort ×1.3, xl ×1.6, black ×2.2.
- **30 days of trip history:** `data/trip_history.parquet`, about 608,000 trips. Every trip copies a real
  trip (same weekday, time of day, pickup and drop zone, distance and duration) and adds rider, driver,
  vehicle type, H3 cells, surge, fare and status (92% completed, 5% cancelled by the rider, 3% by the driver).

What the simulator takes from the data:

- **Where requests start:** pickup zones are picked as often as in the real data (Upper East
  Side, Midtown, JFK and Penn Station are the busiest).
- **Where requests go:** the drop zone is picked from the real top 25 destinations of the pickup zone.
- **Where drivers are:** drivers are spread over Manhattan, Queens, Brooklyn and the Bronx in the
  same proportion as real pickups, and drive between real taxi zones.
- **How fast drivers go:** the real median taxi speed for each hour of the day
  (about 25 km/h at 5 AM, about 13 km/h in the afternoon).

## How to run it

```bash
pip install -r requirements.txt

# 1. Start Kafka
docker compose up -d

# 2. Start the simulator (5,000 events/s)
python simulator.py

# 3. In a second terminal, watch what arrives
python output.py
```

No Kafka? You can still see it work:

```bash
python simulator.py --sink print --rate 200 | python output.py --stdin
```

Run the tests:

```bash
pytest -v                                        # 25 tests, under a minute
KAFKA_BOOTSTRAP=localhost:9092 pytest -v         # adds the test that goes through Kafka
```

## The two streams

**driver_location**: every driver sends one ping every 3 seconds.

```json
{"event_id": "3e685fd9-…", "driver_id": "DRV-NY-4986037", "lat": 40.746887, "lon": -73.999581,
 "speed_kmph": 29.5, "status": "on_trip", "timestamp": "2026-12-12T06:17:13.977Z"}
```

`status` is `idle`, `on_trip` or `offline`.

**ride_request**

```json
{"event_id": "ec0e2ab5-…", "request_id": "95607ecb-…", "rider_id": "RDR-77713589",
 "pickup_lat": 40.757779, "pickup_lon": -73.995105, "drop_lat": 40.724101, "drop_lon": -74.009687,
 "vehicle_type": "xl", "timestamp": "2026-12-12T06:17:18.977Z"}
```

`vehicle_type` is `standard`, `shared`, `comfort`, `xl` or `black`.

- `timestamp` is when the event happened (UTC). A late event keeps its old timestamp.
- `event_id` is unique. A duplicate has the same `event_id`, so it can be removed later.
- Driver, rider and request IDs are made with Faker.
- Zones are H3 resolution 8. The stream processing step will turn each GPS point into a zone.

## How the simulator works

1. **Drivers.** At 5,000 events/s there are 13,235 drivers spread over Manhattan, Queens,
   Brooklyn and the Bronx. Each one drives between real taxi zones at the real speed for that
   hour. Drivers take trips, finish them, wait for the next one, go offline and come back.
2. **Ride requests.** About 490 per second, from and to zones picked like the real trips.
3. **Rate.** Every 0.1 s one group of drivers sends its ping (30 groups × 0.1 s = 3 s), and
   the right number of ride requests is added. The loop follows the real clock, so the rate
   stays at the target. `--rate` is the total for both streams, duplicates included.
4. **GPS noise.** Every position is moved a little (8 m on average). 0.2% of pings jump
   150–400 m, like a bad GPS fix between tall buildings.
5. **Late events.** 5% of events are held back and sent 5–60 s later, so they arrive out of
   order. Before starting, the simulator runs the last minute without sending anything, so
   the rate is right from the first second.
6. **Duplicates.** 2% of events are sent a second time, up to 2 s later.
7. **Surge (demo story).** A game ends at Madison Square Garden. Extra ride requests (250 per
   second) come from the H3 zone around the venue, and idle drivers nearby start driving
   there. Start it with `--surge-at 60` (after 60 s), or create a file named `SURGE_ON` while
   the simulator is running (delete it to stop).

## Options

| Option | Default | Meaning |
|---|---|---|
| `--rate` | 5000 | events per second, both streams together |
| `--late` | 0.05 | share of late events |
| `--dup` | 0.02 | share of duplicate events |
| `--gps-noise` | 8 | GPS noise in metres |
| `--surge-at` | off | start the surge after this many seconds |
| `--surge-for` | 300 | how long the surge lasts, in seconds |
| `--venue` | msg | `msg` (Madison Square Garden), `yankee` or `barclays` |
| `--duration` | forever | stop after this many seconds |
| `--sink` | kafka | `kafka`, `print` or `none` |
| `--bootstrap` | localhost:9092 | Kafka address |

## Tested results

We ran Kafka with 3 brokers, ran `python simulator.py --duration 150 --surge-at 70 --surge-for 40`
and read everything back from Kafka with `python output.py`:

| What | Result |
|---|---|
| Events per second, read back from Kafka | **5,052** (target 5,000) |
| driver_location / ride_request | about 4,500/s and 500/s |
| Late events | 5.0% (set to 5%) |
| Duplicates | 2.0% (set to 2%) |
| Requests near Madison Square Garden, per 15 s | about 1,450 normally, about 5,150 during the surge |
| Send errors | 0 |

`stream_trips.py` sent 5,300 real trips into `taxi_trips` with 0 errors.
All 25 tests pass (24 offline + 1 through Kafka).
