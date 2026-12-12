"""
RideFlow event simulator - New York City
========================================

Sends two live streams into Kafka:

  driver_location : driver_id, lat, lon, speed_kmph, status, timestamp
                    every driver sends one ping every 3 seconds
  ride_request    : request_id, rider_id, pickup/drop lat/lon, vehicle_type, timestamp

To make the data look like the real world (and to test the pipeline), it also adds:

  * GPS noise          - every position is a few metres off, a few are 150-400 m off
  * late events        - some events arrive 5-60 s after they happened (out of order)
  * duplicate events   - some events are sent twice (same event_id)
  * surge mode         - a game ends at Madison Square Garden and that H3 zone
                         floods with ride requests; nearby idle drivers head there

Run it:
  python simulator.py                          # 5,000 events/s into Kafka on localhost:9092
  python simulator.py --rate 2000 --duration 60
  python simulator.py --surge-at 60            # surge starts after 1 minute
  python simulator.py --sink print --rate 20   # no Kafka needed, prints events

During a run you can switch surge on/off by creating/deleting a file named SURGE_ON
in the folder you started the simulator from.
"""

import argparse
import heapq
import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone

import h3
from faker import Faker

DRIVER_TOPIC = "driver_location"
REQUEST_TOPIC = "ride_request"
H3_RES = 8  # zone size used everywhere in RideFlow

# ---------------------------------------------------------------------------
# New York City map data
# ---------------------------------------------------------------------------

# Busy places where trips start and end: (name, lat, lon, how busy).
# Grouped by borough so drivers do not drive straight across a river.
HOTSPOTS = {
    "manhattan": [
        ("Times Square", 40.7580, -73.9855, 16),
        ("Penn Station", 40.7506, -73.9935, 12),
        ("Grand Central", 40.7527, -73.9772, 12),
        ("Upper East Side", 40.7736, -73.9566, 12),
        ("Upper West Side", 40.7870, -73.9754, 10),
        ("Union Square", 40.7359, -73.9911, 10),
        ("Chelsea", 40.7465, -74.0014, 9),
        ("SoHo", 40.7233, -74.0030, 8),
        ("Financial District", 40.7075, -74.0090, 9),
        ("Lower East Side", 40.7170, -73.9870, 8),
        ("Harlem", 40.8116, -73.9465, 6),
    ],
    "brooklyn_queens": [
        ("JFK Airport", 40.6413, -73.7781, 10),
        ("LaGuardia Airport", 40.7740, -73.8720, 9),
        ("Williamsburg", 40.7110, -73.9530, 8),
        ("Downtown Brooklyn", 40.6928, -73.9850, 7),
        ("Park Slope", 40.6710, -73.9814, 5),
        ("Astoria", 40.7644, -73.9180, 5),
        ("Long Island City", 40.7447, -73.9400, 5),
        ("Jackson Heights", 40.7557, -73.8831, 5),
    ],
    "bronx": [
        ("Fordham", 40.8615, -73.8904, 4),
        ("Yankee Stadium area", 40.8270, -73.9200, 3),
        ("Parkchester", 40.8370, -73.8600, 3),
    ],
}

# Where a big game can end (demo story). Default: Madison Square Garden.
VENUES = {
    "msg": ("Madison Square Garden", 40.7505, -73.9934, "manhattan"),
    "yankee": ("Yankee Stadium", 40.8296, -73.9262, "bronx"),
    "barclays": ("Barclays Center", 40.6826, -73.9754, "brooklyn_queens"),
}

# Rough box around the city, used for sanity checks in the tests.
NYC_BOX = {"lat_min": 40.56, "lat_max": 40.92, "lon_min": -74.05, "lon_max": -73.70}

VEHICLE_TYPES = ["standard", "shared", "comfort", "xl", "black"]
VEHICLE_WEIGHTS = [50, 10, 18, 14, 8]
SURGE_VEHICLE_WEIGHTS = [42, 8, 17, 25, 8]  # groups leaving a game take more XLs

KM_PER_DEG_LAT = 111.0
KM_PER_DEG_LON = 111.0 * math.cos(math.radians(40.75))


def distance_km(lat1, lon1, lat2, lon2):
    """Straight-line distance. A flat approximation is fine inside one city."""
    dy = (lat2 - lat1) * KM_PER_DEG_LAT
    dx = (lon2 - lon1) * KM_PER_DEG_LON
    return math.hypot(dx, dy)


def move_point(lat, lon, north_km, east_km):
    return lat + north_km / KM_PER_DEG_LAT, lon + east_km / KM_PER_DEG_LON


def to_iso(epoch_seconds):
    """1765518000.123 -> '2025-12-12T05:40:00.123Z'"""
    dt = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def zone_of(lat, lon):
    """H3 resolution 8 zone id of a point."""
    return h3.latlng_to_cell(lat, lon, H3_RES)


def traffic_factor(epoch_seconds):
    """NYC traffic: slow in rush hour, fast at night. (New York is UTC-5.)"""
    hour = (datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).hour - 5) % 24
    if hour < 6:
        return 1.5
    if 7 <= hour < 10 or 16 <= hour < 19:
        return 0.7
    return 1.0


# ---------------------------------------------------------------------------
# Drivers
# ---------------------------------------------------------------------------

class Driver:
    def __init__(self, driver_id, borough, rng):
        self.id = driver_id
        self.borough = borough
        self.rng = rng
        self.lat, self.lon = self.random_spot()
        self.status = rng.choices(["on_trip", "idle", "offline"], weights=[50, 40, 10])[0]
        self.dest_lat, self.dest_lon = self.random_spot()
        self.speed = 0.0
        self.parked = rng.random() < 0.35  # some idle drivers wait instead of cruising

    def random_spot(self, spread_km=0.5):
        """A random point near one of this borough's hotspots."""
        name, lat, lon, _ = self.rng.choices(HOTSPOTS[self.borough],
                                             weights=[h[3] for h in HOTSPOTS[self.borough]])[0]
        return move_point(lat, lon, self.rng.gauss(0, spread_km), self.rng.gauss(0, spread_km))

    def start_trip(self):
        self.status = "on_trip"
        self.parked = False
        for _ in range(5):  # trips are at least 1.5 km
            self.dest_lat, self.dest_lon = self.random_spot()
            if distance_km(self.lat, self.lon, self.dest_lat, self.dest_lon) > 1.5:
                break

    def move(self, seconds, now, surge_venue=None):
        """Advance this driver by `seconds` of real time."""
        rng = self.rng

        # 1. Status changes (small chance every ping)
        if self.status == "idle":
            r = rng.random()
            if r < seconds / 240:              # gets a trip after ~4 minutes idle
                self.start_trip()
            elif r < seconds / 240 + seconds / 14400:  # goes offline after ~4 hours
                self.status = "offline"
        elif self.status == "offline" and rng.random() < seconds / 1500:  # ~25 min break
            self.status = "idle"
            self.dest_lat, self.dest_lon = self.random_spot()

        # 2. Surge: idle drivers within 5 km head to the venue (25% of them per minute)
        if surge_venue and self.status == "idle":
            _, v_lat, v_lon, _ = surge_venue
            if distance_km(self.lat, self.lon, v_lat, v_lon) < 5 and rng.random() < 0.25 * seconds / 60:
                self.dest_lat, self.dest_lon = move_point(v_lat, v_lon, rng.gauss(0, 0.2), rng.gauss(0, 0.2))
                self.parked = False

        # 3. Speed in km/h
        if self.status == "offline" or (self.status == "idle" and self.parked):
            target = 0.0
        elif rng.random() < 0.12:              # red light / jam
            target = rng.uniform(0, 4)
        elif self.status == "on_trip":
            target = rng.gauss(20, 6) * traffic_factor(now)
        else:
            target = rng.gauss(12, 4) * traffic_factor(now)
        target = min(max(target, 0.0), 65.0)
        self.speed = 0.5 * self.speed + 0.5 * target   # no 0 -> 60 jumps

        # 4. Move toward the destination. Streets are not straight, so real progress
        #    is about 1/1.35 of the distance driven.
        step = self.speed * seconds / 3600 / 1.35
        left = distance_km(self.lat, self.lon, self.dest_lat, self.dest_lon)
        if left <= max(step, 0.02):
            self.lat, self.lon = self.dest_lat, self.dest_lon
            if self.status == "on_trip":       # dropped the rider off
                self.status = "idle"
                self.parked = rng.random() < 0.35
            self.dest_lat, self.dest_lon = self.random_spot()
        elif step > 0:
            f = step / left
            self.lat += (self.dest_lat - self.lat) * f
            self.lon += (self.dest_lon - self.lon) * f


# ---------------------------------------------------------------------------
# The simulator: builds the events for each 100 ms tick
# ---------------------------------------------------------------------------

class Simulator:
    TICK = 0.1           # seconds per tick
    PING_EVERY = 3.0     # each driver pings every 3 s

    def __init__(self, rate=5000, late_frac=0.05, dup_frac=0.02, gps_noise_m=8.0,
                 gps_outlier_frac=0.002, late_min_s=5.0, late_max_s=60.0,
                 surge_venue="msg", surge_rps=250, min_drivers=2000, drivers=None, seed=42):
        self.rng = random.Random(seed)
        self.fake = Faker("en_US")
        self.fake.seed_instance(seed)

        self.late_frac = late_frac
        self.dup_frac = dup_frac
        self.gps_noise_m = gps_noise_m
        self.gps_outlier_frac = gps_outlier_frac
        self.late_min_s = late_min_s
        self.late_max_s = late_max_s
        self.surge_rps = surge_rps
        self.venue = VENUES[surge_venue]
        self.venue_zones = set(h3.grid_disk(zone_of(self.venue[1], self.venue[2]), 1))
        self.surge_on = False

        # How many drivers and requests per second give the target rate?
        # Duplicates count toward the rate, so the "real" events are rate / (1 + dup_frac).
        # 90% of real events are driver pings, 10% ride requests (at least 2,000 drivers).
        real = rate / (1 + dup_frac)
        if drivers is None:
            drivers = max(min_drivers, round(real * 0.9 * self.PING_EVERY))
        self.requests_per_s = max(0.0, real - drivers / self.PING_EVERY)

        # Faker makes the ids. Drivers are spread over the boroughs like the demand is.
        boroughs = self.rng.choices(["manhattan", "brooklyn_queens", "bronx"],
                                    weights=[60, 33, 7], k=drivers)
        ids = set()
        while len(ids) < drivers:
            ids.add(self.fake.bothify("DRV-NY-#######"))
        self.drivers = [Driver(i, b, self.rng) for i, b in zip(sorted(ids), boroughs)]
        self.rng.shuffle(self.drivers)
        self.riders = [self.fake.bothify("RDR-########") for _ in range(20000)]

        # Drivers are split into 30 groups; one group pings each tick (30 x 0.1 s = 3 s).
        self.groups = int(round(self.PING_EVERY / self.TICK))
        self.tick_no = 0
        self.request_carry = 0.0
        self.surge_carry = 0.0
        self.waiting = []      # heap of (send_at, n, topic, key, json, is_late, is_dup)
        self.counter = 0
        self.stats = {"sent": 0, DRIVER_TOPIC: 0, REQUEST_TOPIC: 0, "late": 0, "dup": 0}

    # -- one tick ------------------------------------------------------------
    def tick(self, now):
        """Return the list of (topic, key, json_string) to send at time `now`."""
        out = []

        # 1. Driver pings for this group
        group = self.tick_no % self.groups
        venue = self.venue if self.surge_on else None
        for d in self.drivers[group::self.groups]:
            d.move(self.PING_EVERY, now, venue)
            lat, lon = self.add_gps_noise(d.lat, d.lon)
            speed = max(0.0, d.speed + self.rng.gauss(0, 1.5)) if d.speed > 0 else 0.0
            event = {
                "event_id": str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
                "driver_id": d.id,
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "speed_kmph": round(speed, 1),
                "status": d.status,
                "timestamp": to_iso(now),
            }
            self.send_or_hold(out, now, DRIVER_TOPIC, d.id, event)

        # 2. Normal ride requests (fractions carry over so the long-run rate is exact)
        self.request_carry += self.requests_per_s * self.TICK
        while self.request_carry >= 1:
            self.request_carry -= 1
            self.send_or_hold(out, now, REQUEST_TOPIC, *self.new_request(now, surge=False))

        # 3. Surge: extra requests from the venue's H3 zone
        if self.surge_on:
            self.surge_carry += self.surge_rps * self.TICK
            while self.surge_carry >= 1:
                self.surge_carry -= 1
                self.send_or_hold(out, now, REQUEST_TOPIC, *self.new_request(now, surge=True))

        # 4. Late events and duplicates whose time has come
        while self.waiting and self.waiting[0][0] <= now:
            _, _, topic, key, value, is_late, is_dup = heapq.heappop(self.waiting)
            out.append((topic, key, value))
            self.stats["late"] += is_late
            self.stats["dup"] += is_dup

        for topic, _, _ in out:
            self.stats[topic] += 1
        self.stats["sent"] += len(out)
        self.tick_no += 1
        return out

    def add_gps_noise(self, lat, lon):
        sigma_km = self.gps_noise_m / 1000
        north, east = self.rng.gauss(0, sigma_km), self.rng.gauss(0, sigma_km)
        if self.rng.random() < self.gps_outlier_frac:   # bad GPS fix (tall buildings)
            angle = self.rng.uniform(0, 2 * math.pi)
            jump = self.rng.uniform(0.15, 0.4)
            north += jump * math.cos(angle)
            east += jump * math.sin(angle)
        return move_point(lat, lon, north, east)

    def new_request(self, now, surge):
        if surge:
            # Pickup inside the venue's H3 cell or one of its 6 neighbours.
            cell = self.rng.choice(sorted(self.venue_zones))
            c_lat, c_lon = h3.cell_to_latlng(cell)
            p_lat, p_lon = move_point(c_lat, c_lon, self.rng.gauss(0, 0.1), self.rng.gauss(0, 0.1))
            weights = SURGE_VEHICLE_WEIGHTS
        else:
            p_lat, p_lon = self.random_hotspot_point()
            weights = VEHICLE_WEIGHTS
        for _ in range(5):  # nobody books a ride under 1 km
            d_lat, d_lon = self.random_hotspot_point()
            if distance_km(p_lat, p_lon, d_lat, d_lon) > 1:
                break
        request_id = self.fake.uuid4()
        event = {
            "event_id": str(uuid.UUID(int=self.rng.getrandbits(128), version=4)),
            "request_id": request_id,
            "rider_id": self.rng.choice(self.riders),
            "pickup_lat": round(p_lat, 6),
            "pickup_lon": round(p_lon, 6),
            "drop_lat": round(d_lat, 6),
            "drop_lon": round(d_lon, 6),
            "vehicle_type": self.rng.choices(VEHICLE_TYPES, weights=weights)[0],
            "timestamp": to_iso(now),
        }
        return request_id, event

    def random_hotspot_point(self):
        borough = self.rng.choices(list(HOTSPOTS), weights=[60, 33, 7])[0]
        spots = HOTSPOTS[borough]
        _, lat, lon, _ = self.rng.choices(spots, weights=[s[3] for s in spots])[0]
        return move_point(lat, lon, self.rng.gauss(0, 0.6), self.rng.gauss(0, 0.6))

    def send_or_hold(self, out, now, topic, key, event):
        """Send now, or hold back as a late event; maybe also queue a duplicate."""
        value = json.dumps(event)
        late = self.rng.random() < self.late_frac
        send_at = now
        if late:
            send_at = now + self.rng.uniform(self.late_min_s, self.late_max_s)
            self.hold(send_at, topic, key, value, is_late=True, is_dup=False)
        else:
            out.append((topic, key, value))
        if self.rng.random() < self.dup_frac:   # same bytes again, up to 2 s later
            self.hold(send_at + self.rng.uniform(0.05, 2.0), topic, key, value,
                      is_late=late, is_dup=True)

    def hold(self, send_at, topic, key, value, is_late, is_dup):
        self.counter += 1
        heapq.heappush(self.waiting, (send_at, self.counter, topic, key, value, is_late, is_dup))

    def warm_up(self, now):
        """Simulate the last minute without sending anything.

        Late events wait up to 60 s before they are sent. Without a warm-up the first
        minute would be ~5% below the target rate while that queue fills up.
        """
        span = self.late_max_s + 2
        steps = int(span / self.TICK)
        for i in range(steps):
            self.tick(now - span + i * self.TICK)
        self.stats = {k: 0 for k in self.stats}


# ---------------------------------------------------------------------------
# Where the events go
# ---------------------------------------------------------------------------

class KafkaOutput:
    def __init__(self, bootstrap):
        from confluent_kafka import Producer
        self.create_topics(bootstrap)
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",               # do not lose data if one broker dies
            "enable.idempotence": True,  # Kafka itself adds no extra duplicates
            "compression.type": "lz4",
            "linger.ms": 20,
        })
        self.errors = 0

    def create_topics(self, bootstrap):
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": bootstrap})
        meta = admin.list_topics(timeout=30)
        replicas = min(3, len(meta.brokers))
        new = [NewTopic(t, num_partitions=6, replication_factor=replicas,
                        config={"min.insync.replicas": str(min(2, replicas))})
               for t in (DRIVER_TOPIC, REQUEST_TOPIC) if t not in meta.topics]
        for topic, future in (admin.create_topics(new).items() if new else []):
            try:
                future.result()
                print(f"created topic {topic}")
            except Exception as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    raise

    def on_delivery(self, err, msg):
        if err:
            self.errors += 1

    def send(self, topic, key, value):
        while True:
            try:
                self.producer.produce(topic, key=key, value=value, on_delivery=self.on_delivery)
                return
            except BufferError:          # local queue full, wait a moment
                self.producer.poll(0.05)

    def flush(self):
        self.producer.poll(0)

    def close(self):
        self.producer.flush(30)


class PrintOutput:
    errors = 0

    def send(self, topic, key, value):
        print(f"{topic}\t{value}", flush=False)

    def flush(self):
        pass

    def close(self):
        pass


class NoOutput:
    errors = 0

    def send(self, topic, key, value):
        pass

    def flush(self):
        pass

    def close(self):
        pass


# ---------------------------------------------------------------------------
# Main loop: keeps the simulator in step with the wall clock
# ---------------------------------------------------------------------------

def run(sim, output, duration=None, surge_at=None, surge_for=300, stats_every=5.0, log=print):
    log(f"{len(sim.drivers)} drivers ({len(sim.drivers) / 3:.0f} pings/s) + "
        f"{sim.requests_per_s:.0f} requests/s, late {sim.late_frac:.0%}, "
        f"duplicates {sim.dup_frac:.0%}, GPS noise {sim.gps_noise_m} m")

    t = time.time()
    sim.warm_up(t)
    start = time.time()
    # Warm-up took a few seconds of real time; move the waiting events along with it.
    sim.waiting = [(item[0] + (start - t),) + item[1:] for item in sim.waiting]
    heapq.heapify(sim.waiting)

    k = 0
    next_stats = start + stats_every
    last_sent, last_time = 0, start
    surge_until = None
    try:
        while duration is None or k * sim.TICK < duration:
            scheduled = start + k * sim.TICK
            wait = scheduled - time.time()
            if wait > 0:
                time.sleep(wait)
            k += 1

            # Surge on/off: by schedule, or by the SURGE_ON file
            elapsed = scheduled - start
            want = os.path.exists("SURGE_ON")
            if surge_at is not None and elapsed >= surge_at and surge_until is None:
                surge_until = scheduled + surge_for
            if surge_until is not None and scheduled < surge_until:
                want = True
            if want != sim.surge_on:
                sim.surge_on = want
                log(f"surge {'ON' if want else 'OFF'} at {sim.venue[0]}")

            for topic, key, value in sim.tick(scheduled):
                output.send(topic, key, value)
            output.flush()

            now = time.time()
            if now >= next_stats:
                s = sim.stats
                rate = (s["sent"] - last_sent) / (now - last_time)
                last_sent, last_time = s["sent"], now
                next_stats += stats_every
                log(f"{now - start:6.0f}s  {rate:6.0f} events/s  sent={s['sent']}  "
                    f"drivers={s[DRIVER_TOPIC]}  requests={s[REQUEST_TOPIC]}  late={s['late']}  "
                    f"dup={s['dup']}  surge={'ON' if sim.surge_on else 'off'}")
    except KeyboardInterrupt:
        pass
    finally:
        output.close()

    seconds = k * sim.TICK
    result = dict(sim.stats, seconds=round(seconds, 1),
                  events_per_s=round(sim.stats["sent"] / max(seconds, 1e-9), 1),
                  errors=output.errors)
    log(f"done: {result}")
    return result


def main():
    p = argparse.ArgumentParser(description="RideFlow NYC event simulator")
    p.add_argument("--rate", type=float, default=5000, help="events per second, both topics (default 5000)")
    p.add_argument("--late", type=float, default=0.05, help="share of late events (default 0.05)")
    p.add_argument("--dup", type=float, default=0.02, help="share of duplicate events (default 0.02)")
    p.add_argument("--gps-noise", type=float, default=8.0, help="GPS noise in metres (default 8)")
    p.add_argument("--surge-at", type=float, help="start surge after this many seconds")
    p.add_argument("--surge-for", type=float, default=300, help="surge length in seconds (default 300)")
    p.add_argument("--venue", choices=list(VENUES), default="msg", help="surge venue (default msg)")
    p.add_argument("--duration", type=float, help="stop after this many seconds")
    p.add_argument("--sink", choices=["kafka", "print", "none"], default="kafka")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()

    sim = Simulator(rate=a.rate, late_frac=a.late, dup_frac=a.dup, gps_noise_m=a.gps_noise,
                    surge_venue=a.venue, seed=a.seed)
    if a.sink == "kafka":
        output = KafkaOutput(a.bootstrap)
    elif a.sink == "print":
        output = PrintOutput()
    else:
        output = NoOutput()
    # With --sink print the events go to stdout, so status lines go to stderr.
    import sys
    log = (lambda m: print(m, file=sys.stderr, flush=True)) if a.sink == "print" else print
    run(sim, output, duration=a.duration, surge_at=a.surge_at, surge_for=a.surge_for, log=log)


if __name__ == "__main__":
    main()
