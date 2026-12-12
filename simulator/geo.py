"""New York City geography helpers: land polygons, demand hotspots, event venues, H3 zones.

The land polygons are deliberately coarse outlines of Manhattan, the Bronx and
Brooklyn + Queens (Staten Island is left out: it has almost no ride-hail demand
in the TLC data). They keep simulated drivers out of the Hudson, the East River
and the bays. Good enough for plausible movement; the stream ETL should use the
real H3 zone map.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

import h3
import numpy as np

H3_RES = 8
CITY = "New York City"
TIMEZONE = "America/New_York"

# (lat, lon) vertices of each land mass.
NYC_POLYGONS: dict[str, list[tuple[float, float]]] = {
    "manhattan": [
        (40.7010, -74.0170), (40.7090, -74.0185), (40.7300, -74.0130), (40.7520, -74.0090),
        (40.7700, -73.9940), (40.8000, -73.9720), (40.8300, -73.9530), (40.8550, -73.9390),
        (40.8780, -73.9260), (40.8730, -73.9110), (40.8340, -73.9340), (40.8100, -73.9330),
        (40.7960, -73.9290), (40.7750, -73.9430), (40.7580, -73.9590), (40.7420, -73.9720),
        (40.7280, -73.9720), (40.7100, -73.9770), (40.7050, -73.9990),
    ],
    "bronx": [
        (40.8700, -73.9060), (40.8350, -73.9310), (40.8050, -73.9290), (40.8020, -73.9150),
        (40.8050, -73.8800), (40.8150, -73.8300), (40.8100, -73.7900), (40.8600, -73.7900),
        (40.8800, -73.8000), (40.9050, -73.8300), (40.9150, -73.9050), (40.9000, -73.9150),
        (40.8850, -73.9200),
    ],
    "brooklyn_queens": [
        (40.7040, -73.9890), (40.6900, -74.0000), (40.6750, -74.0150), (40.6450, -74.0230),
        (40.6200, -74.0390), (40.6050, -74.0300), (40.5800, -74.0050), (40.5730, -73.9900),
        (40.5780, -73.9300), (40.5950, -73.8950), (40.6300, -73.8900), (40.6550, -73.8400),
        (40.6300, -73.8000), (40.6250, -73.7700), (40.6500, -73.7400), (40.7000, -73.7300),
        (40.7500, -73.7000), (40.7800, -73.7600), (40.7950, -73.7900), (40.7950, -73.8200),
        (40.7800, -73.8500), (40.7850, -73.8800), (40.7800, -73.9050), (40.7750, -73.9250),
        (40.7550, -73.9450), (40.7450, -73.9580), (40.7300, -73.9620), (40.7200, -73.9620),
        (40.7100, -73.9690),
    ],
}

_ALL = [p for poly in NYC_POLYGONS.values() for p in poly]
LAT_MIN = min(p[0] for p in _ALL)
LAT_MAX = max(p[0] for p in _ALL)
LON_MIN = min(p[1] for p in _ALL)
LON_MAX = max(p[1] for p in _ALL)

_POLYS = [(np.array([p[0] for p in poly]), np.array([p[1] for p in poly]))
          for poly in NYC_POLYGONS.values()]


@dataclass(frozen=True)
class Hotspot:
    name: str
    lat: float
    lon: float
    weight: float  # relative share of everyday demand


# Everyday demand centres, weighted roughly like TLC high-volume FHV pickups (Manhattan-heavy).
HOTSPOTS: list[Hotspot] = [
    Hotspot("Midtown / Times Sq", 40.7580, -73.9855, 1.6),
    Hotspot("Penn Station", 40.7506, -73.9935, 1.2),
    Hotspot("Grand Central", 40.7527, -73.9772, 1.2),
    Hotspot("Upper East Side", 40.7736, -73.9566, 1.2),
    Hotspot("Upper West Side", 40.7870, -73.9754, 1.0),
    Hotspot("Union Square", 40.7359, -73.9911, 1.0),
    Hotspot("Chelsea", 40.7465, -74.0014, 0.9),
    Hotspot("SoHo", 40.7233, -74.0030, 0.8),
    Hotspot("Financial District", 40.7075, -74.0113, 0.9),
    Hotspot("Lower East Side", 40.7150, -73.9843, 0.8),
    Hotspot("Harlem", 40.8116, -73.9465, 0.6),
    Hotspot("JFK Airport", 40.6413, -73.7781, 1.0),
    Hotspot("LaGuardia Airport", 40.7769, -73.8740, 0.9),
    Hotspot("Williamsburg", 40.7081, -73.9571, 0.8),
    Hotspot("Downtown Brooklyn", 40.6928, -73.9903, 0.7),
    Hotspot("Park Slope", 40.6710, -73.9814, 0.5),
    Hotspot("Astoria", 40.7644, -73.9235, 0.5),
    Hotspot("Long Island City", 40.7447, -73.9485, 0.5),
    Hotspot("Jackson Heights", 40.7557, -73.8831, 0.5),
    Hotspot("Fordham (Bronx)", 40.8615, -73.8904, 0.4),
]

# Demo story: the event ends and the crowd floods this venue's zone.
VENUES: dict[str, Hotspot] = {
    "msg": Hotspot("Madison Square Garden", 40.7505, -73.9934, 0.0),
    "yankee": Hotspot("Yankee Stadium", 40.8296, -73.9262, 0.0),
    "citi_field": Hotspot("Citi Field", 40.7571, -73.8458, 0.0),
    "barclays": Hotspot("Barclays Center", 40.6826, -73.9754, 0.0),
}
DEFAULT_VENUE = "msg"


# Bridges and tunnels between land masses: (from, to, entry lat/lon on `from`, exit lat/lon on `to`).
# Drivers crossing water are routed over the best of these instead of "swimming" a straight line.
_CROSSINGS_ONE_WAY = [
    ("manhattan", "brooklyn_queens", "Brooklyn Bridge", (40.7120, -74.0020), (40.6990, -73.9870)),
    ("manhattan", "brooklyn_queens", "Williamsburg Bridge", (40.7160, -73.9830), (40.7110, -73.9600)),
    ("manhattan", "brooklyn_queens", "Queensboro Bridge", (40.7610, -73.9640), (40.7520, -73.9400)),
    ("manhattan", "brooklyn_queens", "Queens-Midtown Tunnel", (40.7470, -73.9750), (40.7440, -73.9520)),
    ("manhattan", "brooklyn_queens", "RFK Bridge", (40.8000, -73.9350), (40.7760, -73.9200)),
    ("manhattan", "bronx", "Third Ave Bridge", (40.8040, -73.9360), (40.8100, -73.9270)),
    ("manhattan", "bronx", "Macombs Dam Bridge", (40.8270, -73.9400), (40.8300, -73.9280)),
    ("bronx", "brooklyn_queens", "RFK Bridge (Bronx)", (40.8080, -73.9150), (40.7760, -73.9200)),
    ("bronx", "brooklyn_queens", "Whitestone Bridge", (40.8250, -73.8280), (40.7900, -73.8250)),
    ("bronx", "brooklyn_queens", "Throgs Neck Bridge", (40.8150, -73.7950), (40.7900, -73.7900)),
]
LANDMASS_NAMES = list(NYC_POLYGONS)
CROSSINGS: dict[tuple[int, int], list[tuple[str, tuple, tuple]]] = {}
for _a, _b, _n, _e, _x in _CROSSINGS_ONE_WAY:
    ia, ib = LANDMASS_NAMES.index(_a), LANDMASS_NAMES.index(_b)
    CROSSINGS.setdefault((ia, ib), []).append((_n, _e, _x))
    CROSSINGS.setdefault((ib, ia), []).append((_n, _x, _e))


def landmass(lat, lon) -> np.ndarray:
    """Index into LANDMASS_NAMES for each point, -1 if in the water."""
    lat = np.atleast_1d(np.asarray(lat, dtype=float))
    lon = np.atleast_1d(np.asarray(lon, dtype=float))
    out = np.full(lat.shape, -1, dtype=np.int8)
    for i, (plat, plon) in enumerate(_POLYS):
        out[(out < 0) & _in_poly(lat, lon, plat, plon)] = i
    return out


def zone_of(lat: float, lon: float, res: int = H3_RES) -> str:
    """H3 cell id (res 8 by default) for a point."""
    return h3.latlng_to_cell(lat, lon, res)


def venue_zones(venue: Hotspot) -> frozenset[str]:
    """The venue's H3 cell plus its ring-1 neighbours (the crowd spills out of every exit)."""
    return frozenset(h3.grid_disk(zone_of(venue.lat, venue.lon), 1))


def _in_poly(lat, lon, plat, plon):
    inside = np.zeros(lat.shape, dtype=bool)
    n = len(plat)
    j = n - 1
    for i in range(n):
        yi, xi = plat[i], plon[i]
        yj, xj = plat[j], plon[j]
        cond = (yi > lat) != (yj > lat)
        with np.errstate(divide="ignore", invalid="ignore"):
            x_cross = (xj - xi) * (lat - yi) / (yj - yi) + xi
        inside ^= cond & (lon < x_cross)
        j = i
    return inside


def on_land(lat, lon):
    """Vectorised point-in-polygon (ray casting) over all NYC land masses."""
    lat = np.asarray(lat, dtype=float)
    lon = np.asarray(lon, dtype=float)
    inside = np.zeros(lat.shape, dtype=bool)
    for plat, plon in _POLYS:
        inside |= _in_poly(lat, lon, plat, plon)
    return inside


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance in km (vectorised)."""
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    return 6371.0088 * 2 * np.arcsin(np.sqrt(a))


KM_PER_DEG_LAT = 110.574


def km_per_deg_lon(lat: float = 40.75) -> float:
    return 111.320 * math.cos(math.radians(lat))


def offset_km(lat, lon, d_north_km, d_east_km):
    """Move a point by (north, east) kilometres (vectorised)."""
    lat = np.asarray(lat, dtype=float)
    new_lat = lat + np.asarray(d_north_km) / KM_PER_DEG_LAT
    new_lon = np.asarray(lon, dtype=float) + np.asarray(d_east_km) / (
        111.320 * np.cos(np.radians(lat))
    )
    return new_lat, new_lon


def sample_near(rng: np.random.Generator, lat: float, lon: float, sigma_km: float, n: int):
    """n points on land, normally distributed around (lat, lon)."""
    out_lat = np.empty(n)
    out_lon = np.empty(n)
    filled = 0
    tries = 0
    while filled < n:
        k = max(2 * (n - filled), 16)
        la, lo = offset_km(lat, lon, rng.normal(0, sigma_km, k), rng.normal(0, sigma_km, k))
        ok = on_land(la, lo)
        la, lo = la[ok], lo[ok]
        take = min(len(la), n - filled)
        out_lat[filled : filled + take] = la[:take]
        out_lon[filled : filled + take] = lo[:take]
        filled += take
        tries += 1
        if tries > 200:  # centre is offshore or sigma tiny: fall back to the centre
            out_lat[filled:] = lat
            out_lon[filled:] = lon
            break
    return out_lat, out_lon


def sample_uniform(rng: np.random.Generator, n: int):
    """n points uniformly on the land polygon."""
    out_lat = np.empty(n)
    out_lon = np.empty(n)
    filled = 0
    while filled < n:
        k = max(3 * (n - filled), 16)
        la = rng.uniform(LAT_MIN, LAT_MAX, k)
        lo = rng.uniform(LON_MIN, LON_MAX, k)
        ok = on_land(la, lo)
        la, lo = la[ok], lo[ok]
        take = min(len(la), n - filled)
        out_lat[filled : filled + take] = la[:take]
        out_lon[filled : filled + take] = lo[:take]
        filled += take
    return out_lat, out_lon


_HS_W = np.array([h.weight for h in HOTSPOTS])
HOTSPOT_PROBS = _HS_W / _HS_W.sum()


def sample_demand_points(rng: np.random.Generator, n: int, hotspot_share: float = 0.7,
                         sigma_km: float = 1.2):
    """Points drawn from the everyday demand surface: mostly around hotspots, some anywhere."""
    lat = np.empty(n)
    lon = np.empty(n)
    from_hot = rng.random(n) < hotspot_share
    idx = np.flatnonzero(from_hot)
    if len(idx):
        which = rng.choice(len(HOTSPOTS), size=len(idx), p=HOTSPOT_PROBS)
        for h_i in np.unique(which):
            sel = idx[which == h_i]
            h = HOTSPOTS[h_i]
            lat[sel], lon[sel] = sample_near(rng, h.lat, h.lon, sigma_km, len(sel))
    idx = np.flatnonzero(~from_hot)
    if len(idx):
        lat[idx], lon[idx] = sample_uniform(rng, len(idx))
    return lat, lon
