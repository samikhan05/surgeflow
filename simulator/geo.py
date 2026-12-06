"""
SurgeFlow - zone shapes and map geometry (shared by the simulator and the dashboard)

Each zone in config.py only has a centre point. To draw real zone AREAS on the map we give every
zone the part of the city that is closer to its centre than to any other centre (a "Voronoi cell"),
cut to a maximum radius (radius_km in config.ZONES). So neighbouring zones touch but never overlap.

The simulator uses random_point() to put drivers and riders inside their zone, so what the map
shows matches the zone in the event.

Distances are computed on a flat local map in km (fine for a city of 30 km).
"""

import math
import random

from config import ROAD_FACTOR, ZONE_NAMES, ZONES

# ---- flat local coordinates (km) around the city centre ----
LAT0 = sum(ZONES[z]["lat"] for z in ZONE_NAMES) / len(ZONE_NAMES)
LON0 = sum(ZONES[z]["lon"] for z in ZONE_NAMES) / len(ZONE_NAMES)
KM_PER_DEG_LAT = 110.57
KM_PER_DEG_LON = 111.32 * math.cos(math.radians(LAT0))
CIRCLE_POINTS = 48          # corners of the circle that a zone cell is cut from


def to_xy(lat, lon):
    return (lon - LON0) * KM_PER_DEG_LON, (lat - LAT0) * KM_PER_DEG_LAT


def to_latlon(x, y):
    return LAT0 + y / KM_PER_DEG_LAT, LON0 + x / KM_PER_DEG_LON


def _clip(poly, a, b, c):
    """Keep the part of polygon 'poly' where a*x + b*y <= c (one straight cut)."""
    out = []
    for i, p in enumerate(poly):
        q = poly[(i + 1) % len(poly)]
        p_in = a * p[0] + b * p[1] <= c
        q_in = a * q[0] + b * q[1] <= c
        if p_in:
            out.append(p)
        if p_in != q_in:                                     # edge crosses the cut line
            t = (c - a * p[0] - b * p[1]) / (a * (q[0] - p[0]) + b * (q[1] - p[1]))
            out.append((p[0] + t * (q[0] - p[0]), p[1] + t * (q[1] - p[1])))
    return out


def _cell(zone):
    """Zone area: circle of radius_km around the centre, cut by the half-way line to every other zone."""
    cx, cy = to_xy(ZONES[zone]["lat"], ZONES[zone]["lon"])
    r = ZONES[zone]["radius_km"]
    poly = [(cx + r * math.cos(2 * math.pi * k / CIRCLE_POINTS), cy + r * math.sin(2 * math.pi * k / CIRCLE_POINTS))
            for k in range(CIRCLE_POINTS)]
    for other in ZONE_NAMES:
        if other == zone:
            continue
        ox, oy = to_xy(ZONES[other]["lat"], ZONES[other]["lon"])
        # points closer to our centre than to the other one: 2(o-c).p <= |o|^2 - |c|^2
        poly = _clip(poly, 2 * (ox - cx), 2 * (oy - cy), ox * ox + oy * oy - cx * cx - cy * cy)
    return poly


def _bisector_km(zone):
    """Distance from a zone centre to its nearest border with another zone."""
    c = to_xy(ZONES[zone]["lat"], ZONES[zone]["lon"])
    return min(math.dist(c, to_xy(ZONES[o]["lat"], ZONES[o]["lon"])) / 2 for o in ZONE_NAMES if o != zone)


_CELLS_XY = {z: _cell(z) for z in ZONE_NAMES}

# Polygon per zone as [[lon, lat], ...] (the format pydeck's PolygonLayer wants)
ZONE_POLYGONS = {z: [[round(to_latlon(x, y)[1], 6), round(to_latlon(x, y)[0], 6)] for x, y in cell]
                 for z, cell in _CELLS_XY.items()}

# Drivers park and riders appear within this distance of the zone centre: always inside the zone
SPOT_RADIUS_KM = {z: min(0.5 * ZONES[z]["radius_km"], 0.85 * _bisector_km(z)) for z in ZONE_NAMES}


def random_point(zone, rng=random):
    """Random (lat, lon) inside the zone (uniform over a disc around the centre)."""
    r = SPOT_RADIUS_KM[zone] * math.sqrt(rng.random())
    angle = rng.random() * 2 * math.pi
    x, y = to_xy(ZONES[zone]["lat"], ZONES[zone]["lon"])
    lat, lon = to_latlon(x + r * math.cos(angle), y + r * math.sin(angle))
    return round(lat, 6), round(lon, 6)


def interpolate(start, end, frac):
    """Point a fraction 'frac' (0..1) of the way from start=(lat, lon) to end=(lat, lon)."""
    frac = min(1.0, max(0.0, frac))
    return start[0] + (end[0] - start[0]) * frac, start[1] + (end[1] - start[1]) * frac


def haversine_km(lat1, lon1, lat2, lon2):
    """Straight-line distance between two points on Earth in km."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(h))


def road_km(lat1, lon1, lat2, lon2):
    """Road distance: roads are about ROAD_FACTOR (1.35) times longer than the straight line."""
    return haversine_km(lat1, lon1, lat2, lon2) * ROAD_FACTOR


def zone_at(lat, lon):
    """Name of the zone that contains the point, or the nearest zone centre if outside all zones."""
    for z in ZONE_NAMES:
        if point_in_zone(lat, lon, z):
            return z
    return min(ZONE_NAMES, key=lambda z: haversine_km(lat, lon, ZONES[z]["lat"], ZONES[z]["lon"]))


def point_in_zone(lat, lon, zone):
    """True if the point lies inside the zone's area (used by the tests)."""
    x, y = to_xy(lat, lon)
    poly = _CELLS_XY[zone]
    inside = False
    for i, p in enumerate(poly):
        q = poly[(i + 1) % len(poly)]
        if (p[1] > y) != (q[1] > y) and x < p[0] + (y - p[1]) * (q[0] - p[0]) / (q[1] - p[1]):
            inside = not inside
    return inside
