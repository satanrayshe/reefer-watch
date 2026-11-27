"""Small geometry helpers. Distances are great-circle (straight-line) distances."""

from __future__ import annotations

import math

EARTH_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_KM * math.asin(min(1.0, math.sqrt(a)))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


class Polyline:
    """A route as a list of (lat, lon) points, addressable by distance travelled."""

    def __init__(self, points: list[tuple[float, float]]):
        if len(points) < 2:
            raise ValueError("a route needs at least two points")
        self.points = points
        self.cum = [0.0]
        for a, b in zip(points, points[1:]):
            self.cum.append(self.cum[-1] + haversine_km(a[0], a[1], b[0], b[1]))
        self.length_km = self.cum[-1]

    def at(self, km: float) -> tuple[float, float, float]:
        """Return (lat, lon, heading_deg) at `km` along the route, clamped to its ends."""
        km = max(0.0, min(self.length_km, km))
        for i in range(1, len(self.cum)):
            if km <= self.cum[i] or i == len(self.cum) - 1:
                a, b = self.points[i - 1], self.points[i]
                seg = self.cum[i] - self.cum[i - 1]
                f = 0.0 if seg == 0 else (km - self.cum[i - 1]) / seg
                lat = a[0] + (b[0] - a[0]) * f
                lon = a[1] + (b[1] - a[1]) * f
                return lat, lon, bearing_deg(a[0], a[1], b[0], b[1])
        raise AssertionError("unreachable")


def zone_for(lat: float, lon: float, zones: list[dict]) -> dict | None:
    """Return the first circular zone that contains the point, or None."""
    for z in zones:
        if haversine_km(lat, lon, z["lat"], z["lon"]) * 1000.0 <= z["radius_m"]:
            return z
    return None
