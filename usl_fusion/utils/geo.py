"""Geospatial utilities for USL AIS–RF fusion."""
from __future__ import annotations

import math
from typing import Iterable, List, Sequence, Tuple

import numpy as np
from h3 import h3


EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute the haversine distance in kilometres."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = phi2 - phi1
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return EARTH_RADIUS_KM * c


def total_path_length(points: Sequence[Tuple[float, float]]) -> float:
    """Total haversine length of a path defined by latitude/longitude pairs."""
    if len(points) < 2:
        return 0.0
    return sum(
        haversine_km(points[i][0], points[i][1], points[i + 1][0], points[i + 1][1])
        for i in range(len(points) - 1)
    )


def rotation_matrix(theta_rad: float) -> np.ndarray:
    """2D rotation matrix."""
    return np.array([[math.cos(theta_rad), -math.sin(theta_rad)], [math.sin(theta_rad), math.cos(theta_rad)]])


def to_equirectangular(lat: float, lon: float, lat0: float, lon0: float) -> np.ndarray:
    """Project lat/lon to equirectangular coordinates (km)."""
    x = math.radians(lon - lon0) * math.cos(math.radians(lat0)) * EARTH_RADIUS_KM
    y = math.radians(lat - lat0) * EARTH_RADIUS_KM
    return np.array([x, y])


def from_equirectangular(x: float, y: float, lat0: float, lon0: float) -> Tuple[float, float]:
    """Inverse projection from equirectangular coordinates to lat/lon."""
    lat = y / EARTH_RADIUS_KM
    lon = x / (EARTH_RADIUS_KM * math.cos(math.radians(lat0)))
    return (math.degrees(lat) + lat0, math.degrees(lon) + lon0)


def h3_path(latitudes: Iterable[float], longitudes: Iterable[float], resolution: int) -> List[str]:
    """Encode a path as H3 indexes."""
    return [
        h3.geo_to_h3(lat, lon, resolution)
        for lat, lon in zip(latitudes, longitudes)
    ]


def heading_vectors(headings_deg: Sequence[float]) -> np.ndarray:
    """Convert headings in degrees to unit vectors."""
    headings_rad = np.deg2rad(headings_deg)
    return np.column_stack((np.sin(headings_rad), np.cos(headings_rad)))
