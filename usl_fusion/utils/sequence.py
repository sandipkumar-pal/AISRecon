"""Sequence metrics for AIS and RF H3 paths."""
from __future__ import annotations

from typing import Iterable, List, Sequence, Tuple

import numpy as np

from .geo import EARTH_RADIUS_KM, h3_path, haversine_km, to_equirectangular


def edit_distance(seq_a: Sequence[str], seq_b: Sequence[str]) -> int:
    """Levenshtein edit distance between two sequences."""
    if not seq_a:
        return len(seq_b)
    if not seq_b:
        return len(seq_a)
    dp = np.zeros((len(seq_a) + 1, len(seq_b) + 1), dtype=int)
    dp[:, 0] = np.arange(len(seq_a) + 1)
    dp[0, :] = np.arange(len(seq_b) + 1)
    for i in range(1, len(seq_a) + 1):
        for j in range(1, len(seq_b) + 1):
            cost = 0 if seq_a[i - 1] == seq_b[j - 1] else 1
            dp[i, j] = min(
                dp[i - 1, j] + 1,
                dp[i, j - 1] + 1,
                dp[i - 1, j - 1] + cost,
            )
    return int(dp[-1, -1])


def path_vectors(points: Sequence[Tuple[float, float]], lat0: float, lon0: float) -> np.ndarray:
    """Compute unit vectors between consecutive points in equirectangular space."""
    if len(points) < 2:
        return np.empty((0, 2))
    coords = [to_equirectangular(lat, lon, lat0, lon0) for lat, lon in points]
    deltas = np.diff(np.vstack(coords), axis=0)
    norms = np.linalg.norm(deltas, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    return deltas / norms


def cosine_similarity(ais_vectors: np.ndarray, rf_vectors: np.ndarray) -> float:
    """Mean cosine similarity between AIS and RF direction vectors."""
    if ais_vectors.size == 0 or rf_vectors.size == 0:
        return 0.0
    min_len = min(len(ais_vectors), len(rf_vectors))
    dots = np.sum(ais_vectors[:min_len] * rf_vectors[:min_len], axis=1)
    return float(np.mean(dots))


def sequence_metrics(
    ais_points: Sequence[Tuple[float, float]],
    rf_points: Sequence[Tuple[float, float]],
    resolution: int,
) -> Tuple[int, float, float, float]:
    """Compute edit distance, deviation, cosine similarity, and IOU."""
    ais_h3 = h3_path((lat for lat, _ in ais_points), (lon for _, lon in ais_points), resolution)
    rf_h3 = h3_path((lat for lat, _ in rf_points), (lon for _, lon in rf_points), resolution)
    d_edit = edit_distance(ais_h3, rf_h3)
    ais_length = total_length(ais_points)
    rf_length = total_length(rf_points)
    if ais_length == 0:
        deviation = 0.0
    else:
        deviation = (rf_length - ais_length) / ais_length
    if ais_points:
        lat0, lon0 = ais_points[0]
    elif rf_points:
        lat0, lon0 = rf_points[0]
    else:
        lat0 = lon0 = 0.0
    ais_vecs = path_vectors(ais_points, lat0, lon0)
    rf_vecs = path_vectors(rf_points, lat0, lon0)
    cos_sim = cosine_similarity(ais_vecs, rf_vecs)
    ais_set = set(ais_h3)
    rf_set = set(rf_h3)
    union = ais_set | rf_set
    intersection = ais_set & rf_set
    iou = len(intersection) / len(union) if union else 0.0
    return d_edit, deviation, cos_sim, iou


def total_length(points: Sequence[Tuple[float, float]]) -> float:
    """Total path length helper."""
    if len(points) < 2:
        return 0.0
    return sum(
        haversine_km(points[i][0], points[i][1], points[i + 1][0], points[i + 1][1])
        for i in range(len(points) - 1)
    )
