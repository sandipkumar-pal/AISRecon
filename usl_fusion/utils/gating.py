"""Mahalanobis gating and motion prediction utilities."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Tuple

import numpy as np
import pandas as pd

from .geo import rotation_matrix, to_equirectangular


@dataclass
class MotionParameters:
    """Parameters required for the constant velocity model."""

    mean_speed_kmh: float
    mean_heading_rad: float
    anchor_lat: float
    anchor_lon: float
    anchor_ts: pd.Timestamp


@dataclass
class CovarianceParameters:
    sigma_parallel_km: float
    sigma_perpendicular_km: float
    sigma_dynamic_km: float


@dataclass
class GatingResult:
    rf_index: int
    distance_sq: float
    predicted_xy: np.ndarray
    rf_xy: np.ndarray


CHI2_THRESHOLD = 5.991  # 95th percentile for 2 DoF


def estimate_motion(ais_window: pd.DataFrame) -> MotionParameters:
    """Estimate constant velocity motion parameters for a window."""
    if ais_window.empty:
        raise ValueError("AIS window is empty")
    heading_rad = np.arctan2(
        np.mean(np.sin(np.deg2rad(ais_window["cog"].dropna()))),
        np.mean(np.cos(np.deg2rad(ais_window["cog"].dropna()))),
    )
    mean_speed_knots = ais_window["sog"].dropna().mean()
    mean_speed_kmh = (mean_speed_knots or 0.0) * 1.852
    anchor = ais_window.sort_values("timestamp").iloc[0]
    return MotionParameters(
        mean_speed_kmh=float(mean_speed_kmh),
        mean_heading_rad=float(heading_rad),
        anchor_lat=float(anchor["lat"]),
        anchor_lon=float(anchor["lon"]),
        anchor_ts=pd.to_datetime(anchor["timestamp"], utc=True),
    )


def covariance_matrix(dt_hours: float, heading_rad: float, params: CovarianceParameters) -> np.ndarray:
    """Compute positional covariance aligned with vessel heading."""
    sigma_parallel = params.sigma_parallel_km
    sigma_perp = params.sigma_perpendicular_km
    sigma_dyn = params.sigma_dynamic_km
    base_cov = np.array(
        [[sigma_parallel ** 2 + (sigma_dyn ** 2) * (dt_hours ** 2), 0.0], [0.0, sigma_perp ** 2]]
    )
    rot = rotation_matrix(heading_rad)
    return rot @ base_cov @ rot.T


def predict_position(motion: MotionParameters, ts: pd.Timestamp) -> np.ndarray:
    """Predict position at timestamp `ts` using constant velocity model."""
    dt_hours = (ts - motion.anchor_ts).total_seconds() / 3600.0
    distance_km = motion.mean_speed_kmh * dt_hours
    vx = distance_km * np.sin(motion.mean_heading_rad)
    vy = distance_km * np.cos(motion.mean_heading_rad)
    anchor_xy = to_equirectangular(motion.anchor_lat, motion.anchor_lon, motion.anchor_lat, motion.anchor_lon)
    return anchor_xy + np.array([vx, vy])


def mahalanobis_distance_sq(predicted: np.ndarray, observed: np.ndarray, cov: np.ndarray) -> float:
    """Compute squared Mahalanobis distance (Eq. 1.4.1.3)."""
    diff = observed - predicted
    cov_inv = np.linalg.pinv(cov)
    return float(diff.T @ cov_inv @ diff)


def gate_rf_candidates(
    motion: MotionParameters,
    rf_points: pd.DataFrame,
    cov_params: CovarianceParameters,
) -> Iterable[GatingResult]:
    """Yield RF detections passing the Mahalanobis gate."""
    for idx, row in rf_points.iterrows():
        ts = pd.to_datetime(row["timestamp"], utc=True)
        dt_hours = (ts - motion.anchor_ts).total_seconds() / 3600.0
        cov = covariance_matrix(dt_hours, motion.mean_heading_rad, cov_params)
        predicted = predict_position(motion, ts)
        rf_xy = to_equirectangular(row["lat"], row["lon"], motion.anchor_lat, motion.anchor_lon)
        distance_sq = mahalanobis_distance_sq(predicted, rf_xy, cov)
        if distance_sq <= CHI2_THRESHOLD:
            yield GatingResult(
                rf_index=idx,
                distance_sq=distance_sq,
                predicted_xy=predicted,
                rf_xy=rf_xy,
            )
