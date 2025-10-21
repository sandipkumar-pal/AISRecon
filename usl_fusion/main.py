"""USL AIS–RF fusion pipeline implementation."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
from sklearn.cluster import DBSCAN

from usl_fusion.utils.gating import (
    CovarianceParameters,
    estimate_motion,
    gate_rf_candidates,
)
from usl_fusion.utils.geo import EARTH_RADIUS_KM, haversine_km
from usl_fusion.utils.inference import (
    association_probability,
    confidence_score,
    fused_similarity,
    log_likelihood_ratio,
    voyage_probability,
)
from usl_fusion.utils.io import ensure_output_dirs, load_config, load_datasets
from usl_fusion.utils.sequence import sequence_metrics
from utils.logging import get_logger


logger = get_logger(__name__)


@dataclass
class WindowResult:
    """Container for per-window metrics and RF cluster selection."""

    mmsi: str
    window_start: pd.Timestamp
    window_end: pd.Timestamp
    rf_cluster_id: Optional[str]
    s_k: float
    pi_k: float
    confidence: float
    d_edit: float
    deviation: float
    d_geo: float
    d_rfsig: float
    omega: float
    spoof_correction: bool
    rf_points: Optional[pd.DataFrame]


@dataclass
class GapRecord:
    mmsi: str
    gap_start: pd.Timestamp
    gap_end: pd.Timestamp
    duration_minutes: float
    window_start: pd.Timestamp


def preprocess_ais(df: pd.DataFrame) -> pd.DataFrame:
    """Clean and normalise AIS dataframe."""
    ais = df.copy()
    if "est_lat" in ais.columns:
        ais = ais.rename(columns={"est_lat": "lat", "est_lon": "lon"})
    ais["timestamp"] = pd.to_datetime(ais.get("timestamp", ais["ts_utc"]), utc=True, errors="coerce")
    if ais["timestamp"].isna().any():
        ais["timestamp"] = pd.to_datetime(ais["ts_utc"], unit="ms", utc=True, errors="coerce")
    ais = ais.dropna(subset=["timestamp", "lat", "lon"])
    ais = ais[(ais["lat"].between(-90, 90)) & (ais["lon"].between(-180, 180))]
    ais = ais.sort_values(["mmsi", "timestamp"]).reset_index(drop=True)
    ais["mmsi"] = ais["mmsi"].astype(str)
    ais["ts_utc"] = (ais["timestamp"].view("int64") // 1_000_000).astype("int64")
    return ais


def preprocess_rf(df: pd.DataFrame) -> pd.DataFrame:
    rf = df.copy()
    rename_map = {"est_lat": "lat", "est_lon": "lon"}
    rf = rf.rename(columns={k: v for k, v in rename_map.items() if k in rf.columns})
    if "timestamp" not in rf.columns:
        rf["timestamp"] = pd.to_datetime(rf["ts_utc"], utc=True, errors="coerce")
        if rf["timestamp"].isna().any():
            rf["timestamp"] = pd.to_datetime(rf["ts_utc"], unit="ms", utc=True, errors="coerce")
    else:
        rf["timestamp"] = pd.to_datetime(rf["timestamp"], utc=True, errors="coerce")
    rf = rf.dropna(subset=["timestamp", "lat", "lon"])
    rf = rf[(rf["lat"].between(-90, 90)) & (rf["lon"].between(-180, 180))]
    rf = rf.sort_values("timestamp").reset_index(drop=True)
    return rf


def detect_gaps(ais: pd.DataFrame, threshold_minutes: float, delta_hours: float) -> List[GapRecord]:
    """Identify AIS silent intervals (θt)."""
    gaps: List[GapRecord] = []
    threshold = pd.Timedelta(minutes=threshold_minutes)
    for mmsi, group in ais.groupby("mmsi"):
        grp = group.sort_values("timestamp").copy()
        grp["prev_ts"] = grp["timestamp"].shift(1)
        delta = grp["timestamp"] - grp["prev_ts"]
        mask = delta > threshold
        for idx in grp[mask].index:
            prev_ts = grp.loc[idx, "prev_ts"]
            curr_ts = grp.loc[idx, "timestamp"]
            if pd.isna(prev_ts):
                continue
            window_start = prev_ts.floor(f"{int(delta_hours)}H")
            duration = (curr_ts - prev_ts).total_seconds() / 60.0
            gaps.append(
                GapRecord(
                    mmsi=str(mmsi),
                    gap_start=prev_ts,
                    gap_end=curr_ts,
                    duration_minutes=duration,
                    window_start=window_start,
                )
            )
    return gaps


def cluster_rf_points(rf_candidates: pd.DataFrame, eps_km: float, min_samples: int) -> pd.DataFrame:
    if rf_candidates.empty:
        return rf_candidates.assign(cluster=pd.Series(dtype=int))
    coords = np.radians(rf_candidates[["lat", "lon"]].to_numpy())
    eps_rad = eps_km / EARTH_RADIUS_KM
    clustering = DBSCAN(eps=eps_rad, min_samples=min_samples, metric="haversine")
    labels = clustering.fit_predict(coords)
    rf_candidates = rf_candidates.copy()
    rf_candidates["cluster"] = labels
    return rf_candidates


def compute_window_results(
    ais: pd.DataFrame,
    rf: pd.DataFrame,
    params: Dict[str, float],
) -> List[WindowResult]:
    delta_hours = params.get("delta_hours", 2)
    resolution = params.get("h3_resolution", 6)
    alpha = params.get("alpha", 0.2)
    beta = params.get("beta", 0.1)
    gammas = params.get("gammas", [0.3, 0.2, 0.2, 0.3])
    weights = params.get("weights", {"w1": 0.3, "w2": 0.2, "w3": 0.2, "w4": 0.3})
    confidence_alphas = params.get("confidence_alphas", [1.0, 1.0, 0.5, 0.3])
    cov_params = CovarianceParameters(
        sigma_parallel_km=params.get("sigma_parallel_km", 2.0),
        sigma_perpendicular_km=params.get("sigma_perpendicular_km", 1.0),
        sigma_dynamic_km=params.get("sigma_dynamic_km", 0.5),
    )
    eps_km = params.get("dbscan_eps_km", 10.0)
    min_samples = params.get("dbscan_min_samples", 2)
    lambda_t = params.get("lambda_t", 0.05)

    results: List[WindowResult] = []

    for mmsi, group in ais.groupby("mmsi"):
        grp = group.sort_values("timestamp")
        if grp.empty:
            continue
        grp["window_start"] = grp["timestamp"].dt.floor(f"{int(delta_hours)}H")
        for window_start, window_df in grp.groupby("window_start"):
            window_end = window_start + pd.Timedelta(hours=delta_hours)
            ais_window = window_df.copy()
            rf_window = rf[(rf["timestamp"] >= window_start) & (rf["timestamp"] < window_end)].copy()
            if ais_window.empty:
                continue
            try:
                motion = estimate_motion(ais_window)
            except ValueError:
                continue
            gating_results = list(gate_rf_candidates(motion, rf_window, cov_params))
            if not gating_results:
                results.append(
                    WindowResult(
                        mmsi=str(mmsi),
                        window_start=window_start,
                        window_end=window_end,
                        rf_cluster_id=None,
                        s_k=0.0,
                        pi_k=0.0,
                        confidence=0.0,
                        d_edit=0.0,
                        deviation=0.0,
                        d_geo=0.0,
                        d_rfsig=0.5,
                        omega=float(np.exp(-lambda_t * delta_hours)),
                        spoof_correction=False,
                        rf_points=None,
                    )
                )
                continue
            candidate_df = rf_window.loc[[res.rf_index for res in gating_results]].copy()
            candidate_df["timestamp"] = pd.to_datetime(candidate_df["timestamp"], utc=True)
            candidate_df["distance_sq"] = [res.distance_sq for res in gating_results]
            clustered = cluster_rf_points(candidate_df, eps_km, min_samples)
            best_result: Optional[WindowResult] = None
            for cluster_id, cluster_df in clustered.groupby("cluster"):
                if cluster_id == -1:
                    continue
                rf_points = list(zip(cluster_df["lat"], cluster_df["lon"]))
                ais_points = list(zip(ais_window["lat"], ais_window["lon"]))
                d_edit, deviation, cos_sim, iou = sequence_metrics(ais_points, rf_points, resolution)
                s1 = float(np.exp(-alpha * d_edit))
                s2 = float(np.exp(-beta * abs(deviation)))
                s3 = float(np.clip(cos_sim, -1.0, 1.0))
                s4 = float(iou)
                s_k = fused_similarity(weights, s1, s2, s3, s4)
                distances = []
                for rf_lat, rf_lon in rf_points:
                    if ais_points:
                        d = min(
                            haversine_km(rf_lat, rf_lon, ais_lat, ais_lon)
                            for ais_lat, ais_lon in ais_points
                        )
                        distances.append(d)
                d_geo = float(np.mean(distances)) if distances else 0.0
                if "rssi" in cluster_df.columns and not cluster_df["rssi"].dropna().empty:
                    rssi_norm = np.clip((cluster_df["rssi"].dropna() + 120) / 60.0, 0, 1)
                    d_rfsig = float(1.0 - rssi_norm.mean())
                else:
                    d_rfsig = 0.5
                pi_k = association_probability(gammas, float(d_edit), float(abs(deviation)), d_geo, d_rfsig)
                confidence = confidence_score(confidence_alphas, pi_k, s_k, d_geo, d_rfsig)
                rf_cluster_id = f"{mmsi}_{window_start.strftime('%Y%m%d%H%M')}_c{cluster_id}"
                spoof_correction = bool(d_geo > 20.0 and pi_k >= params.get("tau_c", 0.6))
                omega = float(np.exp(-lambda_t * delta_hours))
                candidate = WindowResult(
                    mmsi=str(mmsi),
                    window_start=window_start,
                    window_end=window_end,
                    rf_cluster_id=rf_cluster_id,
                    s_k=s_k,
                    pi_k=pi_k,
                    confidence=confidence,
                    d_edit=float(d_edit),
                    deviation=float(deviation),
                    d_geo=d_geo,
                    d_rfsig=d_rfsig,
                    omega=omega,
                    spoof_correction=spoof_correction,
                    rf_points=cluster_df.sort_values("timestamp"),
                )
                if best_result is None or candidate.s_k > best_result.s_k:
                    best_result = candidate
            if best_result is None:
                results.append(
                    WindowResult(
                        mmsi=str(mmsi),
                        window_start=window_start,
                        window_end=window_end,
                        rf_cluster_id=None,
                        s_k=0.0,
                        pi_k=0.0,
                        confidence=0.0,
                        d_edit=0.0,
                        deviation=0.0,
                        d_geo=0.0,
                        d_rfsig=0.5,
                        omega=float(np.exp(-lambda_t * delta_hours)),
                        spoof_correction=False,
                        rf_points=None,
                    )
                )
            else:
                results.append(best_result)
    return results


def apply_spoof_corrections(ais: pd.DataFrame, window_results: List[WindowResult]) -> pd.DataFrame:
    corrected = ais.copy()
    corrected["source_tag"] = "AIS"
    corrected["fill_confidence"] = 1.0
    corrected["spoof_score"] = 0.0
    corrected["rf_cluster_id"] = pd.NA
    corrected["S_k"] = np.nan
    corrected["pi_k"] = np.nan
    corrected["Conf_Gi"] = np.nan
    for result in window_results:
        mask = (
            (corrected["mmsi"] == result.mmsi)
            & (corrected["timestamp"] >= result.window_start)
            & (corrected["timestamp"] < result.window_end)
        )
        corrected.loc[mask, "S_k"] = result.s_k
        corrected.loc[mask, "pi_k"] = result.pi_k
        corrected.loc[mask, "Conf_Gi"] = result.confidence
        corrected.loc[mask, "rf_cluster_id"] = result.rf_cluster_id
        if result.spoof_correction and result.rf_points is not None and not result.rf_points.empty:
            cluster_times = result.rf_points["timestamp"].to_numpy()
            cluster_lats = result.rf_points["lat"].to_numpy()
            cluster_lons = result.rf_points["lon"].to_numpy()
            for idx in corrected[mask].index:
                ts = corrected.at[idx, "timestamp"].to_datetime64()
                deltas = np.abs(cluster_times - ts)
                nearest_idx = int(np.argmin(deltas))
                corrected.at[idx, "lat"] = cluster_lats[nearest_idx]
                corrected.at[idx, "lon"] = cluster_lons[nearest_idx]
                corrected.at[idx, "source_tag"] = "AIS_CORRECTED"
                corrected.at[idx, "spoof_score"] = result.pi_k
                corrected.at[idx, "fill_confidence"] = result.confidence
    return corrected


def fill_gaps(
    gaps: List[GapRecord],
    window_results: List[WindowResult],
    tau_c: float,
    dark_flags: Dict[str, bool],
) -> pd.DataFrame:
    records = []
    for gap in gaps:
        candidates = [
            res
            for res in window_results
            if res.mmsi == gap.mmsi
            and res.rf_points is not None
            and res.confidence >= tau_c
            and res.window_start <= gap.gap_end
            and res.window_end >= gap.gap_start
        ]
        if not candidates:
            continue
        best = max(candidates, key=lambda r: r.confidence)
        rf_points = best.rf_points
        if rf_points is None or rf_points.empty:
            continue
        rf_subset = rf_points[
            (rf_points["timestamp"] >= gap.gap_start) & (rf_points["timestamp"] <= gap.gap_end)
        ]
        if rf_subset.empty:
            rf_subset = rf_points
        for _, row in rf_subset.iterrows():
            ts = pd.to_datetime(row["timestamp"], utc=True)
            records.append(
                {
                    "mmsi": gap.mmsi,
                    "timestamp": ts,
                    "ts_utc": int(ts.value // 1_000_000),
                    "lat": row["lat"],
                    "lon": row["lon"],
                    "sog": row.get("sog", np.nan),
                    "cog": row.get("cog", np.nan),
                    "source_tag": "RF_FILL",
                    "fill_confidence": best.confidence,
                    "spoof_score": best.pi_k,
                    "rf_cluster_id": best.rf_cluster_id,
                    "S_k": best.s_k,
                    "pi_k": best.pi_k,
                    "Conf_Gi": best.confidence,
                    "dark_activity_flag": dark_flags.get(gap.mmsi, False),
                    "rf_cluster_size": len(rf_subset),
                }
            )
    return pd.DataFrame.from_records(records)


def annotate_dark_activity(window_results: List[WindowResult], eta: float) -> Dict[str, Dict[str, float]]:
    summary: Dict[str, Dict[str, float]] = {}
    grouped: Dict[str, List[WindowResult]] = {}
    for result in window_results:
        grouped.setdefault(result.mmsi, []).append(result)
    for mmsi, windows in grouped.items():
        probs = [max(min(res.pi_k, 0.999), 0.001) for res in windows if res.pi_k > 0]
        weights = [res.omega for res in windows if res.pi_k > 0]
        if not probs:
            summary[mmsi] = {"Pi_v": 0.0, "Lambda_v": float("inf"), "dark": False}
            continue
        pi_v = voyage_probability(probs, weights)
        lambda_v = log_likelihood_ratio(probs, weights)
        dark_flag = bool(lambda_v > eta)
        summary[mmsi] = {"Pi_v": pi_v, "Lambda_v": lambda_v, "dark": dark_flag}
    return summary


def run_pipeline(config_path: str | Path) -> Dict[str, Path]:
    config = load_config(config_path)
    ais_raw, rf_raw = load_datasets(config)
    ais = preprocess_ais(ais_raw)
    rf = preprocess_rf(rf_raw)
    params = config.parameters
    output_dirs = ensure_output_dirs(config)

    logger.info("Detecting AIS gaps and computing window metrics")
    gaps = detect_gaps(ais, params.get("gap_threshold_minutes", 30), params.get("delta_hours", 2))
    window_results = compute_window_results(ais, rf, params)
    dark_summary = annotate_dark_activity(window_results, params.get("eta", 1.5))

    corrected_ais = apply_spoof_corrections(ais, window_results)
    corrected_ais["dark_activity_flag"] = corrected_ais["mmsi"].map(lambda m: dark_summary.get(str(m), {}).get("dark", False))

    tau_c = params.get("tau_c", 0.6)
    gap_fills = fill_gaps(gaps, window_results, tau_c, {k: v["dark"] for k, v in dark_summary.items()})

    fused = pd.concat([corrected_ais, gap_fills], ignore_index=True, sort=False)
    fused = fused.sort_values(["mmsi", "timestamp"]).reset_index(drop=True)

    fused_path = output_dirs["fused"] / "usl_fused.parquet"
    fused.to_parquet(fused_path, index=False)

    confidence_records = [
        {
            "mmsi": res.mmsi,
            "window_start": res.window_start,
            "window_end": res.window_end,
            "rf_cluster_id": res.rf_cluster_id,
            "S_k": res.s_k,
            "pi_k": res.pi_k,
            "confidence": res.confidence,
            "d_edit": res.d_edit,
            "deviation": res.deviation,
            "d_geo": res.d_geo,
            "d_rfsig": res.d_rfsig,
        }
        for res in window_results
    ]
    confidence_df = pd.DataFrame(confidence_records)
    confidence_path = output_dirs["confidence"] / "window_confidence.csv"
    confidence_df.to_csv(confidence_path, index=False)

    dark_rows = [
        {
            "mmsi": mmsi,
            "voyage_id": f"{mmsi}_voyage",
            "Pi_v": stats["Pi_v"],
            "Lambda_v": stats["Lambda_v"],
            "dark_activity_flag": stats["dark"],
        }
        for mmsi, stats in dark_summary.items()
    ]
    dark_df = pd.DataFrame(dark_rows)
    dark_path = output_dirs["summary"] / "dark_activity_summary.csv"
    dark_df.to_csv(dark_path, index=False)

    logger.info("USL fusion completed: fused=%s confidence=%s summary=%s", fused_path, confidence_path, dark_path)
    return {
        "fused": fused_path,
        "confidence": confidence_path,
        "summary": dark_path,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="USL AIS–RF fusion pipeline")
    parser.add_argument("--config", default="usl_fusion/config.yaml", help="Path to pipeline configuration")
    args = parser.parse_args()
    run_pipeline(args.config)


if __name__ == "__main__":
    main()
