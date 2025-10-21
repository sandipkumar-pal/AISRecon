"""Inference utilities for association probability and confidence."""
from __future__ import annotations

from typing import Iterable, Sequence

import numpy as np


def sigmoid(x: float) -> float:
    return float(1.0 / (1.0 + np.exp(-x)))


def fused_similarity(weights: dict, s1: float, s2: float, s3: float, s4: float) -> float:
    """Weighted sum similarity score."""
    return float(
        weights.get("w1", 0.0) * s1
        + weights.get("w2", 0.0) * s2
        + weights.get("w3", 0.0) * s3
        + weights.get("w4", 0.0) * s4
    )


def association_probability(
    gammas: Sequence[float],
    d_edit: float,
    deviation: float,
    d_geo: float,
    d_rfsig: float,
) -> float:
    """Logistic association probability (Eq. 1.7)."""
    g1, g2, g3, g4 = gammas
    linear = g1 * d_edit + g2 * deviation + g3 * d_geo + g4 * d_rfsig
    return sigmoid(linear)


def voyage_probability(probabilities: Iterable[float], weights: Iterable[float]) -> float:
    """Aggregate voyage probability (Eq. 1.8)."""
    terms = [((1.0 - p) ** w) for p, w in zip(probabilities, weights)]
    product = np.prod(terms) if terms else 1.0
    return float(1.0 - product)


def log_likelihood_ratio(probabilities: Iterable[float], weights: Iterable[float]) -> float:
    """Compute voyage-level log-likelihood ratio Λ_v."""
    logs = []
    for p, w in zip(probabilities, weights):
        if p in (0.0, 1.0):
            continue
        odds = (1.0 - p) / p
        logs.append(w * np.log(odds))
    return float(np.sum(logs)) if logs else float("inf")


def confidence_score(
    alphas: Sequence[float],
    pi_k: float,
    s_k: float,
    d_geo: float,
    d_rfsig: float,
) -> float:
    """Confidence for gap reconciliation (Eq. 1.9)."""
    a1, a2, a3, a4 = alphas
    linear = a1 * pi_k + a2 * s_k - a3 * d_geo - a4 * d_rfsig
    return sigmoid(linear)
