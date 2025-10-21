"""I/O helpers for the USL AIS–RF fusion pipeline."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Tuple

import pandas as pd
import yaml

from utils.io import DataSourceConfig, read_dataframe
from utils.logging import get_logger


logger = get_logger(__name__)


@dataclass
class DatasetConfig:
    """Container for dataset-specific configuration."""

    type: str
    path: str
    format: str = "parquet"
    options: Dict[str, Any] | None = None
    s3: Dict[str, Any] | None = None

    def to_data_source(self) -> DataSourceConfig:
        """Convert to the shared DataSourceConfig object."""
        return DataSourceConfig(
            type=self.type,
            path=self.path if self.type == "local" else None,
            format=self.format,
            options=self.options,
            s3=self.s3,
        )


@dataclass
class PipelineConfig:
    """Top-level configuration for the USL pipeline."""

    ais: DatasetConfig
    rf: DatasetConfig
    output_base: Path
    parameters: Dict[str, Any]


def load_config(path: str | Path) -> PipelineConfig:
    """Load YAML configuration for the USL pipeline."""
    with open(path, "r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    dataset_cfg = cfg.get("datasets", {})
    parameters = cfg.get("parameters", {})
    ais_cfg = DatasetConfig(**dataset_cfg["ais"])
    rf_cfg = DatasetConfig(**dataset_cfg["rf"])
    output_base = Path(dataset_cfg.get("output_base", "output")).resolve()
    return PipelineConfig(
        ais=ais_cfg,
        rf=rf_cfg,
        output_base=output_base,
        parameters=parameters,
    )


def load_datasets(config: PipelineConfig) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Load AIS and RF datasets as pandas DataFrames."""
    ais_df = read_dataframe(config.ais.to_data_source())
    rf_df = read_dataframe(config.rf.to_data_source())
    logger.info("Loaded AIS shape=%s RF shape=%s", ais_df.shape, rf_df.shape)
    return ais_df, rf_df


def ensure_output_dirs(config: PipelineConfig) -> Dict[str, Path]:
    """Ensure output directories for fused results, confidence, and summaries."""
    fused_dir = config.output_base / "ais_rf_fused"
    confidence_dir = config.output_base / "confidence"
    summary_dir = config.output_base / "dark_activity"
    for directory in (fused_dir, confidence_dir, summary_dir):
        directory.mkdir(parents=True, exist_ok=True)
    return {
        "fused": fused_dir,
        "confidence": confidence_dir,
        "summary": summary_dir,
    }
