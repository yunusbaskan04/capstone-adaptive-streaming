from __future__ import annotations

import os
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def load_config(path: str | os.PathLike | None = None) -> dict:
    cfg = yaml.safe_load(Path(path or ROOT / "config" / "experiment.yaml").read_text(encoding="utf-8"))
    frozen = ROOT / "config" / "frozen_params.yaml"
    if frozen.exists():
        # Frozen pilot decisions override the placeholders.
        f = yaml.safe_load(frozen.read_text(encoding="utf-8")) or {}
        for key in ("capacity_rps", "workloads", "policy", "strategies", "cost", "cost_secondary"):
            if key in f:
                cfg[key] = f[key]
        cfg["frozen"] = f
    return cfg
