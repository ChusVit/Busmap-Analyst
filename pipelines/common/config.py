"""Central YAML configuration loader and config hash utility."""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any, Dict

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "project.yaml"


def load_config(path: Path = DEFAULT_CONFIG_PATH) -> Dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def get_config_hash(path: Path = DEFAULT_CONFIG_PATH) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()[:12]
