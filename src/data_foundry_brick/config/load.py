from __future__ import annotations

from pathlib import Path
from typing import Any, Dict


def load_yaml_config(path: str | Path) -> Dict[str, Any]:
    """
    Load a YAML config file into a plain Python dict.

    Note: The pipeline code accepts a dict; this loader is just a convenience for notebooks/jobs.
    """
    # Import lazily so pure-Python modules don't require PyYAML unless this helper is used.
    try:
        import yaml  # type: ignore
    except Exception as e:  # pragma: no cover
        raise RuntimeError(
            "PyYAML is required to load YAML configs. Install `pyyaml` or provide config as a dict."
        ) from e

    p = Path(path)
    with p.open("r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Config at {p} must be a mapping/dict, got {type(data).__name__}")
    return data
