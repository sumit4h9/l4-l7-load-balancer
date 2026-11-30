"""
Configuration Loader
Loads balancer settings from YAML or JSON format with fallbacks.
"""

import json
import os
from typing import Dict, Any

try:
    import yaml
    HAS_YAML = True
except ImportError:
    HAS_YAML = False


DEFAULT_CONFIG = {
    "mode": "l7",  # "l4" or "l7"
    "host": "0.0.0.0",
    "port": 8080,
    "algorithm": "round_robin",  # "round_robin", "weighted_round_robin", "least_connections", "consistent_hashing"
    "health_check": {
        "enabled": True,
        "interval_seconds": 3.0,
        "timeout_seconds": 1.5,
        "healthy_threshold": 2,
        "unhealthy_threshold": 3,
        "path": "/health",
        "use_http": True,
    },
    "rate_limit": {
        "enabled": True,
        "capacity": 50,
        "refill_rate": 20.0,
    },
    "backends": [
        {"host": "127.0.0.1", "port": 8001, "weight": 1},
        {"host": "127.0.0.1", "port": 8002, "weight": 2},
        {"host": "127.0.0.1", "port": 8003, "weight": 1},
    ]
}


def load_config(file_path: str = None) -> Dict[str, Any]:
    if not file_path or not os.path.exists(file_path):
        return DEFAULT_CONFIG

    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()

    if file_path.endswith((".yaml", ".yml")):
        if HAS_YAML:
            loaded = yaml.safe_load(content)
        else:
            raise RuntimeError("PyYAML is not installed. Please install pyyaml or use a .json config.")
    elif file_path.endswith(".json"):
        loaded = json.loads(content)
    else:
        try:
            loaded = yaml.safe_load(content) if HAS_YAML else json.loads(content)
        except Exception:
            loaded = json.loads(content)

    # Merge with default config
    merged = DEFAULT_CONFIG.copy()
    merged.update(loaded)
    return merged
