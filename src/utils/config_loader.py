"""Environment-specific configuration loader."""

import os
from pathlib import Path
from typing import Any, Optional

import yaml

from .logging_utils import get_logger

logger = get_logger(__name__)

_CONFIG_DIR = Path(__file__).resolve().parents[2] / "config"


def load_config(
    environment: Optional[str] = None,
    config_dir: Optional[str] = None,
) -> dict[str, Any]:
    """Load YAML configuration for the specified environment.

    Resolution order:
    1. Explicit `environment` argument
    2. SPARK_ETL_ENV environment variable
    3. Defaults to 'dev'

    Args:
        environment: Target environment name.
        config_dir: Override for the config directory path.

    Returns:
        Merged configuration dictionary.
    """
    env = environment or os.getenv("SPARK_ETL_ENV", "dev")
    base_dir = Path(config_dir) if config_dir else _CONFIG_DIR

    config_file = base_dir / f"{env}.yaml"
    if not config_file.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_file}. "
            f"Available: {[f.name for f in base_dir.glob('*.yaml')]}"
        )

    with open(config_file) as f:
        config = yaml.safe_load(f)

    logger.info("Loaded configuration for environment '%s' from %s", env, config_file)

    # Resolve environment variable references like ${VAR_NAME}
    config = _resolve_env_vars(config)
    return config


def _resolve_env_vars(obj: Any) -> Any:
    """Recursively resolve ${ENV_VAR} references in config values."""
    if isinstance(obj, str):
        if obj.startswith("${") and obj.endswith("}"):
            var_name = obj[2:-1]
            value = os.getenv(var_name)
            if value is None:
                logger.warning("Environment variable %s is not set", var_name)
                return obj
            return value
        return obj
    elif isinstance(obj, dict):
        return {k: _resolve_env_vars(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_resolve_env_vars(item) for item in obj]
    return obj


def get_s3_paths(config: dict) -> dict[str, str]:
    """Extract S3 path configuration from loaded config.

    Returns:
        Dictionary with keys: raw, bronze, silver, gold, checkpoint.
    """
    s3 = config.get("s3", {})
    bucket = s3.get("bucket", "")
    return {
        "raw": f"s3a://{bucket}/raw",
        "bronze": f"s3a://{bucket}/bronze",
        "silver": f"s3a://{bucket}/silver",
        "gold": f"s3a://{bucket}/gold",
        "checkpoint": f"s3a://{bucket}/checkpoints",
    }
