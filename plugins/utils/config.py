"""
Configuration from environment variables (LIFT_<SECTION>_<KEY>).
Replaces config/LIFT.cfg. All LIFT settings live in .env / environment.
"""
import os


def _env_key(section: str, key: str) -> str:
    """Env var name: LIFT_<SECTION>_<KEY> (uppercase, hyphens to underscores)."""
    s = section.upper().replace("-", "_")
    k = key.upper().replace("-", "_")
    return f"LIFT_{s}_{k}"


def get_config(section: str, key: str) -> str:
    """
    Get configuration value from environment (LIFT_<SECTION>_<KEY>).
    Raises ValueError if not set or empty.
    """
    val = os.environ.get(_env_key(section, key), "").strip()
    if not val:
        raise ValueError(
            f"Environment variable {_env_key(section, key)} is not set or empty. "
            "Add it to .env (replaces LIFT.cfg [{section}] {key})."
        )
    return val


def get_config_optional(section: str, key: str, default: str = "") -> str:
    """
    Get configuration value from environment, with optional default.
    Returns default if LIFT_<SECTION>_<KEY> is unset or empty.
    """
    val = os.environ.get(_env_key(section, key), "").strip()
    return val if val else default


def load_config() -> dict:
    """
    No-op for compatibility; config is read from env on each get.
    Returns empty dict.
    """
    return {}
