import logging
import os

import yaml

logger = logging.getLogger(__name__)


def load_providers(path: str | None = None) -> dict:
    from src.common.settings import get_settings

    if path is None:
        settings = get_settings()
        path = os.path.join(settings.project_root, "config", "providers.yaml")
    if not os.path.exists(path):
        raise FileNotFoundError(f"provider config not found: {path}")
    with open(path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}
    if not isinstance(cfg, dict) or "providers" not in cfg:
        raise ValueError(f"provider config malformed (need 'providers'): {path}")
    return cfg


def provider_spec(cfg: dict, provider: str | None) -> dict:
    base = dict(cfg.get("default", {}))
    if provider:
        override = (cfg.get("providers") or {}).get(provider, {})
        if isinstance(override, dict):
            base.update(override)
    base.setdefault("lag_days", 2)
    base.setdefault("late_sla_days", 7)
    return base
