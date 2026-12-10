import pytest

from src.processing.batches import load_providers, provider_spec

pytestmark = pytest.mark.unit


def test_load_providers_real_config():
    cfg = load_providers()
    assert "razorpay" in cfg["providers"]
    assert provider_spec(cfg, "razorpay")["lag_days"] == 2
    assert provider_spec(cfg, "nope")["late_sla_days"] == 7


def test_load_providers_missing_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_providers(str(tmp_path / "nope.yaml"))


def test_load_providers_malformed_raises(tmp_path):
    p = tmp_path / "bad.yaml"
    p.write_text("just: [a, list]\n")
    with pytest.raises(ValueError, match="malformed"):
        load_providers(str(p))


def test_provider_spec_ignores_non_dict_override(tmp_path):
    cfg = {"default": {"lag_days": 2}, "providers": {"x": "not-a-dict"}}
    assert provider_spec(cfg, "x")["lag_days"] == 2
