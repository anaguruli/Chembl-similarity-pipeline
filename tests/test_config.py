import pytest

from src.config import Settings


def test_s3_prefix_must_use_required_root(monkeypatch):
    monkeypatch.setenv("S3_PREFIX", "wrong/path")
    with pytest.raises(ValueError, match="final_task"):
        Settings()


def test_valid_sample_configuration(monkeypatch):
    monkeypatch.setenv("S3_PREFIX", "final_task/guruli_ana")
    monkeypatch.setenv("PIPELINE_MODE", "sample")
    settings = Settings()
    assert settings.s3_prefix == "final_task/guruli_ana"
    assert settings.mode == "sample"
