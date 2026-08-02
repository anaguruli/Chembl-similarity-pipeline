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


def test_invalid_mode_is_rejected(monkeypatch):
    monkeypatch.setenv("PIPELINE_MODE", "turbo")
    with pytest.raises(ValueError, match="PIPELINE_MODE"):
        Settings()


def test_full_mode_is_accepted(monkeypatch):
    monkeypatch.setenv("PIPELINE_MODE", "FULL")
    settings = Settings()
    assert settings.mode == "full"


@pytest.mark.parametrize(
    "env_var",
    ["CHEMBL_SAMPLE_LIMIT", "SOURCE_MOLECULE_COUNT", "CHEMBL_PAGE_SIZE"],
)
def test_non_positive_integer_settings_are_rejected(monkeypatch, env_var):
    monkeypatch.setenv(env_var, "0")
    with pytest.raises(ValueError, match="must be positive"):
        Settings()


def test_negative_integer_setting_is_rejected(monkeypatch):
    monkeypatch.setenv("SOURCE_MOLECULE_COUNT", "-5")
    with pytest.raises(ValueError, match="must be positive"):
        Settings()


def test_s3_prefix_trailing_slashes_are_stripped(monkeypatch):
    monkeypatch.setenv("S3_PREFIX", "/final_task/guruli_ana/")
    settings = Settings()
    assert settings.s3_prefix == "final_task/guruli_ana"


def test_blank_optional_fields_become_none(monkeypatch):
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("FAILURE_WEBHOOK_URL", "")
    settings = Settings()
    assert settings.s3_endpoint_url is None
    assert settings.failure_webhook_url is None


def test_dwh_url_is_built_from_components(monkeypatch):
    monkeypatch.setenv("DWH_USER", "chembl")
    monkeypatch.setenv("DWH_PASSWORD", "secret")
    monkeypatch.setenv("DWH_HOST", "dwh")
    monkeypatch.setenv("DWH_PORT", "5432")
    monkeypatch.setenv("DWH_DATABASE", "chembl")
    settings = Settings()
    assert settings.dwh_url == (
        "postgresql+psycopg2://chembl:secret@dwh:5432/chembl"
    )


def test_defaults_produce_a_valid_settings_object(monkeypatch):
    for name in [
        "S3_PREFIX",
        "PIPELINE_MODE",
        "CHEMBL_SAMPLE_LIMIT",
        "SOURCE_MOLECULE_COUNT",
        "CHEMBL_PAGE_SIZE",
        "S3_ENDPOINT_URL",
        "FAILURE_WEBHOOK_URL",
    ]:
        monkeypatch.delenv(name, raising=False)
    settings = Settings()
    assert settings.s3_prefix == "final_task/guruli_ana"
    assert settings.mode == "sample"
    assert settings.sample_limit == 5000
    assert settings.source_count == 100
    assert settings.page_size == 1000
