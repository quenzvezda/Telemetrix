import pytest

from telemetrix_workflows import MissingSettingError, connection_settings

URL = "postgresql://workflows@timescaledb:5432/telemetry"


def test_settings_from_the_environment():
    settings = connection_settings({"TELEMETRIX_DATABASE_URL": URL, "WORKFLOWS_DB_PASSWORD": "s3cret-value"})

    assert settings.password == "s3cret-value"
    assert settings.describe() == "user=workflows dbname=telemetry host=timescaledb port=5432"
    assert "s3cret-value" not in repr(settings)


@pytest.mark.parametrize("password", [{}, {"WORKFLOWS_DB_PASSWORD": ""}, {"WORKFLOWS_DB_PASSWORD": "  "}])
def test_missing_password_is_named(password):
    with pytest.raises(MissingSettingError, match="WORKFLOWS_DB_PASSWORD is not set"):
        connection_settings({"TELEMETRIX_DATABASE_URL": URL, **password})


def test_missing_database_is_named():
    with pytest.raises(MissingSettingError, match="TELEMETRIX_DATABASE_URL is not set"):
        connection_settings({"WORKFLOWS_DB_PASSWORD": "x"})
