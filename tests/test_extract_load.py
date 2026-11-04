from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
import requests

import extract_load as el

CITY = {"name": "Madrid", "latitude": 40.4, "longitude": -3.7}
NOW = datetime(2024, 5, 1, 12, 0, tzinfo=timezone.utc)


def _resp(status, payload=None):
    r = MagicMock()
    r.status_code = status
    r.json.return_value = payload or {}
    r.raise_for_status.side_effect = requests.HTTPError(str(status)) if status >= 400 else None
    return r


def _payload():
    return {"hourly": {
        "time": ["2024-05-01T10:00", "2024-05-01T11:00", "2024-05-01T13:00", "2024-05-01T09:00"],
        "temperature_2m": [20.0, 21.0, 25.0, None],
        "relative_humidity_2m": [50, 51, 52, 53],
        "precipitation": [0.0, 0.1, 0.0, 0.0],
        "wind_speed_10m": [5.0, 6.0, 7.0, 8.0],
    }}


def test_parse_response_filters_future_and_nulls():
    rows = el.parse_response(CITY, _payload(), now=NOW)
    assert [r[3].hour for r in rows] == [10, 11]
    assert all(r[8] == "open-meteo" for r in rows)


def test_parse_response_unexpected_payload():
    with pytest.raises(el.ExtractionError):
        el.parse_response(CITY, {"error": True}, now=NOW)


def test_fetch_retries_then_succeeds():
    session = MagicMock()
    session.get.side_effect = [_resp(503), _resp(200, {"ok": 1})]
    with patch.object(el.time, "sleep") as sleep:
        assert el.fetch_city_weather(CITY, 2, session=session) == {"ok": 1}
    assert session.get.call_count == 2
    assert sleep.call_count == 1


def test_fetch_exhausts_retries():
    session = MagicMock()
    session.get.side_effect = requests.ConnectionError("boom")
    with patch.object(el.time, "sleep"), pytest.raises(el.ExtractionError):
        el.fetch_city_weather(CITY, 2, session=session, max_retries=3)
    assert session.get.call_count == 3


def test_fetch_does_not_retry_4xx():
    session = MagicMock()
    session.get.return_value = _resp(400)
    with patch.object(el.time, "sleep") as sleep, pytest.raises(el.ExtractionError):
        el.fetch_city_weather(CITY, 2, session=session)
    assert session.get.call_count == 1
    sleep.assert_not_called()


def test_mock_rows_are_deterministic():
    a = el.generate_mock_rows(CITY, 1, now=NOW)
    b = el.generate_mock_rows(CITY, 1, now=NOW)
    assert a == b and len(a) == 24 and a[0][8] == "mock"
