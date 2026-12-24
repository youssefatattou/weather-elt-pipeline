from unittest.mock import MagicMock

import pytest

import validate_raw as vr


def _conn(row):
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.return_value = row
    return conn


def test_ok():
    res = vr.validate_raw_table(_conn((120, 24, 0, "2024-05-01")))
    assert res["recent_rows"] == 24


def test_empty_table_fails():
    with pytest.raises(vr.DataValidationError, match="is empty"):
        vr.validate_raw_table(_conn((0, 0, 0, None)))


def test_no_recent_rows_fails():
    with pytest.raises(vr.DataValidationError, match="Too few recent rows"):
        vr.validate_raw_table(_conn((100, 0, 0, "2024-04-01")))
