from datetime import date, datetime

import pytest

from include.dates import resolve_process_date


@pytest.mark.parametrize(
    "logical_date, today, expected_date",
    [
        pytest.param(
            datetime(2026, 11, 13, 6),
            date(2026, 11, 13),
            "2026-11-12",
            id="casual",
        ),
        pytest.param(
            datetime(2026, 1, 1, 6),
            date(2026, 1, 1),
            "2025-12-31",
            id="year change",
        ),
        pytest.param(
            datetime(2028, 3, 1, 6),
            date(2028, 3, 1),
            "2028-02-29",
            id="leap year",
        ),
    ],
)
def test_resolve_process_date_correct(logical_date, today, expected_date):
    date = resolve_process_date(logical_date, today)
    assert date == expected_date


@pytest.mark.parametrize(
    "logical_date, today, expected_date",
    [
        pytest.param(
            datetime(2026, 11, 14, 6),
            date(2026, 11, 13),
            ValueError,
            id="today data date",
        ),
        pytest.param(
            datetime(2026, 11, 20, 6),
            date(2026, 11, 13),
            ValueError,
            id="future date",
        ),
    ],
)
def test_resolve_process_date_incorrect(logical_date, today, expected_date):

    with pytest.raises(ValueError):
        date = resolve_process_date(logical_date, today)
