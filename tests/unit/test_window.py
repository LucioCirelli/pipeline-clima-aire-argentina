from datetime import UTC, date, datetime, timedelta, timezone
from itertools import pairwise

import pytest

from clima_aire.window import Window


def utc(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day, tzinfo=UTC)


def test_extended_window_adds_lookback_days() -> None:
    window = Window(utc(2026, 12, 10), utc(2026, 12, 11)).extended(2)

    assert window.first_day == date(2026, 12, 8)
    assert window.last_day == date(2026, 12, 10)
    assert window.hours == 72


def test_window_is_normalized_to_utc() -> None:
    buenos_aires = timezone(timedelta(hours=-3))
    window = Window(
        datetime(2026, 12, 9, 21, tzinfo=buenos_aires),
        datetime(2026, 12, 10, 21, tzinfo=buenos_aires),
    )

    assert window.start == utc(2026, 12, 10)


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (datetime(2026, 12, 10), datetime(2026, 12, 11)),
        (utc(2026, 12, 10) + timedelta(hours=1), utc(2026, 12, 11)),
        (utc(2026, 12, 11), utc(2026, 12, 10)),
    ],
    ids=["naive", "not-midnight", "reversed"],
)
def test_invalid_windows_are_rejected(start: datetime, end: datetime) -> None:
    with pytest.raises(ValueError):
        Window(start, end)


def test_split_covers_whole_window_without_overlap() -> None:
    window = Window.for_days(date(2026, 6, 1), date(2026, 8, 15))

    chunks = list(window.split(max_days=31))

    assert chunks[0].start == window.start
    assert chunks[-1].end == window.end
    assert all(a.end == b.start for a, b in pairwise(chunks))
    assert sum(chunk.hours for chunk in chunks) == window.hours


def test_days_lists_each_included_day() -> None:
    window = Window.for_days(date(2026, 12, 30), date(2027, 1, 1))

    assert list(window.days()) == [date(2026, 12, 30), date(2026, 12, 31), date(2027, 1, 1)]


def test_split_rejects_non_positive_chunks() -> None:
    with pytest.raises(ValueError, match="max_days"):
        list(Window.for_days(date(2026, 1, 1), date(2026, 1, 2)).split(0))


@pytest.mark.parametrize(
    ("start", "end", "first", "last"),
    [
        (utc(2026, 12, 10), utc(2026, 12, 11), date(2026, 12, 10), date(2026, 12, 10)),
        (
            utc(2026, 12, 10) + timedelta(hours=3),
            utc(2026, 12, 11) + timedelta(hours=3),
            date(2026, 12, 10),
            date(2026, 12, 11),
        ),
        (utc(2026, 12, 10), utc(2026, 12, 10), date(2026, 12, 10), date(2026, 12, 10)),
    ],
    ids=["daily-interval", "unaligned-interval", "empty-manual-run"],
)
def test_covering_builds_whole_days_from_data_interval(
    start: datetime, end: datetime, first: date, last: date
) -> None:
    window = Window.covering(start, end)

    assert (window.first_day, window.last_day) == (first, last)
