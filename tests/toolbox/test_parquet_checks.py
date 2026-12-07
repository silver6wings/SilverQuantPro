"""盘后 parquet 检查的纯计算部分，不读历史文件。"""
import pandas as pd
import pytest

from toolbox.check_kline_parquet import check_frame as check_kline
from toolbox.check_kline_parquet import expected_bar_starts, parse_day as parse_kline_day
from toolbox.check_tick_parquet import check_frame as check_tick
from toolbox.check_tick_parquet import parse_day as parse_tick_day


def _hms(seconds: int) -> str:
    hour, remain = divmod(seconds, 3600)
    minute, second = divmod(remain, 60)
    return f"{hour:02d}:{minute:02d}:{second:02d}"


def _dense_ticks(step: int = 30) -> list[str]:
    times = []
    for open_s, close_s in ((9 * 3600 + 30 * 60, 11 * 3600 + 30 * 60), (13 * 3600, 15 * 3600)):
        cursor = open_s
        while cursor < close_s:
            times.append(_hms(cursor))
            cursor += step
    return times


def test_parse_day_accepts_separators():
    assert parse_tick_day("2026-12-07") == 20261207
    assert parse_kline_day("2026/12/07") == 20261207
    with pytest.raises(ValueError):
        parse_tick_day("2026-12")


def test_min30_grid_has_eight_bars():
    starts = expected_bar_starts(1800)
    assert starts == ["09:30:00", "10:00:00", "10:30:00", "11:00:00", "13:00:00", "13:30:00", "14:00:00", "14:30:00"]
    assert len(expected_bar_starts(60)) == 240
    assert expected_bar_starts(0) == []


def test_kline_frame_reports_missing_and_duplicate_bars():
    starts = expected_bar_starts(1800)
    full = pd.DataFrame({"time": starts, "period": [1800] * len(starts)})
    error, reports = check_kline(full)
    assert error is None
    assert reports[0].grid_ok
    assert reports[0].expected == 8

    missing = pd.DataFrame({"time": [item for item in starts if item != "10:00:00"], "period": [1800] * 7})
    error, reports = check_kline(missing)
    assert error is None
    assert reports[0].grid_ok is False
    assert reports[0].missing == ["10:00:00"]

    duplicated = pd.DataFrame({"time": starts + ["09:30:00"], "period": [1800] * 9})
    _, reports = check_kline(duplicated)
    assert reports[0].duplicates == 1
    assert reports[0].grid_ok is False

    empty_error, empty_reports = check_kline(pd.DataFrame())
    assert empty_error == "空文件"
    assert empty_reports == []

    bad_error, _ = check_kline(pd.DataFrame({"time": ["bad"], "period": [60]}))
    assert bad_error.startswith("坏行")


def test_tick_gap_ratio_marks_long_hole():
    dense = pd.DataFrame({"time": _dense_ticks()})
    error, report = check_tick(dense)
    assert error is None
    assert report.complete
    assert report.extra_out == 0

    hole = [item for item in _dense_ticks() if not ("10:00:00" <= item <= "10:20:00")]
    _, gapped = check_tick(pd.DataFrame({"time": hole}))
    morning = gapped.sessions[0]
    assert morning.gap_ratio > 0.1
    assert gapped.complete is False

    outside = pd.DataFrame({"time": ["09:15:00", *_dense_ticks()]})
    _, with_auction = check_tick(outside)
    assert with_auction.extra_out == 1
    assert with_auction.complete

    bad_error, _ = check_tick(pd.DataFrame({"time": ["nope"]}))
    assert bad_error.startswith("坏行")
    assert check_tick(pd.DataFrame())[0] == "空文件"
