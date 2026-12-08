"""K 线周期、bar 契约，以及内存行和 parquet 往返。"""
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from data.kline.amazing.kline_time import (
    amazing_kline_time_to_epoch_ms,
    amazing_kline_time_to_naive_local,
)
from data.kline.kline_entity import (
    KlinePeriodName,
    build_kline_bar,
    is_kline_bar,
    resolve_period_seconds,
)
from data.kline.kline_store import (
    KlineCol,
    bar_to_store_row,
    parquet_dataframe_to_rows,
    rows_from_bucket,
    rows_to_parquet_dataframe,
    upsert_bar,
)
from data.tick.tick_quote import hms_to_timestamp_ms


DAY = 20261207


@pytest.mark.parametrize(
    ("name", "seconds"),
    [
        (KlinePeriodName.MIN1, 60),
        ("min5", 300),
        ("5min", 300),
        ("m15", 900),
        ("1h", 3600),
        ("hour1", 3600),
        ("120min", 7200),
        ("  Min30 ", 1800),
    ],
)
def test_period_aliases(name, seconds):
    assert resolve_period_seconds(name) == seconds


def test_unknown_period_is_rejected():
    with pytest.raises(ValueError):
        resolve_period_seconds("min7")


def test_build_kline_bar_and_tick_rejection():
    bar = build_kline_bar(
        timestamp=hms_to_timestamp_ms(DAY, "09:30:00"),
        period=60,
        open=10.123456,
        high=10.5,
        low=9.5,
        close=10.2,
        volume=100.2,
        amount=20.009,
    )
    assert bar["open"] == 10.1235
    assert bar["volume"] == 100
    assert bar["amount"] == 20.01
    assert is_kline_bar(bar)
    assert not is_kline_bar({**bar, "lastPrice": 10.2})
    assert not is_kline_bar({"timestamp": 1})


def test_shanghai_clock_is_not_read_as_utc():
    expected = int(datetime(2026, 12, 7, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    assert amazing_kline_time_to_epoch_ms(pd.Timestamp("2026-12-07 09:30:00")) == expected
    aware = pd.Timestamp("2026-12-07 01:30:00", tz="UTC")
    assert amazing_kline_time_to_epoch_ms(aware) == expected
    assert amazing_kline_time_to_naive_local(aware) == pd.Timestamp("2026-12-07 09:30:00")


def test_upsert_keeps_latest_bar_and_orders_by_time():
    early = bar_to_store_row(
        build_kline_bar(timestamp=hms_to_timestamp_ms(DAY, "09:31:00"), period=60, open=1, high=2, low=1, close=2, volume=10, amount=20),
        hms_to_timestamp_ms(DAY, "09:31:01"),
    )
    late = bar_to_store_row(
        build_kline_bar(timestamp=hms_to_timestamp_ms(DAY, "09:30:00"), period=60, open=3, high=4, low=3, close=4, volume=30, amount=40),
        hms_to_timestamp_ms(DAY, "09:30:01"),
    )
    replaced = bar_to_store_row(
        build_kline_bar(timestamp=hms_to_timestamp_ms(DAY, "09:30:00"), period=60, open=5, high=6, low=4, close=5.5, volume=50, amount=60),
        hms_to_timestamp_ms(DAY, "09:30:02"),
    )
    bucket = {}
    upsert_bar(bucket, early)
    upsert_bar(bucket, late)
    upsert_bar(bucket, replaced)
    rows = rows_from_bucket(bucket)
    assert len(rows) == 2
    assert rows[0][KlineCol.CLOSE] == 5.5
    assert rows[1][KlineCol.CLOSE] == 2

    frame = rows_to_parquet_dataframe(rows)
    assert list(frame["time"]) == ["09:30:00", "09:31:00"]
    restored = parquet_dataframe_to_rows(frame, DAY)
    assert restored[0][KlineCol.VOLUME] == 50
    assert restored[0][KlineCol.TIMESTAMP] == rows[0][KlineCol.TIMESTAMP]
    assert restored[1][KlineCol.CLOSE] == pytest.approx(2)
