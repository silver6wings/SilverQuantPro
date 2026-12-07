"""Tick 聚合、当日缓存、parquet 落盘。"""
import array
import importlib.util
from datetime import date, datetime, timedelta

import pytest

from data.tick.tick_quote import (
    TICK_ROW_WIDTH,
    QuoteDispatchBatch,
    build_tick_quote,
    hms_to_timestamp_ms,
    new_tick_buffer,
)
from framework.real_time.kline_manager import code_parquet_path as kline_path
from framework.real_time.kline_manager import load_code_klines, save_code_klines
from framework.real_time.tick_manager import (
    TickManager,
    code_parquet_path,
    day_int,
    prune_old_days,
)
from framework.real_time.tick_subscriber import _QuoteBatchBuffer
from data.kline.kline_entity import build_kline_bar
from data.kline.kline_store import bar_to_store_row


DAY = 20261207


def _quote(price: float, hms: str = "10:00:01"):
    return build_tick_quote(
        timestamp=hms_to_timestamp_ms(DAY, hms),
        last_close=10,
        open=10,
        high=max(10, price),
        low=min(10, price),
        last_price=price,
        volume=100,
        amount=1000,
    )


def test_batch_buffer_keeps_latest_quote_per_code():
    seen = []
    buffer = _QuoteBatchBuffer(10, "test")
    buffer._callback = seen.append
    buffer._running = True
    buffer.push({"000001.SZ": _quote(10.1), "600000.SH": _quote(8.1)})
    buffer.push({"000001.SZ": _quote(10.4, "10:00:02")})
    buffer._dispatch_once()

    assert len(seen) == 1
    assert seen[0].quotes["000001.SZ"]["lastPrice"] == 10.4
    assert seen[0].quotes["600000.SH"]["lastPrice"] == 8.1
    assert seen[0].received_ms["000001.SZ"] >= seen[0].received_ms["600000.SH"]

    buffer._dispatch_once()
    assert len(seen) == 1
    assert buffer.stop() is True


def test_batch_buffer_holds_quotes_while_callback_is_running():
    seen = []
    buffer = _QuoteBatchBuffer(10, "test")
    buffer._callback = seen.append
    buffer._running = True
    buffer._callback_running = True
    buffer.push({"000001.SZ": _quote(10.1)})
    buffer._dispatch_once()
    assert seen == []

    buffer._callback_running = False
    buffer._dispatch_once()
    assert len(seen) == 1
    buffer.stop()


def test_tick_manager_records_today_and_skips_duplicates(tmp_path):
    manager = TickManager(record_tick_today=True, save_tick_history=True, root=str(tmp_path), retention_days=30)
    moment = datetime(2026, 12, 7, 10, 0, 2)
    local = hms_to_timestamp_ms(DAY, "10:00:02")
    batch = QuoteDispatchBatch(quotes={"000001.SZ": _quote(10.2)}, received_ms={"000001.SZ": local})
    manager._on_batch(batch, moment)
    manager._on_batch(batch, moment)
    rows = manager.today_ticks("000001.SZ")
    assert len(rows) == 1
    assert manager.today_ticks("missing") == []

    changed = QuoteDispatchBatch(
        quotes={"000001.SZ": _quote(10.3, "10:00:03")},
        received_ms={"000001.SZ": hms_to_timestamp_ms(DAY, "10:00:03")},
    )
    manager._on_batch(changed, datetime(2026, 12, 7, 10, 0, 3))
    assert len(manager.today_ticks("000001.SZ")) == 2

    callbacks = []
    manager.on_quotes = lambda hour, minute, second, quotes: callbacks.append((hour, minute, second, set(quotes)))
    manager._on_batch(changed, datetime(2026, 12, 7, 10, 0, 4))
    assert callbacks == [(10, 0, 4, {"000001.SZ"})]


def _require_parquet():
    if importlib.util.find_spec("pyarrow") is None and importlib.util.find_spec("fastparquet") is None:
        pytest.skip("当前环境没有 pyarrow / fastparquet，跳过 parquet 落盘")


def test_tick_manager_saves_and_prunes_history(tmp_path):
    _require_parquet()
    manager = TickManager(record_tick_today=True, save_tick_history=True, root=str(tmp_path), retention_days=30)
    buf = new_tick_buffer()
    buf.extend([0.0] * TICK_ROW_WIDTH)
    empty = array.array("d")
    today = date.today()
    saved = manager.save_day(today, [("000001.SZ", buf), ("600000.SH", empty)])
    assert saved == 1
    assert code_parquet_path(tmp_path, day_int(today), "000001.SZ").is_file()
    assert manager.history_ticks(day_int(today), "000001.SZ")
    assert manager.history_ticks(day_int(today + timedelta(days=1)), "000001.SZ") == []

    old = tmp_path / "20200101"
    old.mkdir()
    assert prune_old_days(tmp_path, 30, today) == 1
    assert not old.exists()
    assert prune_old_days(tmp_path, 0, date(2026, 12, 7)) == 0
    assert day_int(datetime(2026, 12, 7, 15, 5)) == 20261207


def test_tick_manager_start_requires_subscriber():
    manager = TickManager()
    try:
        manager.start()
    except RuntimeError as exc:
        assert "subscriber" in str(exc)
    else:
        raise AssertionError("start without subscriber should fail")
    manager.stop()


def test_kline_history_roundtrip(tmp_path):
    _require_parquet()
    row = bar_to_store_row(
        build_kline_bar(
            timestamp=hms_to_timestamp_ms(DAY, "09:30:00"),
            period=60,
            open=10,
            high=11,
            low=9,
            close=10.5,
            volume=100,
            amount=1000,
        ),
        hms_to_timestamp_ms(DAY, "09:30:01"),
    )
    assert save_code_klines(tmp_path, DAY, "000001.SZ", [row]) is True
    assert kline_path(tmp_path, DAY, "000001.SZ").is_file()
    loaded = load_code_klines(tmp_path, DAY, "000001.SZ")
    assert loaded[0][1] == row[1]
    assert loaded[0][6] == 10.5
    assert load_code_klines(tmp_path, DAY, "missing") is None
    assert save_code_klines(tmp_path, DAY, "empty", []) is False
