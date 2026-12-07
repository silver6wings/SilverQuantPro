"""统一 tick 契约：归一化、去重、parquet 往返。"""
import pytest

from data.tick.tick_quote import (
    TICK_ROW_WIDTH,
    TickCol,
    TickQuote,
    append_tick_quote,
    build_tick_quote,
    hms_to_timestamp_ms,
    is_tick_quote,
    new_tick_buffer,
    parquet_dataframe_to_rows,
    quote_to_store_row,
    quotes_to_store_payload,
    resolve_tick_quote,
    rows_to_parquet_dataframe,
    tick_buffer_to_rows,
)
from data.tick.xtquant.tick_adapter import quote_to_tick_payload, quotes_to_tick_payload


DAY = 20261207


def _ts(hms: str) -> int:
    return hms_to_timestamp_ms(DAY, hms)


def _quote(**overrides):
    payload = dict(
        timestamp=_ts("10:00:01"),
        last_close=10.123456,
        open=10.0,
        high=10.5,
        low=9.5,
        last_price=10.2,
        volume=100.9,
        amount=1234.567,
    )
    payload.update(overrides)
    return build_tick_quote(**payload)


def test_build_tick_quote_normalizes_precision():
    extra = {"src": "xt"}
    quote = _quote(extra=extra)
    extra["src"] = "mutated"

    assert quote["lastClose"] == 10.1235
    assert quote["volume"] == 100
    assert quote["amount"] == 1234.57
    assert quote["extra"] == {"src": "xt"}
    assert "extra" not in _quote()


def test_none_numbers_become_zero():
    quote = _quote(last_close=None, volume=None, amount=None, last_price=None)
    assert quote["lastClose"] == 0.0
    assert quote["lastPrice"] == 0.0
    assert quote["volume"] == 0
    assert quote["amount"] == 0.0


def test_tick_quote_from_dict_collects_unknown_fields():
    parsed = TickQuote.from_dict({"timestamp": _ts("10:00:01"), "lastPrice": 10.2, "foo": 1})
    assert parsed.lastPrice == 10.2
    assert parsed.extra == {"foo": 1}
    assert parsed.to_dict()["extra"]["foo"] == 1

    with pytest.raises(ValueError):
        TickQuote.from_dict({"lastPrice": 1})


def test_is_tick_quote_requires_timestamp():
    assert is_tick_quote({"timestamp": 1})
    assert not is_tick_quote({"time": 1})
    assert not is_tick_quote(["timestamp"])


def test_store_row_and_parquet_roundtrip():
    quote = _quote()
    local = _ts("10:00:02")
    row = quote_to_store_row(quote, local)
    assert len(row) == TICK_ROW_WIDTH
    assert row[TickCol.LOCAL] == local
    assert row[TickCol.VOLUME] == 100

    frame = rows_to_parquet_dataframe([row])
    assert frame.loc[0, "time"] == "10:00:01"
    assert frame.loc[0, "local"] == "10:00:02"
    assert list(frame.columns)[0] == "local"

    restored = parquet_dataframe_to_rows(frame, DAY)
    assert restored[0][TickCol.TIMESTAMP] == quote["timestamp"]
    assert restored[0][TickCol.LAST_PRICE] == pytest.approx(10.2)
    assert restored[0][TickCol.VOLUME] == 100
    assert restored[0][TickCol.AMOUNT] == pytest.approx(1234.57)


def test_append_skips_duplicate_exchange_quote():
    buf = new_tick_buffer()
    quote = _quote()
    assert append_tick_quote(buf, quote, _ts("10:00:02")) is True
    assert append_tick_quote(buf, quote, _ts("10:00:03")) is False
    assert len(tick_buffer_to_rows(buf)) == 1

    changed = _quote(last_price=10.3)
    assert append_tick_quote(buf, changed, _ts("10:00:04")) is True
    rows = tick_buffer_to_rows(buf)
    assert len(rows) == 2
    assert rows[1][TickCol.LAST_PRICE] == pytest.approx(10.3)
    assert rows[1][TickCol.LOCAL] == _ts("10:00:04")


def test_quotes_to_store_payload_uses_received_time():
    quote = _quote()
    received = _ts("10:00:08")
    payload = quotes_to_store_payload(
        {"000001.SZ": quote, "bad": "nope"},
        {"000001.SZ": received},
        default_local_ms=1,
    )
    assert set(payload) == {"000001.SZ"}
    assert payload["000001.SZ"][TickCol.LOCAL] == received


def test_resolve_xtdata_raw_quote():
    raw = {
        "time": _ts("10:00:01"),
        "lastPrice": 10.2,
        "lastClose": 10,
        "open": 10,
        "high": 10.5,
        "low": 9.8,
        "volume": 100,
        "amount": 1000,
        "askPrice": [10.21, 10.22],
        "bidPrice": [10.19],
        "askVol": [11, None, 13],
        "bidVol": "not-a-list",
    }
    resolved = resolve_tick_quote(raw)
    assert resolved["timestamp"] == raw["time"]
    assert resolved["askPrice1"] == 10.21
    assert resolved["askPrice3"] == 0.0
    assert resolved["bidPrice2"] == 0.0
    assert resolved["askVol2"] == 0
    assert resolved["bidVol1"] == 0
    assert resolve_tick_quote("bad") is None
    assert resolve_tick_quote(_quote())["lastPrice"] == pytest.approx(10.2)


def test_xt_adapter_batch_skips_invalid_items():
    assert quote_to_tick_payload({"lastPrice": 1}) is None
    batch = quotes_to_tick_payload(
        {
            "000001.SZ": {"time": _ts("10:00:01"), "lastPrice": 10.2, "volume": 5},
            "600000.SH": ["nope"],
            1: {"time": 1},
        }
    )
    assert set(batch) == {"000001.SZ"}
    assert batch["000001.SZ"]["volume"] == 5
    assert quotes_to_tick_payload({}) is None
