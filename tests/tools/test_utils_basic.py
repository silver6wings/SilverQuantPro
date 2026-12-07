"""代码转换、涨跌停价、交易时段百分位。"""
from datetime import time

import pandas as pd
import pytest

from tools.utils_basic import (
    code_to_gmsymbol,
    code_to_sina_symbol,
    code_to_symbol,
    code_to_tdxsymbol,
    convert_daily_to_monthly,
    convert_daily_to_weekly,
    get_code_exchange,
    get_current_time_percentage,
    get_limit_down_price,
    get_limit_up_price,
    get_limiting_down_rate,
    get_limiting_up_rate,
    get_symbol_exchange,
    gmsymbol_to_code,
    hms_to_past_seconds,
    is_bond,
    is_fund_etf,
    is_in_continuous_auction,
    is_stock,
    is_stock_10cm,
    is_stock_20cm,
    is_stock_30cm,
    is_stock_bj,
    is_stock_code,
    is_stock_cy,
    is_stock_kc,
    is_symbol,
    map_num_to_chr,
    sina_symbol_to_code,
    symbol_to_code,
    symbol_to_gmsymbol,
    symbol_to_tdxsymbol,
    tdxsymbol_to_code,
    time_diff_seconds,
    xt_time_tag_to_hms,
    xt_time_tag_to_past_seconds,
    xt_time_to_hms,
)


@pytest.mark.parametrize(
    ("symbol", "code"),
    [
        ("000001", "000001.SZ"),
        ("300750", "300750.SZ"),
        ("159915", "159915.SZ"),
        ("123456", "123456.SZ"),
        ("600000", "600000.SH"),
        ("688981", "688981.SH"),
        ("510300", "510300.SH"),
        ("113050", "113050.SH"),
        ("830001", "830001.BJ"),
        ("430001", "430001.BJ"),
        ("920001", "920001.BJ"),
        (1, "1.--"),
    ],
)
def test_symbol_and_code_roundtrip(symbol, code):
    assert symbol_to_code(symbol) == code
    if code.endswith(".--"):
        return
    assert code_to_symbol(code) == f"{int(symbol):06d}" if isinstance(symbol, int) else code_to_symbol(code) == str(symbol)
    assert get_symbol_exchange(str(symbol).zfill(6) if isinstance(symbol, int) else symbol) == code.split(".")[1]
    assert get_code_exchange(code) == code.split(".")[1]
    assert gmsymbol_to_code(symbol_to_gmsymbol(symbol)) == code
    assert code_to_gmsymbol(code) == symbol_to_gmsymbol(code_to_symbol(code))


@pytest.mark.parametrize(
    ("code", "sina_symbol", "tdx_symbol"),
    [
        ("000001.SZ", "sz000001", "0000001"),
        ("600000.SH", "sh600000", "1600000"),
        ("830001.BJ", "bj830001", "2830001"),
    ],
)
def test_sina_and_tdx_symbols(code, sina_symbol, tdx_symbol):
    assert code_to_sina_symbol(code) == sina_symbol
    assert sina_symbol_to_code(sina_symbol) == code
    assert code_to_tdxsymbol(code) == tdx_symbol
    assert tdxsymbol_to_code(tdx_symbol) == code


def test_symbol_to_tdxsymbol_uses_digits_only():
    assert symbol_to_tdxsymbol("SH.600000") == "1600000"
    assert symbol_to_tdxsymbol("000001") == "0000001"
    assert symbol_to_tdxsymbol("830001") == "2830001"


def test_unknown_exchange_codes_stay_unchanged():
    assert code_to_sina_symbol("000001.XX") == "000001.XX"
    assert sina_symbol_to_code("xx000001") == "xx000001"
    assert sina_symbol_to_code("short") == "short"
    assert code_to_tdxsymbol("000001.XX") == "000001.XX"
    assert tdxsymbol_to_code("9000001") == "9000001"
    assert tdxsymbol_to_code("123") == "123"


def test_code_to_symbol_rejects_bad_format():
    with pytest.raises(AssertionError):
        code_to_symbol("000001")


@pytest.mark.parametrize(
    ("code", "stock", "cm10", "cm20", "cm30", "etf", "bond", "tradable"),
    [
        ("000001.SZ", True, True, False, False, False, False, True),
        ("300750.SZ", True, False, True, False, False, False, True),
        ("600000.SH", True, True, False, False, False, False, True),
        ("688981.SH", True, False, True, False, False, False, True),
        ("830001.BJ", True, False, False, True, False, False, True),
        ("159915.SZ", False, False, False, False, True, False, True),
        ("510300.SH", False, False, False, False, True, False, True),
        ("113050.SH", False, False, False, False, False, True, True),
        ("123001.SZ", False, False, False, False, False, True, True),
        ("999999.SZ", False, False, False, False, False, False, False),
    ],
)
def test_instrument_kind(code, stock, cm10, cm20, cm30, etf, bond, tradable):
    assert is_stock(code) is stock
    assert is_stock_10cm(code) is cm10
    assert is_stock_20cm(code) is cm20
    assert is_stock_30cm(code) is cm30
    assert is_stock_cy(code) is code.startswith("30")
    assert is_stock_kc(code) is code.startswith("68")
    assert is_stock_bj(code) is cm30
    assert is_fund_etf(code) is etf
    assert is_bond(code) is bond
    assert is_symbol(code) is tradable


def test_sh_prefix_00_is_not_a_stock_code():
    assert is_stock_code("000001.SH") is False
    assert is_stock_code("000001.SZ") is True
    assert is_stock_code("600000.SH") is True


@pytest.mark.parametrize(
    ("code", "up", "down"),
    [
        ("000001.SZ", 1.1, 0.9),
        ("600000.SH", 1.1, 0.9),
        ("300750.SZ", 1.2, 0.8),
        ("688981.SH", 1.2, 0.8),
        ("830001.BJ", 1.3, 0.7),
        ("430001.BJ", 1.3, 0.7),
        ("920001.BJ", 1.3, 0.7),
    ],
)
def test_limit_rates(code, up, down):
    assert get_limiting_up_rate(code) == up
    assert get_limiting_down_rate(code) == down


@pytest.mark.parametrize(
    ("code", "pre_close", "up_price", "down_price"),
    [
        ("000001.SZ", 10.0, 11.0, 9.0),
        ("000001.SZ", 10.06, 11.07, 9.05),
        ("000001.SZ", 10.05, 11.06, 9.05),
        ("300750.SZ", 10.0, 12.0, 8.0),
        ("688001.SH", 16.66, 19.99, 13.33),
        ("830001.BJ", 8.0, 10.4, 5.6),
        ("000001.SZ", 0, 0.0, 0.0),
        ("000001.SZ", None, 0.0, 0.0),
    ],
)
def test_limit_prices_round_half_up(code, pre_close, up_price, down_price):
    assert get_limit_up_price(code, pre_close) == up_price
    assert get_limit_down_price(code, pre_close) == down_price


@pytest.mark.parametrize(
    ("clock", "in_auction"),
    [
        ("09:30", True),
        ("09:29:59", False),
        ("11:30", True),
        ("11:30:01", False),
        ("13:00", True),
        ("12:59:59", False),
        ("14:57", True),
        ("14:57:01", False),
    ],
)
def test_continuous_auction_window(clock, in_auction):
    assert is_in_continuous_auction(clock) is in_auction


@pytest.mark.parametrize(
    ("clock", "percentage"),
    [
        ("09:30:00", 0.0),
        ("11:30:00", 0.5),
        ("11:05:00", 5700 / 14400),
        ("13:00:00", 0.5),
        ("15:00:00", 1.0),
        ("12:00:00", -1),
        ("09:15:00", -1),
    ],
)
def test_session_time_percentage(clock, percentage):
    assert get_current_time_percentage(clock) == pytest.approx(percentage)


@pytest.mark.parametrize(
    ("hour", "minute", "second", "past"),
    [
        (9, 15, 0, 0),
        (9, 30, 0, 0),
        (10, 0, 0, 1800),
        (11, 30, 0, 7200),
        (12, 0, 0, 7200),
        (13, 0, 0, 7200),
        (15, 0, 0, 14400),
        (15, 1, 0, 14400),
    ],
)
def test_hms_to_past_seconds(hour, minute, second, past):
    assert hms_to_past_seconds(hour, minute, second) == past


def test_xt_time_tags_follow_local_clock():
    from datetime import datetime

    moment = datetime(2026, 12, 7, 10, 15, 30)
    assert xt_time_tag_to_hms("20261207 10:15:30") == (10, 15, 30)
    assert xt_time_tag_to_past_seconds("20261207 10:00:00") == 1800
    assert xt_time_to_hms(int(moment.timestamp() * 1000)) == (10, 15, 30)
    assert xt_time_to_hms(12) == (0, 0, 0)


def test_time_diff_seconds_ignores_order():
    assert time_diff_seconds(time(10, 0, 5), time(9, 59, 0)) == 65


def test_map_num_to_chr_bands():
    assert map_num_to_chr(0) == "0"
    assert map_num_to_chr(900) == "9"
    assert map_num_to_chr(1000) == "a"
    assert map_num_to_chr(3500) == "z"
    assert map_num_to_chr(3600) == "A"
    assert map_num_to_chr(6200) == "."


def _daily_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "datetime": [20261207, 20261208, 20261211, 20261214],
            "open": [10.0, 11.0, 12.0, 20.0],
            "high": [12.0, 14.0, 16.0, 22.0],
            "low": [9.0, 10.0, 8.0, 19.0],
            "close": [11.0, 13.0, 15.0, 21.0],
            "volume": [1, 2, 3, 4],
            "amount": [10.0, 20.0, 30.0, 40.0],
        }
    )


def test_daily_to_weekly_uses_last_trade_day():
    weekly = convert_daily_to_weekly(_daily_frame())
    assert list(weekly["datetime"]) == [20261211, 20261214]
    assert weekly.loc[0, "open"] == 10.0
    assert weekly.loc[0, "high"] == 16.0
    assert weekly.loc[0, "low"] == 8.0
    assert weekly.loc[0, "close"] == 15.0
    assert weekly.loc[0, "volume"] == 6
    assert weekly.loc[0, "amount"] == 60.0
    assert weekly.loc[1, "close"] == 21.0
    assert weekly.loc[1, "volume"] == 4


def test_daily_to_monthly_collapses_one_month():
    monthly = convert_daily_to_monthly(_daily_frame())
    assert len(monthly) == 1
    row = monthly.iloc[0]
    assert row["datetime"] == 20261214
    assert row["open"] == 10.0
    assert row["high"] == 22.0
    assert row["low"] == 8.0
    assert row["close"] == 21.0
    assert row["volume"] == 10
    assert row["amount"] == 100.0
