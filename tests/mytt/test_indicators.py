"""MyTT 与项目自定义序列函数的契约。"""
import numpy as np
import pandas as pd

from mytt.MyTT import (
    BARSLAST,
    BETWEEN,
    BOLL,
    CROSS,
    EMA,
    FILTER,
    HHV,
    KDJ,
    LLV,
    MA,
    MACD,
    REF,
    RSI,
    SUM,
)
from mytt.MyTT_custom import COUNT_PLUS, CROSS_PLUS, GETCURRBARSCOUNT, INT, REF_PLUS


def test_moving_average_and_ref_sum():
    close = np.array([1, 2, 3, 4, 5], dtype=float)
    averaged = MA(close, 3)
    assert np.isnan(averaged[0]) and np.isnan(averaged[1])
    assert averaged[2] == 2
    assert averaged[4] == 4

    shifted = REF(close, 1)
    assert np.isnan(shifted[0])
    assert list(shifted[1:]) == [1, 2, 3, 4]
    assert SUM(close, 3)[2] == 6
    assert SUM(close, 0)[-1] == 15
    assert HHV(close, 3)[-1] == 5
    assert LLV(close, 3)[-1] == 3


def test_ema_and_macd_follow_rising_series():
    close = np.arange(1, 80, dtype=float)
    ema_short = EMA(close, 12)
    ema_long = EMA(close, 26)
    assert ema_short[-1] > ema_long[-1]
    dif, dea, macd = MACD(close)
    assert len(dif) == len(dea) == len(macd) == len(close)
    assert dif[-1] > 0
    assert np.isfinite(macd[-1])


def test_cross_and_filter_and_barslast():
    cross = CROSS(np.array([1, 1, 3, 4]), np.array([2, 2, 2, 2]))
    assert list(cross) == [False, False, True, False]

    signal = np.array([0, 1, 1, 1, 1, 1, 0])
    assert list(FILTER(signal, 2)) == [0, 1, 0, 0, 1, 0, 0]
    assert list(BARSLAST(np.array([0, 1, 0, 0]))) == [1, 0, 1, 2]
    assert list(BETWEEN(np.array([1, 5, 9]), 2, 8)) == [False, True, False]


def test_kdj_rsi_boll_are_finite_on_trending_bars():
    close = np.arange(10, 50, dtype=float)
    high = close + 1
    low = close - 1
    k, d, j = KDJ(close, high, low)
    assert len(k) == len(close)
    assert np.isfinite(k[-1]) and np.isfinite(d[-1]) and np.isfinite(j[-1])

    rsi = RSI(close, N=6)
    assert 0 <= rsi[-1] <= 100

    upper, mid, lower = BOLL(close, N=5)
    assert upper[-1] > mid[-1] > lower[-1]


def test_custom_sequence_helpers():
    assert list(GETCURRBARSCOUNT(3)) == [3, 2, 1]
    assert list(INT(pd.Series([1.9, np.nan, -1.2]))) == [1, 0, -1]

    crossed = CROSS_PLUS(pd.Series([1, 3]), pd.Series([2, 2]))
    assert list(crossed) == [False, True]

    counted = COUNT_PLUS(np.array([1, 1, 1, 0]), np.array([1, 2, 3, 0]))
    assert list(counted) == [1, 2, 3, 0]

    referred = REF_PLUS(np.array([10, 20, 30, 40]), np.array([0, 1, 5, 2]))
    assert list(referred) == [10, 10, 10, 20]
