"""A 股时段窗口，左闭右开 [start, stop)。

ORDER 是连续竞价可下单时段。TICK 是 tick 推送，含集合竞价并在收盘多留 30 秒。
KLINE 是 K 线推送，收盘 bar 尾包更晚。
"""

from __future__ import annotations

from datetime import datetime

from data.tick.tick_quote import parse_hms

TradingSessionWindows = list[list[str]] | tuple[tuple[str, str], ...] | None

# 集合竞价：09:15–09:25
# 连续竞价：09:30–11:30、13:00–15:00
ORDER_TRADING_SESSION_WINDOWS: tuple[tuple[str, str], ...] = (
    ("09:15:00", "09:25:00"),
    ("09:30:00", "11:30:00"),
    ("13:00:00", "15:00:00"),
)

# tick 推送：集合竞价前开始，收盘多留 30 秒
TICK_TRADING_SESSION_WINDOWS: tuple[tuple[str, str], ...] = (
    ("09:14:30", "11:30:30"),
    ("12:59:30", "15:00:30"),
)

# K 线推送：下午 stop 延后，等 5 分钟收盘 bar 尾包（实测部分代码 ~15:06+ 才到）
KLINE_TRADING_SESSION_WINDOWS: tuple[tuple[str, str], ...] = (
    ("09:14:30", "11:45:30"),
    ("12:59:30", "15:45:30"),
)


def _seconds(text: str) -> int:
    hour, minute, second = parse_hms(text)
    return hour * 3600 + minute * 60 + second


def has_trading_session_windows(windows: TradingSessionWindows) -> bool:
    return bool(windows)


def is_open_day(day: datetime | None = None) -> bool:
    """A 股是否交易日。日历走 sina，内存 / 文件 / 网络三层缓存。"""
    from tools.utils_cache import check_is_open_day

    if day is None:
        day = datetime.now()
    return check_is_open_day(day.strftime("%Y-%m-%d"))


def in_trading_session(now: datetime, windows: TradingSessionWindows = None) -> bool:
    current = now.hour * 3600 + now.minute * 60 + now.second
    active = windows if windows is not None else TICK_TRADING_SESSION_WINDOWS
    return any(_seconds(start) <= current < _seconds(stop) for start, stop in active)
