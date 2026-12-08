"""发布代码的初级测试。

只覆盖不依赖行情终端、NATS、交易柜台和外部网络的逻辑。
行情接入、实盘网关、消息推送的网络调用留到后续迭代。
"""
from types import SimpleNamespace

import pytest

from gateway.base_protocol import BaseAsset, BaseOrder, BasePosition


class RecordingDelegate:
    """记下买卖委托，不连接柜台。"""

    def __init__(self, cash: float = 1_000_000.0, orders: list | None = None):
        self.cash = cash
        self.orders = list(orders or [])
        self.market_opens: list[dict] = []
        self.limit_opens: list[dict] = []
        self.market_closes: list[dict] = []
        self.limit_closes: list[dict] = []

    def check_asset(self) -> BaseAsset:
        return BaseAsset(self.cash, 0.0, 0.0, self.cash)

    def check_orders(self) -> list[BaseOrder]:
        return self.orders

    def check_positions(self) -> list[BasePosition]:
        return []

    def get_holding_position_count(self, positions: list[BasePosition], only_stock: bool = False) -> int:
        return sum(1 for position in positions if position.volume > 0)

    def order_market_open(self, **kwargs) -> None:
        self.market_opens.append(kwargs)

    def order_limit_open(self, **kwargs) -> None:
        self.limit_opens.append(kwargs)

    def order_market_close(self, **kwargs) -> None:
        self.market_closes.append(kwargs)

    def order_limit_close(self, **kwargs) -> None:
        self.limit_closes.append(kwargs)

    def shutdown(self) -> None:
        return None


def position(code: str = "000001.SZ", volume: int = 1000, can_use: int = 1000, open_price: float = 10.0) -> BasePosition:
    return BasePosition(code, volume, can_use, open_price, open_price * volume)


def quote(**overrides) -> dict:
    payload = {
        "lastPrice": 10.0,
        "open": 10.0,
        "high": 10.2,
        "low": 9.8,
        "lastClose": 10.0,
        "volume": 1000,
        "amount": 10000.0,
    }
    payload.update(overrides)
    return payload


def buy_parameters(**overrides):
    values = dict(
        order_premium=0.02,
        slot_capacity=100_000,
        slot_count=2,
        daily_buy_max=5,
        once_buy_limit=2,
        risk_control=False,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def sell_parameters(**overrides):
    values = dict(
        order_premium=0.03,
        hard_time_range=["09:31", "14:57"],
        earn_limit=1.10,
        risk_limit=0.95,
        risk_tight=0.0,
        safe_time_range=["09:31", "09:50"],
        safe_rate=0.04,
        safe_break_rate=None,
        safe_use_high=False,
        switch_time_range=["09:35", "14:57"],
        switch_hold_days=2,
        switch_demand_daily_up=0.03,
        fall_time_range=["09:40", "14:57"],
        fall_from_top=[(1.08, 9.99, 0.05), (1.03, 1.08, 0.03)],
        return_time_range=["09:45", "14:57"],
        return_of_profit=[(1.05, 1.15, 0.40)],
        order_percent=1.0,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


@pytest.fixture
def delegate() -> RecordingDelegate:
    return RecordingDelegate()


@pytest.fixture(autouse=True)
def _reset_strategy_context():
    from framework.context.base_context import Context

    Context._instance = None
    yield
    Context._instance = None
