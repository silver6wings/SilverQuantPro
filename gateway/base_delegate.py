from __future__ import annotations

from abc import ABC, abstractmethod

from gateway.base_callback import BaseCallback
from gateway.base_protocol import BaseAsset, BaseOrder, BasePosition


DEFAULT_STRATEGY_NAME = '空策略'


class BaseDelegate(ABC):
    def __init__(self):
        self.callback: BaseCallback | None = None

    @abstractmethod
    def shutdown(self):
        pass

    @abstractmethod
    def check_asset(self) -> BaseAsset:
        pass

    @abstractmethod
    def check_orders(self) -> list[BaseOrder]:
        pass

    @abstractmethod
    def check_positions(self) -> list[BasePosition]:
        pass

    @abstractmethod
    def order_market_open(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @abstractmethod
    def order_market_close(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @abstractmethod
    def order_limit_open(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @abstractmethod
    def order_limit_close(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @abstractmethod
    def order_cancel_all(
        self,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @abstractmethod
    def order_cancel_buy(
        self,
        code: str,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @abstractmethod
    def order_cancel_sell(
        self,
        code: str,
        strategy_name: str = DEFAULT_STRATEGY_NAME,
    ):
        pass

    @staticmethod
    def is_position_holding(
        position: BasePosition,
    ) -> bool:
        return False

    @abstractmethod
    def get_holding_position_count(
        self,
        positions: list[BasePosition],
        only_stock: bool = False,
    ) -> int:
        return 0
