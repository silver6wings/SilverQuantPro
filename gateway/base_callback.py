from __future__ import annotations

from abc import ABC, abstractmethod

from gateway.base_protocol import BaseOrder


class BaseCallback(ABC):
    """交易推送回调"""

    @abstractmethod
    def register_callback(self) -> None:
        pass

    @abstractmethod
    def unregister_callback(self) -> None:
        pass

    @abstractmethod
    def on_order_status(self, order: BaseOrder) -> None:
        pass

    @abstractmethod
    def on_execution_report(self, report: BaseOrder) -> None:
        pass
