"""
K 线订阅：只对接 Amazing K 线 NATS consumer。

管 code list 和 dispatch 间隔。不看时钟，也不缓存。
start() 订阅，stop() 退订，都立刻返回。
回调和当日缓存由 KlineManager 通过 set_batch_handler 接上；
交易时段由 scheduler 决定何时 start/stop。
"""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from data.kline.kline_entity import KlineDispatchBatch

logger = logging.getLogger(__name__)

KlineBatchHandler = Callable[[KlineDispatchBatch, datetime], None]

_SUB_OK = 0

_DEFAULT_LOG_NAME = "kline_subscriber"
_DEFAULT_DISPATCH_INTERVAL = 1.0


class KlineBackend(Protocol):
    def subscribe_kline(self, code_list: list[str], callback: Callable[[KlineDispatchBatch], None]) -> int:
        ...

    def unsubscribe_kline(self) -> int:
        ...

    def update_code_list(self, code_list: list[str]) -> None:
        ...


@dataclass
class KlineSubscriber:
    """对接 K 线 consumer：start 订阅，stop 退订，按 interval 把 batch 交给 handler。"""

    code_list: list[str]
    dispatch_interval: float = _DEFAULT_DISPATCH_INTERVAL

    _backend: KlineBackend = field(init=False, repr=False)
    _subscribed: bool = field(default=False, init=False, repr=False)
    _batch_handler: KlineBatchHandler | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        from data.kline.amazing.nats_consumer import AmazingKlineNatsConsumer

        self._backend = AmazingKlineNatsConsumer(interval=self.dispatch_interval)

    def set_batch_handler(self, handler: KlineBatchHandler) -> None:
        """KlineManager 用来接收原始 batch（含 received_ms）。"""
        self._batch_handler = handler

    @property
    def is_subscribed(self) -> bool:
        return self._subscribed

    def update_code_list(self, code_list: list[str]) -> None:
        self.code_list = list(code_list)
        if self._subscribed:
            self._backend.update_code_list(self.code_list)

    def start(self) -> None:
        """订阅并返回。consumer 在自己的线程里按 interval 回调。重复调用无效果。"""
        if self._subscribed:
            return
        self._log(f"start; codes={len(self.code_list)}, interval={self.dispatch_interval}s")
        self._do_subscribe("start")

    def stop(self) -> None:
        """退订并返回。未订阅时无效果。"""
        if not self._subscribed:
            return
        self._do_unsubscribe("stop")

    def _dispatch_batch(self, batch: KlineDispatchBatch) -> None:
        if self._batch_handler is None:
            return
        self._batch_handler(batch, datetime.now())

    def _do_subscribe(self, reason: str) -> None:
        def backend_callback(batch: KlineDispatchBatch) -> None:
            self._dispatch_batch(batch)

        result = self._backend.subscribe_kline(self.code_list, backend_callback)
        if result != _SUB_OK:
            self._log(f"subscribe failed ({reason})")
            return
        self._subscribed = True
        self._log(f"subscribed {len(self.code_list)} codes ({reason})")

    def _do_unsubscribe(self, reason: str) -> None:
        result = self._backend.unsubscribe_kline()
        if result != _SUB_OK:
            self._log(f"unsubscribe failed ({reason})")
            self._subscribed = False
            return
        self._subscribed = False
        self._log(f"unsubscribed ({reason})")

    def _log(self, message: str) -> None:
        logger.info("[%s] %s", _DEFAULT_LOG_NAME, message)
