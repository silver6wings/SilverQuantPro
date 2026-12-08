"""
Tick 行情订阅：只对接 consumer。

整合 AM_NATS / AM_DIRECT / XT_NATS / XT_DIRECT。管 code list 和 dispatch 间隔，
按 interval 聚合，每个周期最多交付一次，同 code 只留最新 quote，并记下 received_ms。

不看时钟，也不缓存。start() 订阅，stop() 退订，都立刻返回。
回调和当日缓存由 TickManager 通过 set_batch_handler 接上；交易时段由 scheduler 决定何时 start/stop。
"""
from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Protocol

from data.tick.tick_quote import QuoteDispatchBatch
from tools.utils_time import now_ms

logger = logging.getLogger(__name__)

# -----------------------
# 类型别名与模块常量
# -----------------------

RawQuotes = dict[str, Any]
BackendQuoteCallback = Callable[[QuoteDispatchBatch], None]
_SUB_OK = 0          # subscribe / unsubscribe 成功
_SUB_FAIL = -1       # subscribe / unsubscribe 失败

_DEFAULT_LOG_NAME = "tick_subscriber"
_DEFAULT_DISPATCH_INTERVAL = 1.0              # 后端 batch 间隔（秒）

BatchHandler = Callable[[QuoteDispatchBatch, datetime], None]


# -----------------------
# 消费端类型
# -----------------------

class ConsumerType(str, Enum):
    AM_NATS = "am_nats"
    AM_DIRECT = "am_direct"
    XT_NATS = "xt_nats"
    XT_DIRECT = "xt_direct"


# -----------------------
# 行情后端：Protocol / 批量缓冲 / 直连 / 工厂
# -----------------------

class QuoteBackend(Protocol):
    def subscribe_whole_quote(self, code_list: list[str], callback: BackendQuoteCallback) -> int:
        """成功返回 0，失败返回 -1。"""

    def unsubscribe_quote(self) -> int:
        """成功返回 0，失败返回 -1。"""


class _QuoteBatchBuffer:
    """按 interval 聚合 tick quote（TickQuoteDict）后回调；空 batch 不触发。"""

    def __init__(self, interval: float, label: str) -> None:
        self.interval = interval
        self._label = label
        self._lock = threading.Lock()
        self._callback: BackendQuoteCallback | None = None
        self._quotes: RawQuotes = {}
        self._received_ms: dict[str, int] = {}
        self._callback_running = False
        self._running = False
        self._thread: threading.Thread | None = None

    def start(self, callback: BackendQuoteCallback) -> bool:
        with self._lock:
            if self._callback is not None:
                return False
            self._callback = callback
            self._quotes = {}
            self._received_ms = {}
        if not self._running:
            self._running = True
            self._thread = threading.Thread(
                target=self._loop,
                name=f"{self._label}-dispatch",
                daemon=True,
            )
            self._thread.start()
        return True

    def stop(self) -> bool:
        with self._lock:
            if self._callback is None:
                return False
            self._callback = None
            self._quotes = {}
            self._received_ms = {}
        self._running = False
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=self.interval + 1.0)
        return True

    def push(self, payload: RawQuotes) -> None:
        receive_ms = now_ms()
        with self._lock:
            if self._callback is None:
                return
            for code, quote in payload.items():
                self._quotes[str(code)] = quote
                self._received_ms[str(code)] = receive_ms

    def _loop(self) -> None:
        while self._running:
            time.sleep(self.interval)
            self._dispatch_once()

    def _dispatch_once(self) -> None:
        """每个 interval 最多回调一次。callback 期间到达的 quote 留在 buffer，同 code 覆盖。"""
        if not self._running or self._callback_running:
            return
        with self._lock:
            if self._callback is None or not self._quotes:
                return
            quotes, self._quotes = self._quotes, {}
            received_ms, self._received_ms = self._received_ms, {}
            callback = self._callback
        batch = QuoteDispatchBatch(quotes=quotes, received_ms=received_ms)
        self._callback_running = True
        try:
            callback(batch)
        except Exception:
            logger.exception("%s callback failed", self._label)
        finally:
            self._callback_running = False


class AmazingDirectQuoteBackend:
    """AmazingData 直连后端，包装 data.delegate.amazing_delegate.AmazingTickSubscriber。

    限制：Amazing SDK 的 SubscribeData.run() 无法在同进程内干净地 stop 后再 restart；
    stop 仅禁用 callback，底层订阅线程仍阻塞在 run()。午休 stop、下午再 start 不适合这条后端。
    """

    def __init__(self, interval: float = _DEFAULT_DISPATCH_INTERVAL) -> None:
        self._buffer = _QuoteBatchBuffer(interval, "am-direct")
        self._subscriber: Any = None

    def subscribe_whole_quote(self, code_list: list[str], callback: BackendQuoteCallback) -> int:
        from data.delegate.amazing_delegate import AmazingTickSubscriber

        if not self._buffer.start(callback):
            return _SUB_FAIL
        self._subscriber = AmazingTickSubscriber()
        self._subscriber.set_sub_code_list(code_list)
        self._subscriber.start_sub(self._buffer.push)
        logger.info(
            "amazing direct subscribed %d codes, interval=%s",
            len(code_list),
            self._buffer.interval,
        )
        return _SUB_OK

    def unsubscribe_quote(self) -> int:
        if not self._buffer.stop():
            return _SUB_FAIL
        if self._subscriber is not None:
            self._subscriber.stop_sub()
        logger.info("amazing direct unsubscribed (callback stopped; SDK thread may still run)")
        return _SUB_OK


class XtdataQuoteBackend:
    """xtdata 直连后端：归一化为统一 tick quote，按 interval 批量回调。"""

    def __init__(self, interval: float = _DEFAULT_DISPATCH_INTERVAL) -> None:
        self._buffer = _QuoteBatchBuffer(interval, "xt-direct")
        self._seq: int | None = None
        from xtquant import xtdata

        xtdata.enable_hello = False
        self._xtdata = xtdata

    def subscribe_whole_quote(self, code_list: list[str], callback: BackendQuoteCallback) -> int:
        if self._seq is not None:
            return _SUB_FAIL
        if not self._buffer.start(callback):
            return _SUB_FAIL
        seq = self._xtdata.subscribe_whole_quote(code_list, callback=self._on_raw)
        if seq < 0:
            self._buffer.stop()
            return _SUB_FAIL
        self._seq = seq
        logger.info(
            "xtdata subscribed %d codes, seq=%s, interval=%s",
            len(code_list),
            seq,
            self._buffer.interval,
        )
        return _SUB_OK

    def unsubscribe_quote(self) -> int:
        if self._seq is None:
            return _SUB_FAIL
        self._xtdata.unsubscribe_quote(self._seq)
        self._seq = None
        self._buffer.stop()
        logger.info("xtdata unsubscribed")
        return _SUB_OK

    def _on_raw(self, raw: dict[str, Any]) -> None:
        from data.tick.xtquant.tick_adapter import quotes_to_tick_payload

        payload = quotes_to_tick_payload(raw)
        if payload:
            self._buffer.push(payload)


def _build_backend(consumer_type: ConsumerType, dispatch_interval: float) -> QuoteBackend:
    if consumer_type is ConsumerType.AM_NATS:
        from data.tick.amazing.nats_consumer import AmazingNatsConsumer

        return AmazingNatsConsumer(interval=dispatch_interval)

    if consumer_type is ConsumerType.AM_DIRECT:
        return AmazingDirectQuoteBackend(interval=dispatch_interval)

    if consumer_type is ConsumerType.XT_NATS:
        from data.tick.xtquant.nats_consumer import XtquantNatsConsumer

        return XtquantNatsConsumer(interval=dispatch_interval)

    if consumer_type is ConsumerType.XT_DIRECT:
        return XtdataQuoteBackend(interval=dispatch_interval)

    raise ValueError(f"unknown consumer_type: {consumer_type!r}")


# -----------------------
# TickSubscriber 主类
# -----------------------

@dataclass
class TickSubscriber:
    """对接 consumer：start 订阅，stop 退订，按 interval 把最新 quote 交给 handler。"""

    consumer_type: ConsumerType                          # AM_NATS / AM_DIRECT / XT_NATS / XT_DIRECT
    code_list: list[str]                                 # 订阅 code；NATS 传 [] 接收 producer 全量
    dispatch_interval: float = _DEFAULT_DISPATCH_INTERVAL  # 后端 batch 间隔（秒）

    _backend: QuoteBackend = field(init=False, repr=False)
    _subscribed: bool = field(default=False, init=False, repr=False)
    _batch_handler: BatchHandler | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        self._backend = _build_backend(self.consumer_type, self.dispatch_interval)

    def set_batch_handler(self, handler: BatchHandler) -> None:
        """TickManager 用来接收原始 batch（含 received_ms）。"""
        self._batch_handler = handler

    @property
    def is_subscribed(self) -> bool:
        return self._subscribed

    def update_code_list(self, code_list: list[str]) -> None:
        """更新订阅 code 列表。NATS 后端热更新过滤；XT_DIRECT 会 unsub/resub；AM_DIRECT 仅缓存待下次 sub。"""
        self.code_list = list(code_list)
        if not self._subscribed:
            return
        update = getattr(self._backend, "update_code_list", None)
        if update is not None:
            update(self.code_list)
        elif self.consumer_type is ConsumerType.XT_DIRECT:
            self._do_unsubscribe("code_list change")
            self._do_subscribe("code_list change")

    def start(self) -> None:
        """订阅并返回。consumer 在自己的线程里按 interval 回调。重复调用无效果。"""
        if self._subscribed:
            return
        self._log(
            f"start; consumer={self.consumer_type.value}, "
            f"codes={len(self.code_list)}, interval={self.dispatch_interval}s"
        )
        self._do_subscribe("start")

    def stop(self) -> None:
        """退订并返回。未订阅时无效果。"""
        if not self._subscribed:
            return
        self._do_unsubscribe("stop")

    def _dispatch_batch(self, batch: QuoteDispatchBatch) -> None:
        if self._batch_handler is None:
            return
        self._batch_handler(batch, datetime.now())

    def _do_subscribe(self, reason: str) -> None:
        def backend_callback(batch: QuoteDispatchBatch) -> None:
            if not batch.quotes:
                return
            self._dispatch_batch(batch)

        result = self._backend.subscribe_whole_quote(self.code_list, backend_callback)
        if result != _SUB_OK:
            self._log(f"subscribe failed ({reason})")
            return
        self._subscribed = True
        self._log(f"subscribed {len(self.code_list)} codes ({reason})")

    def _do_unsubscribe(self, reason: str) -> None:
        result = self._backend.unsubscribe_quote()
        if result != _SUB_OK:
            self._log(f"unsubscribe failed ({reason})")
            self._subscribed = False
            return
        self._subscribed = False
        self._log(f"unsubscribed ({reason})")

    def _log(self, message: str) -> None:
        logger.info("[%s] %s", _DEFAULT_LOG_NAME, message)
