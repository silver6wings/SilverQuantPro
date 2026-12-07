"""Tick 数据总入口：业务回调、当日缓存、parquet 落盘。

TickSubscriber 只跟 consumer 收行情。本类持有 subscriber，start/stop 转给它。
交易时段和 15:05 落盘由 scheduler 的任务调用 start、stop、save_today，这里不再轮询时钟。
"""
from __future__ import annotations

import array
import logging
import shutil
import threading
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from data.tick.tick_quote import (
    TICK_ROW_WIDTH,
    QuoteDispatchBatch,
    append_tick_quote,
    local_ms_from_hms,
    new_tick_buffer,
    parquet_dataframe_to_buffer,
    resolve_tick_quote,
    tick_buffer_to_parquet_dataframe,
    tick_buffer_to_rows,
)
from framework.real_time.tick_subscriber import TickSubscriber
from framework.real_time.trading_session import is_open_day

logger = logging.getLogger(__name__)

DEFAULT_SAVE_TICK_HISTORY_TIME = "15:05"            # 每日落盘时刻，由 scheduler 触发 save_today
DEFAULT_TICK_HISTORY_DIR = "_cache/tick_history"    # parquet 根目录：{dir}/{day}/{code}.parquet
DEFAULT_TICK_HISTORY_RETENTION_DAYS = 30            # 历史保留天数（按 day 目录清理）
_LOG_NAME = "tick_manager"

QuoteCallback = Callable[[int, int, int, dict[str, Any]], None]


def day_int(value: date | datetime) -> int:
    if isinstance(value, datetime):
        value = value.date()
    return value.year * 10000 + value.month * 100 + value.day


def code_parquet_path(root: Path, day: int, code: str) -> Path:
    return root / str(day) / f"{code}.parquet"


def save_code_ticks(root: Path, day: int, code: str, buf: array.array) -> bool:
    if len(buf) < TICK_ROW_WIDTH:
        return False
    path = code_parquet_path(root, day, code)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        tick_buffer_to_parquet_dataframe(buf).to_parquet(path, index=False)
    except Exception:
        logger.exception("failed to save tick history day=%s code=%s", day, code)
        return False
    return True


def load_code_ticks(root: Path, day: int, code: str) -> array.array | None:
    path = code_parquet_path(root, day, code)
    if not path.is_file():
        return None
    try:
        frame = pd.read_parquet(path)
    except Exception:
        logger.exception("failed to load tick history day=%s code=%s", day, code)
        return None
    return parquet_dataframe_to_buffer(frame, day)


def prune_old_days(root: Path, retention_days: int, today: date) -> int:
    if retention_days <= 0 or not root.is_dir():
        return 0
    cutoff = day_int(today - timedelta(days=retention_days))
    removed = 0
    for entry in root.iterdir():
        if not entry.is_dir() or not entry.name.isdigit():
            continue
        if int(entry.name) < cutoff:
            shutil.rmtree(entry)
            removed += 1
            logger.info("removed old tick history dir %s", entry)
    return removed


@dataclass
class TickManager:
    """业务回调、当日内存、历史 parquet。不持有 consumer。"""

    on_quotes: QuoteCallback | None = None                 # (hour, minute, second, {code: TickQuoteDict})
    subscriber: TickSubscriber | None = None               # 行情来源；start/stop 转给它
    record_tick_today: bool = False                        # 内存缓存当日行情 → today_ticks(code)
    save_tick_history: bool = False                        # save_today 是否写 parquet；由 scheduler 决定何时调用
    root: str = DEFAULT_TICK_HISTORY_DIR
    retention_days: int = DEFAULT_TICK_HISTORY_RETENTION_DAYS

    _cache: dict[tuple[int, str], array.array] = field(default_factory=dict, init=False, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _save_fired: date | None = field(default=None, init=False, repr=False)
    _tick_today: dict[str, array.array] = field(default_factory=dict, init=False, repr=False)
    _tick_today_date: date | None = field(default=None, init=False, repr=False)
    _tick_today_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    @property
    def root_path(self) -> Path:
        return Path(self.root)

    def start(self) -> None:
        """绑定回调并订阅。立刻返回，行情在 subscriber 的后台线程里到达。"""
        if self.subscriber is None:
            raise RuntimeError("TickManager.start 需要 subscriber")
        now = datetime.now()
        if not is_open_day(now):
            self._log(f"skip start; {now.date()} is not a trading day")
            return
        self._roll_today(now.date())
        self.subscriber.set_batch_handler(self._on_batch)
        self._log(
            f"start; record_tick_today={self.record_tick_today}, "
            f"save_tick_history={self.save_tick_history}"
        )
        self.subscriber.start()

    def stop(self) -> None:
        """退订。当日缓存保留，供收盘任务 save_today。"""
        if self.subscriber is None:
            return
        self.subscriber.stop()

    def update_code_list(self, code_list: list[str]) -> None:
        if self.subscriber is None:
            raise RuntimeError("TickManager.update_code_list 需要 subscriber")
        self.subscriber.update_code_list(code_list)

    def save_today(self) -> int:
        """把当日缓存写入 parquet。同一天只写一次。未开 record / save 时返回 0。"""
        if not self.save_tick_history or not self.record_tick_today:
            self._log("save_today skipped (record_tick_today 与 save_tick_history 都要开启)")
            return 0
        now = datetime.now()
        if not is_open_day(now):
            return 0
        today = now.date()
        if self._save_fired == today:
            return 0
        saved = self.save_day(today, self._iter_tick_buffers(), log=self._log)
        self._save_fired = today
        return saved

    def today_ticks(self, code: str) -> list[list[Any]]:
        """返回指定 code 当日 tick 行的拷贝（列下标见 TickCol）。

        内部是紧凑数组，这里才展开成 Python list。不要每秒对全市场逐个调用。
        """
        with self._tick_today_lock:
            buf = self._tick_today.get(code)
            if not buf:
                return []
            snapshot = array.array("d", buf)
        return tick_buffer_to_rows(snapshot)

    def history_ticks(self, day: int, code: str) -> list[list[Any]]:
        """懒加载历史 tick（仅读 parquet，不读 today 内存）。

        返回值是展开后的 Python list。缓存本身是紧凑数组，不要把全市场结果都留在手里。
        """
        if day > day_int(date.today()):
            return []

        cache_key = (day, code)
        with self._lock:
            cached = self._cache.get(cache_key)

        if cached is None:
            cached = load_code_ticks(self.root_path, day, code)
            if cached is None:
                return []
            with self._lock:
                self._cache[cache_key] = cached
        return tick_buffer_to_rows(cached)

    def save_day(
        self,
        save_date: date,
        buffers: Iterable[tuple[str, array.array]],
        *,
        log: Callable[[str], None] | None = None,
    ) -> int:
        """逐 code 写入 parquet 并清理过期目录；返回成功写入的 code 数。"""
        day = day_int(save_date)
        root = self.root_path
        saved = 0
        seen = 0
        for code, buf in buffers:
            if len(buf) < TICK_ROW_WIDTH:
                continue
            seen += 1
            if save_code_ticks(root, day, code, buf):
                saved += 1

        if seen == 0:
            message = f"tick history save skipped (no data) day={day}"
            if log is not None:
                log(message)
            else:
                logger.info(message)
        else:
            message = f"tick history saved day={day} codes={saved}"
            if log is not None:
                log(message)
            else:
                logger.info(message)

        removed = prune_old_days(root, self.retention_days, save_date)
        if removed:
            message = f"tick history pruned {removed} day dir(s)"
            if log is not None:
                log(message)
            else:
                logger.info(message)
        return saved

    def _on_batch(self, batch: QuoteDispatchBatch, now: datetime) -> None:
        if self.record_tick_today:
            self._record_quotes(batch, now)
        if self.on_quotes is not None:
            self.on_quotes(now.hour, now.minute, now.second, batch.quotes)

    def _roll_today(self, today: date) -> None:
        if not self.record_tick_today:
            return
        with self._tick_today_lock:
            if self._tick_today_date is not None and self._tick_today_date < today:
                self._tick_today.clear()
                self._tick_today_date = None
                self._log("tick today cleared (new day)")

    def _record_quotes(self, batch: QuoteDispatchBatch, now: datetime) -> None:
        if not batch.quotes:
            return
        today = now.date()
        fallback_ms = local_ms_from_hms(now.hour, now.minute, now.second, today=today)
        pending: list[tuple[str, Any, int]] = []
        for code, quote in batch.quotes.items():
            tick = resolve_tick_quote(quote)
            if tick is None:
                continue
            key = str(code)
            pending.append((key, tick, batch.received_ms.get(key, fallback_ms)))
        if not pending:
            return
        self._roll_today(today)
        with self._tick_today_lock:
            self._tick_today_date = today
            buckets = self._tick_today
            for code, tick, local_ms in pending:
                buf = buckets.get(code)
                if buf is None:
                    buf = new_tick_buffer()
                    buckets[code] = buf
                append_tick_quote(buf, tick, local_ms)

    def _iter_tick_buffers(self) -> Iterator[tuple[str, array.array]]:
        """按 code 拷贝紧凑缓冲。一次只多一份单 code 的数据，避免 15:05 再复制全市场。"""
        with self._tick_today_lock:
            codes = [code for code, buf in self._tick_today.items() if buf]
        for code in codes:
            with self._tick_today_lock:
                buf = self._tick_today.get(code)
                if not buf:
                    continue
                snapshot = array.array("d", buf)
            yield code, snapshot

    def _log(self, message: str) -> None:
        logger.info("[%s] %s", _LOG_NAME, message)
