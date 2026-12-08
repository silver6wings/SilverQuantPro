"""K 线数据总入口：业务回调、当日缓存、parquet 落盘。

KlineSubscriber 只跟 consumer 收行情。本类持有 subscriber，start/stop 转给它。
交易时段和 15:50 落盘由 scheduler 的任务调用 start、stop、save_today，这里不再轮询时钟。
"""
from __future__ import annotations

import logging
import shutil
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from data.kline.kline_entity import KlineDispatchBatch
from data.kline.kline_store import (
    BarKey,
    bar_to_store_row,
    copy_kline_rows,
    parquet_dataframe_to_rows,
    rows_from_bucket,
    rows_to_parquet_dataframe,
    upsert_bar,
)
from data.tick.tick_quote import local_ms_from_hms
from framework.real_time.kline_subscriber import KlineSubscriber
from framework.real_time.trading_session import is_open_day

logger = logging.getLogger(__name__)

_LOG_NAME = "kline_manager"

# 晚于下午订阅结束 15:45:30，等收盘 bar 到齐。时刻由 scheduler 触发 save_today。
DEFAULT_SAVE_KLINE_HISTORY_TIME = "15:50"
KlineCallback = Callable[[int, int, int, KlineDispatchBatch], None]
DEFAULT_KLINE_HISTORY_DIR = "_cache/kline_history"  # parquet 根目录：{dir}/{day}/{code}.parquet
DEFAULT_KLINE_HISTORY_RETENTION_DAYS = 30


def day_int(value: date | datetime) -> int:
    if isinstance(value, datetime):
        value = value.date()
    return value.year * 10000 + value.month * 100 + value.day


def code_parquet_path(root: Path, day: int, code: str) -> Path:
    return root / str(day) / f"{code}.parquet"


def save_code_klines(root: Path, day: int, code: str, rows: list[list[Any]]) -> bool:
    if not rows:
        return False
    path = code_parquet_path(root, day, code)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        rows_to_parquet_dataframe(rows).to_parquet(path, index=False)
    except Exception:
        logger.exception("failed to save kline history day=%s code=%s", day, code)
        return False
    return True


def load_code_klines(root: Path, day: int, code: str) -> list[list[Any]] | None:
    path = code_parquet_path(root, day, code)
    if not path.is_file():
        return None
    try:
        frame = pd.read_parquet(path)
    except Exception:
        logger.exception("failed to load kline history day=%s code=%s", day, code)
        return None
    return parquet_dataframe_to_rows(frame, day)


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
            logger.info("removed old kline history dir %s", entry)
    return removed


@dataclass
class KlineManager:
    """业务回调、当日内存、历史 parquet。不自己收包。"""

    on_klines: KlineCallback | None = None
    subscriber: KlineSubscriber | None = None
    record_kline_today: bool = False
    save_kline_history: bool = False
    root: str = DEFAULT_KLINE_HISTORY_DIR
    retention_days: int = DEFAULT_KLINE_HISTORY_RETENTION_DAYS

    _cache: dict[tuple[int, str], list[list[Any]]] = field(default_factory=dict, init=False, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _save_fired: date | None = field(default=None, init=False, repr=False)
    _kline_today: dict[str, dict[BarKey, list[Any]]] = field(default_factory=dict, init=False, repr=False)
    _kline_today_date: date | None = field(default=None, init=False, repr=False)
    _kline_today_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    @property
    def root_path(self) -> Path:
        return Path(self.root)

    def start(self) -> None:
        """绑定回调并订阅。立刻返回。"""
        if self.subscriber is None:
            raise RuntimeError("KlineManager.start 需要 subscriber")
        now = datetime.now()
        if not is_open_day(now):
            self._log(f"skip start; {now.date()} is not a trading day")
            return
        self._roll_today(now.date())
        self.subscriber.set_batch_handler(self._on_batch)
        self._log(
            f"start; record_kline_today={self.record_kline_today}, "
            f"save_kline_history={self.save_kline_history}"
        )
        self.subscriber.start()

    def stop(self) -> None:
        """退订。当日缓存保留，供收盘任务 save_today。"""
        if self.subscriber is None:
            return
        self.subscriber.stop()

    def update_code_list(self, code_list: list[str]) -> None:
        if self.subscriber is None:
            raise RuntimeError("KlineManager.update_code_list 需要 subscriber")
        self.subscriber.update_code_list(code_list)

    def save_today(self) -> int:
        """把当日缓存写入 parquet。同一天只写一次。"""
        if not self.save_kline_history or not self.record_kline_today:
            self._log("save_today skipped (record_kline_today 与 save_kline_history 都要开启)")
            return 0
        now = datetime.now()
        if not is_open_day(now):
            return 0
        today = now.date()
        if self._save_fired == today:
            return 0
        saved = self.save_day(today, self._snapshot_kline_today(), log=self._log)
        self._save_fired = today
        return saved

    def today_klines(self, code: str) -> list[list[Any]]:
        """返回指定 code 当日 K 线行（拍平数值 list，列下标见 KlineCol）。"""
        with self._kline_today_lock:
            bucket = self._kline_today.get(code)
            if not bucket:
                return []
            return rows_from_bucket(bucket)

    def history_klines(self, day: int, code: str) -> list[list[Any]]:
        """懒加载历史 K 线（仅读 parquet，不读 today 内存）。"""
        if day > day_int(date.today()):
            return []

        cache_key = (day, code)
        with self._lock:
            cached = self._cache.get(cache_key)
            if cached is not None:
                return copy_kline_rows(cached)

        rows = load_code_klines(self.root_path, day, code)
        if rows is None:
            return []

        with self._lock:
            self._cache[cache_key] = rows
        return copy_kline_rows(rows)

    def save_day(
        self,
        save_date: date,
        snapshot: dict[str, list[list[Any]]],
        *,
        log: Callable[[str], None] | None = None,
    ) -> int:
        """将 snapshot 写入 parquet 并清理过期目录；返回成功写入的 code 数。"""
        day = day_int(save_date)
        root = self.root_path
        filtered = {code: rows for code, rows in snapshot.items() if rows}

        if not filtered:
            message = f"kline history save skipped (no data) day={day}"
            if log is not None:
                log(message)
            else:
                logger.info(message)
            saved = 0
        else:
            saved = sum(1 for code, rows in filtered.items() if save_code_klines(root, day, code, rows))
            message = f"kline history saved day={day} codes={saved}"
            if log is not None:
                log(message)
            else:
                logger.info(message)

        removed = prune_old_days(root, self.retention_days, save_date)
        if removed:
            message = f"kline history pruned {removed} day dir(s)"
            if log is not None:
                log(message)
            else:
                logger.info(message)
        return saved

    def _on_batch(self, batch: KlineDispatchBatch, now: datetime) -> None:
        if self.record_kline_today:
            self._record_bars(batch, now)
        if self.on_klines is not None:
            self.on_klines(now.hour, now.minute, now.second, batch)

    def _roll_today(self, today: date) -> None:
        if not self.record_kline_today:
            return
        with self._kline_today_lock:
            if self._kline_today_date is not None and self._kline_today_date < today:
                self._kline_today.clear()
                self._kline_today_date = None
                self._log("kline today cleared (new day)")

    def _record_bars(self, batch: KlineDispatchBatch, now: datetime) -> None:
        if not batch.bars:
            return
        today = now.date()
        fallback_ms = local_ms_from_hms(now.hour, now.minute, now.second, today=today)
        self._roll_today(today)
        with self._kline_today_lock:
            self._kline_today_date = today
            for item in batch.bars:
                local_ms = item.received_ms or fallback_ms
                row = bar_to_store_row(item.bar, local_ms)
                upsert_bar(self._kline_today.setdefault(item.code, {}), row)

    def _snapshot_kline_today(self) -> dict[str, list[list[Any]]]:
        with self._kline_today_lock:
            return {
                code: rows_from_bucket(bucket)
                for code, bucket in self._kline_today.items()
                if bucket
            }

    def _log(self, message: str) -> None:
        logger.info("[%s] %s", _LOG_NAME, message)
