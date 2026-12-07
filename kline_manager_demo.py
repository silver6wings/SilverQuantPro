"""
KlineManager demo：消费 Amazing K 线 NATS 流，并按日落盘 parquet。

Subscriber 只对接 consumer。回调和当日缓存在 KlineManager。
开盘 start，15:45 stop（等收盘 bar），15:50 save_today。进程若已在盘中，会立刻 start 一次。

前置条件
--------
- NATS 已启动，kline_data_scheduler_am.py 在推 K 线（或手动跑 demo/data_demo/demo_kline_am_producer.py）

用法
----
    PYTHONPATH=. python kline_manager_demo.py

on_klines(hour, minute, second, batch)：batch.bars 为 KlineBarDispatch 列表。
同一 (code, period, timestamp) 只保留最后一笔；15:50 写入
_cache/kline_history/{day}/{code}.parquet。
"""
from __future__ import annotations

import datetime
import logging
import time
from pathlib import Path

from data.kline.kline_entity import KlineDispatchBatch
from framework.real_time.kline_manager import DEFAULT_SAVE_KLINE_HISTORY_TIME, KlineManager
from framework.real_time.kline_subscriber import KlineSubscriber
from framework.real_time.trading_session import in_trading_session
from framework.scheduler.base_scheduler import BaseScheduler

_LOG_PATH = Path("_cache/kline_manager_demo.log")

# CODE_LIST = [
#     "000001.SZ",    # stock
#     "300001.SZ",    # stock
#     "600000.SH",    # stock
#     "688001.SH",    # stock
#     "920000.BJ",    # stock
#     "000001.SH",    # index
#     "399001.SZ",    # index
#     "159159.SZ",    # etf
#     "510510.SH",    # etf
#     "123268.SZ",    # kzz
#     "113066.SH",    # kzz
# ]

# 全量订阅
from tools.utils_cache import get_prefixes_stock_codes
CODE_LIST = get_prefixes_stock_codes({'00', '60', '30', '68'})

DISPATCH_INTERVAL = 1.0
# 每批回调最多打印几根 bar；<=0 表示打印本批全部
PRINT_BAR_LIMIT = 5

print("订阅:", len(CODE_LIST), CODE_LIST)


def setup_logging() -> None:
    _LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(_LOG_PATH, encoding="utf-8"),
        ],
        force=True,
    )
    logging.getLogger("nats").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)


def on_klines(hour: int, minute: int, second: int, batch: KlineDispatchBatch) -> None:
    print(
        datetime.datetime.now(),
        f"{hour:02d}:{minute:02d}:{second:02d}",
        f"bars={len(batch.bars)}",
    )
    limit = PRINT_BAR_LIMIT if PRINT_BAR_LIMIT > 0 else len(batch.bars)
    for bar in batch.bars[:limit]:
        print(f"  {bar.code}", bar.bar)
    if limit < len(batch.bars):
        print(f"  ... and {len(batch.bars) - limit} more")


def main() -> None:
    setup_logging()

    subscriber = KlineSubscriber(
        code_list=list(CODE_LIST),
        dispatch_interval=DISPATCH_INTERVAL,
    )
    manager = KlineManager(
        on_klines=on_klines,
        subscriber=subscriber,
        record_kline_today=True,
        save_kline_history=True,
    )

    open_at, close_at = "09:14:30", "15:45:30"
    scheduler = BaseScheduler()
    scheduler.add(open_at, manager.start)
    scheduler.add(close_at, manager.stop)
    scheduler.add(DEFAULT_SAVE_KLINE_HISTORY_TIME, manager.save_today)
    scheduler.start()

    if in_trading_session(datetime.datetime.now(), ((open_at, close_at),)):
        manager.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        manager.stop()
        scheduler.shutdown(wait=False)


if __name__ == "__main__":
    main()
