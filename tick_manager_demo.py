"""
TickManager + TickSubscriber demo：通过 CONSUMER_TYPE 切换行情数据源。

Subscriber 带齐数据源、code list 和间隔。Manager 持有它，负责回调和缓存。
开盘 start，收盘 stop，15:05 save_today。进程若已在盘中，会立刻 start 一次。

前置条件
--------
- am_nats / xt_nats：NATS 已启动，对应 scheduler + producer 在推行情
  - am_nats  -> tick_data_scheduler_am.py  -> job_tick_amazing.py
  - xt_nats  -> tick_data_scheduler_xt.py  -> job_tick_xtquant.py
- am_direct：AmazingData 已配置 credentials，直连 SDK（无需 NATS）
- xt_direct：本机 miniQMT 已登录，行情服务可用

用法
----
    PYTHONPATH=. python tick_manager_demo.py

修改 CONSUMER_TYPE 即可切换数据源；code_list 控制 callback 里包含哪些 code（NATS 在 consumer 侧过滤）。
on_quotes(hour, minute, second, quotes)，quotes 为 {code: TickQuoteDict}。
"""
from __future__ import annotations

import datetime
import logging
import time
from pathlib import Path

from framework.real_time.tick_manager import DEFAULT_SAVE_TICK_HISTORY_TIME, TickManager
from framework.real_time.tick_subscriber import (
    ConsumerType,
    TickSubscriber,
)
from framework.real_time.trading_session import in_trading_session
from framework.scheduler.base_scheduler import BaseScheduler

# ---------------------------------------------------------------------------
# 数据源配置：改这一行即可
# ---------------------------------------------------------------------------
CONSUMER_TYPE = ConsumerType.AM_NATS
_LOG_PATH = Path("_cache/tick_manager_demo.log")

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

print('订阅:', len(CODE_LIST), CODE_LIST)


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
    # 根日志若开 DEBUG，nats 会把每条协议帧打出来，全市场订阅会拖死消费并堆内存
    logging.getLogger("nats").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)


def on_quotes(hour: int, minute: int, second: int, quotes: dict) -> None:
    sample_code = next(iter(quotes)) if quotes else None
    sample_quote = quotes.get(sample_code) if sample_code else None
    print(
        datetime.datetime.now(),
        f"{hour:02d}:{minute:02d}:{second:02d}",
        f"quotes={len(quotes)}",
        f"sample={sample_code}",
        sample_quote,
    )


def main() -> None:
    setup_logging()

    subscriber = TickSubscriber(
        consumer_type=CONSUMER_TYPE,
        code_list=list(CODE_LIST),
        dispatch_interval=1.0,
    )
    manager = TickManager(
        on_quotes=on_quotes,
        subscriber=subscriber,
        record_tick_today=True,     # 内存缓存 → manager.today_ticks(code)
        save_tick_history=True,     # 15:05 save_today 写 parquet
    )

    open_at, close_at = "09:14:30", "15:00:30"
    scheduler = BaseScheduler()
    scheduler.add(open_at, manager.start)
    scheduler.add(close_at, manager.stop)
    scheduler.add(DEFAULT_SAVE_TICK_HISTORY_TIME, manager.save_today)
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
