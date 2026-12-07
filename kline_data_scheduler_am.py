"""
Amazing K 线生产调度器：常驻运行，管理 NATS 与 kline producer 子进程。

- 启动时拉起 NATS（4222 上已有 nats-server 则复用）
- 交易日按 KLINE_TRADING_SESSION_WINDOWS 启停 data/job_kline_amazing.py
- 进程已在窗口内则立刻拉起 producer
- 非交易日不启动 producer

用法
----
    PYTHONPATH=. python kline_data_scheduler_am.py

Ctrl+C 停止 producer，再停止本进程拉起的 NATS。
"""
from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path

from data.delegate.amazing_helper import AmazingSecurityType
from data.kline.kline_entity import KlinePeriodName
from data.nats.managed_process import ManagedProcess, ensure_nats, install_stop_on_term
from framework.real_time.trading_session import (
    KLINE_TRADING_SESSION_WINDOWS,
    in_trading_session,
    is_open_day,
)
from framework.scheduler.base_scheduler import BaseScheduler

PROJECT_ROOT = Path(__file__).resolve().parent
NATS_SCRIPT = PROJECT_ROOT / "data" / "job_nats_service.py"
PRODUCER_SCRIPT = PROJECT_ROOT / "data" / "job_kline_amazing.py"

PRODUCER_SECURITY_TYPES = (
    AmazingSecurityType.SZ_STOCK,
    AmazingSecurityType.SH_STOCK,
)
KLINE_PERIOD = KlinePeriodName.MIN5


def _log(message: str) -> None:
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[am-kline-scheduler {stamp}] {message}", flush=True)


def main() -> None:
    nats = ManagedProcess("nats", NATS_SCRIPT, project_root=PROJECT_ROOT, log=_log)
    producer = ManagedProcess(
        "producer",
        PRODUCER_SCRIPT,
        project_root=PROJECT_ROOT,
        log=_log,
        extra_env={
            "AM_SUBSCRIBE_SECURITY_TYPES": ",".join(PRODUCER_SECURITY_TYPES),
            "KLINE_PERIOD": KLINE_PERIOD.value,
        },
    )

    def start_producer() -> None:
        if not is_open_day():
            _log("skip producer; not a trading day")
            return
        ensure_nats(nats, _log)
        producer.start()

    def stop_producer() -> None:
        producer.stop()

    scheduler = BaseScheduler()
    for start, stop in KLINE_TRADING_SESSION_WINDOWS:
        scheduler.add(start, start_producer)
        scheduler.add(stop, stop_producer)

    install_stop_on_term()
    try:
        ensure_nats(nats, _log)
        scheduler.start()
        now = datetime.now()
        if is_open_day(now) and in_trading_session(now, KLINE_TRADING_SESSION_WINDOWS):
            start_producer()
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        _log("interrupted, shutting down")
    finally:
        scheduler.shutdown(wait=True)
        stop_producer()
        nats.stop()


if __name__ == "__main__":
    main()
