"""
BaseScheduler demo：几个只打印的任务，按每天的固定时刻触发。

用法
----
    PYTHONPATH=. python demo/demo_scheduler.py

盘前加载 09:00:00、临盘订阅 09:14:30、竞价选股 09:25:00、收盘 15:05:00。
同一秒按 priority 从小到大执行。进程一直运行，Ctrl+C 退出。
"""
from __future__ import annotations

import logging
import time
from datetime import datetime

from apscheduler.triggers.cron import CronTrigger

from framework.context.base_context import Context
from framework.scheduler.base_scheduler import BaseScheduler
from framework.task.base_task import BaseTask


class PrintTask(BaseTask):
    def __init__(self, context: Context, label: str, priority: int) -> None:
        super().__init__(context)
        self.priority = priority
        self.label = label

    def run(self, now: datetime) -> None:
        print(f"{now.strftime('%H:%M:%S')}  priority={self.priority}  {self.label}", flush=True)


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s %(message)s")
    context = Context()

    scheduler = BaseScheduler()
    scheduler.add(PrintTask(context, "盘前加载", 0), CronTrigger(hour=9, minute=0, second=0))
    scheduler.add(PrintTask(context, "临盘订阅", 1), CronTrigger(hour=9, minute=14, second=30))
    scheduler.add(PrintTask(context, "竞价选股", 2), CronTrigger(hour=9, minute=25, second=0))
    scheduler.add(PrintTask(context, "收盘", 9), CronTrigger(hour=15, minute=5, second=0))

    print("每日固定时刻：", flush=True)
    print("  09:00:00  priority=0  盘前加载", flush=True)
    print("  09:14:30  priority=1  临盘订阅", flush=True)
    print("  09:25:00  priority=2  竞价选股", flush=True)
    print("  15:05:00  priority=9  收盘", flush=True)
    print("Ctrl+C 退出", flush=True)

    scheduler.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        scheduler.shutdown(wait=False)


if __name__ == "__main__":
    main()
