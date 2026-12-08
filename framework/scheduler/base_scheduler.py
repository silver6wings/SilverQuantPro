"""把任务挂到 APScheduler 上。

两种挂法：
- add("09:14:30", manager.start)：每个交易日的该时刻调用无参动作
- add(task, trigger)：策略任务，同一秒按 priority 从小到大执行
"""
from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.base import BaseTrigger
from apscheduler.triggers.cron import CronTrigger

from framework.task.base_task import BaseTask


def _parse_hms(text: str) -> tuple[int, int, int]:
    parts = text.split(":")
    if len(parts) == 2:
        return int(parts[0]), int(parts[1]), 0
    return int(parts[0]), int(parts[1]), int(parts[2])


class BaseScheduler:
    """同一秒按 priority 从小到大执行。任务仍在运行时跳过这一拍。"""

    def __init__(self) -> None:
        self._scheduler = BackgroundScheduler(
            executors={"default": ThreadPoolExecutor(1)},
            job_defaults={"misfire_grace_time": 30},
        )

    def add(
        self,
        task: BaseTask | str,
        trigger: BaseTrigger | Callable[[], None],
        job_id: str | None = None,
    ) -> None:
        if isinstance(task, str):
            if not callable(trigger):
                raise TypeError("add(时刻, 动作) 的动作必须可调用")
            hour, minute, second = _parse_hms(task)
            self._scheduler.add_job(
                trigger,
                CronTrigger(hour=hour, minute=minute, second=second),
                id=job_id or f"{task}-{id(trigger)}",
                replace_existing=True,
            )
            return
        if not isinstance(trigger, BaseTrigger):
            raise TypeError("add(task, trigger) 的 trigger 须是 APScheduler 触发器")
        suffix = job_id or f"{type(task).__name__}-{id(task)}"
        self._scheduler.add_job(
            self._run,
            trigger=trigger,
            args=[task],
            id=f"{int(task.priority):06d}-{suffix}",
            replace_existing=True,
        )

    def start(self) -> None:
        if not self._scheduler.running:
            self._scheduler.start()

    def shutdown(self, wait: bool = False) -> None:
        if self._scheduler.running:
            self._scheduler.shutdown(wait=wait)

    @staticmethod
    def _run(task: BaseTask) -> None:
        task.run(datetime.now())
