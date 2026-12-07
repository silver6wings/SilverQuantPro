from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime

from framework.context.base_context import Context


class BaseTask(ABC):
    """策略任务。行情读 manager，账户读网关，策略状态读写 self.context。"""

    priority: int = 0

    def __init__(self, context: Context) -> None:
        self.context = context

    @abstractmethod
    def run(self, now: datetime) -> None:
        """执行一次。

        触发时刻在加入调度器时用 APScheduler 的 trigger 声明，不写在这里。
        priority 越小越先执行。盘前加载、临盘订阅、竞价选股撞在同一秒时按它排序。
        该任务上一次 run 尚未返回时，调度器跳过这一拍。异常由调度器接住，不影响后面的任务。
        """
