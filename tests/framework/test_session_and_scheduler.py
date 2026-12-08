"""交易时段、策略上下文、调度器排序。"""
from datetime import datetime

import pytest
from apscheduler.triggers.cron import CronTrigger

from framework.context.base_context import Context
from framework.real_time.trading_session import (
    KLINE_TRADING_SESSION_WINDOWS,
    ORDER_TRADING_SESSION_WINDOWS,
    TICK_TRADING_SESSION_WINDOWS,
    has_trading_session_windows,
    in_trading_session,
)
from framework.scheduler.base_scheduler import BaseScheduler
from framework.task.base_task import BaseTask


def _at(hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(2026, 12, 7, hour, minute, second)


@pytest.mark.parametrize(
    ("moment", "windows", "open_"),
    [
        (_at(9, 15), ORDER_TRADING_SESSION_WINDOWS, True),
        (_at(9, 25), ORDER_TRADING_SESSION_WINDOWS, False),
        (_at(9, 30), ORDER_TRADING_SESSION_WINDOWS, True),
        (_at(11, 30), ORDER_TRADING_SESSION_WINDOWS, False),
        (_at(12, 0), ORDER_TRADING_SESSION_WINDOWS, False),
        (_at(15, 0), ORDER_TRADING_SESSION_WINDOWS, False),
        (_at(9, 14, 30), TICK_TRADING_SESSION_WINDOWS, True),
        (_at(9, 14, 29), TICK_TRADING_SESSION_WINDOWS, False),
        (_at(15, 0, 29), TICK_TRADING_SESSION_WINDOWS, True),
        (_at(15, 0, 30), TICK_TRADING_SESSION_WINDOWS, False),
        (_at(11, 40), KLINE_TRADING_SESSION_WINDOWS, True),
        (_at(11, 45, 30), KLINE_TRADING_SESSION_WINDOWS, False),
        (_at(15, 45, 29), KLINE_TRADING_SESSION_WINDOWS, True),
        (_at(15, 45, 30), KLINE_TRADING_SESSION_WINDOWS, False),
    ],
)
def test_session_windows_are_left_closed_right_open(moment, windows, open_):
    assert in_trading_session(moment, windows) is open_


def test_default_window_is_tick_and_empty_window_is_closed():
    assert in_trading_session(_at(9, 14, 30)) is True
    assert in_trading_session(_at(9, 30), ()) is False
    assert has_trading_session_windows(None) is False
    assert has_trading_session_windows(()) is False
    assert has_trading_session_windows(ORDER_TRADING_SESSION_WINDOWS) is True


def test_context_is_process_singleton():
    first = Context()
    second = Context()
    assert first is second
    first.set("held", 3)
    assert second.get("held") == 3
    assert second.get("missing", 0) == 0
    first.set("held", 4)
    assert second.get("held") == 4


def test_task_priority_is_encoded_in_job_id():
    class Probe(BaseTask):
        def __init__(self, priority: int):
            super().__init__(Context())
            self.priority = priority

        def run(self, now: datetime) -> None:
            return None

    scheduler = BaseScheduler()
    trigger = CronTrigger(hour=9, minute=30, second=0)
    scheduler.add(Probe(20), trigger, job_id="late")
    scheduler.add(Probe(1), trigger, job_id="early")
    scheduler.add("09:14:30", lambda: None, job_id="boot")

    job_ids = {job.id for job in scheduler._scheduler.get_jobs()}
    assert "000001-early" in job_ids
    assert "000020-late" in job_ids
    assert "boot" in job_ids

    ran = []

    class Recording(BaseTask):
        def run(self, now: datetime) -> None:
            ran.append(now)

    task = Recording(Context())
    BaseScheduler._run(task)
    assert ran and ran[0].date() == datetime.now().date()


def test_scheduler_rejects_mismatched_add_arguments():
    scheduler = BaseScheduler()
    with pytest.raises(TypeError):
        scheduler.add("09:30:00", "not-callable")
    with pytest.raises(TypeError):
        scheduler.add(object(), lambda: None)


def test_base_task_cannot_be_instantiated():
    with pytest.raises(TypeError):
        BaseTask(Context())
