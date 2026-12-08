"""委托与成交分文件记录。

record_order 写入委托文件，record_deal 写入成交文件。
只负责追加一行 CSV，不依赖具体交易网关。名称由调用方查好后传入。
"""
from __future__ import annotations

import csv
import datetime
import os
import threading


ORDER_HEADER = ['日期', '时间', '代码', '名称', '类型', '注释', '委托价', '委托量']
DEAL_HEADER = ['日期', '时间', '代码', '名称', '类型', '注释', '成交价', '成交量']


def _parse_time(order_time: float | int | str | datetime.datetime) -> datetime.datetime:
    if isinstance(order_time, datetime.datetime):
        return order_time
    return datetime.datetime.fromtimestamp(int(float(order_time)))


def _append_row(
    lock: threading.Lock,
    path: str,
    header: list[str],
    order_time: float | int | str | datetime.datetime,
    row: list,
) -> None:
    dt = _parse_time(order_time)
    with lock:
        new_file = not os.path.exists(path)
        # 表头和名称是中文。不写 encoding 时会用系统代码页，GitHub 的 Windows 是 cp1252，写不了。
        with open(path, 'a+', newline='', encoding='gbk') as w:
            if new_file:
                w.write(','.join(header))
                w.write('\n')
            csv.writer(w).writerow([dt.date(), dt.time(), *row])


def record_order(
    lock: threading.Lock,
    path: str,
    order_time: float | int | str | datetime.datetime,
    code: str,
    name: str,
    side: str,
    remark: str,
    price: float,
    volume: int,
) -> None:
    """记录下单委托，写入委托流水。"""
    _append_row(lock, path, ORDER_HEADER, order_time, [
        code, name, side, remark, round(price, 3), volume,
    ])


def record_deal(
    lock: threading.Lock,
    path: str,
    order_time: float | int | str | datetime.datetime,
    code: str,
    name: str,
    side: str,
    remark: str,
    price: float,
    volume: int,
) -> None:
    """记录成交回报，写入成交流水。"""
    _append_row(lock, path, DEAL_HEADER, order_time, [
        code, name, side, remark, round(price, 3), volume,
    ])
