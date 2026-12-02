from __future__ import annotations

import math
import datetime
import logging
import pandas as pd
from typing import List, Dict, Optional

from gateway.base_delegate import BaseDelegate
from gateway.base_protocol import BasePosition
from tools.utils_basic import get_limit_down_price
from tools.utils_cache import InfoItem
from tools.utils_record import record_order


def append_daily_quote(source_df: pd.DataFrame, quote: dict, curr_date: str) -> pd.DataFrame:
    """把当日行情按日线列拼到历史 K 线末尾。"""
    record = {
        'datetime': curr_date,
        'open': quote['open'],
        'high': quote['high'],
        'low': quote['low'],
        'close': quote['lastPrice'],
        'volume': quote['volume'],
        'amount': quote['amount'],
    }
    new_row_df = pd.DataFrame([record.values()], columns=list(record.keys()))
    if len(source_df) > 0:
        return pd.concat([source_df, new_row_df], ignore_index=True)
    return new_row_df


class BaseSeller:
    def __init__(
        self,
        strategy_name: str,
        delegate: BaseDelegate,
        parameters,
    ):
        self.strategy_name = strategy_name
        self.delegate = delegate
        self.record_lock = getattr(parameters, 'disk_lock', None)
        self.path_order = getattr(parameters, 'path_order', None)
        self.stock_names = getattr(parameters, 'stock_names', None)
        self.order_premium = parameters.order_premium if hasattr(parameters, 'order_premium') else 0.03

    def order_sell(self, code, quote, volume, remark, log=True) -> None:
        if volume > 0:
            order_price = quote['lastPrice'] - self.order_premium
            limit_price = get_limit_down_price(code, quote['lastClose'])
            labels = {'reason': remark}
            if order_price < limit_price:
                # 如果跌停了只能挂限价单
                sell_type = '限卖'
                submit_price = limit_price
                self.delegate.order_limit_close(
                    code=code,
                    price=submit_price,
                    volume=volume,
                    labels=labels,
                    strategy_name=self.strategy_name)
            else:
                sell_type = '市卖'
                submit_price = order_price
                self.delegate.order_market_close(
                    code=code,
                    price=submit_price,
                    volume=volume,
                    labels=labels,
                    strategy_name=self.strategy_name)

            if log:
                logging.warning(f'[{sell_type}委托]{code}\t委托价:{submit_price:.3f} {volume}股 {remark} ')

            if self.path_order and self.record_lock is not None:
                name = self.stock_names.get_name(code) if self.stock_names is not None else ''
                record_order(
                    lock=self.record_lock,
                    path=self.path_order,
                    order_time=datetime.datetime.now().timestamp(),
                    code=code,
                    name=name,
                    side=f'{sell_type}委托',
                    remark=remark,
                    price=submit_price,
                    volume=volume,
                )
        else:
            logging.warning(f'[取消委托]{code} 挂单卖量=0')

    def execute_sell(
        self,
        quotes: Dict[str, Dict],
        curr_date: str,
        curr_time: str,
        positions: List[BasePosition],
        held_info: Dict[str, Dict],
        max_prices: Dict[str, float],
        cache_history: Dict[str, pd.DataFrame],
        today_ticks: Dict[str, list] = None,
        extra_datas: Dict[str, any] = None,
    ) -> None:
        if today_ticks is None:
            today_ticks = {}

        if extra_datas is None:
            extra_datas = {}

        for position in positions:
            code = position.stock_code

            if code not in held_info:
                continue

            if InfoItem.DayCount not in held_info[code]:
                continue

            if held_info[code][InfoItem.DayCount] is None:
                continue

            if code not in quotes:
                continue

            # 如果有数据且有持仓时间记录
            quote = quotes[code]
            if quote['open'] > 0 and quote['volume'] > 0:  # 确认当前股票没有停牌
                self.check_sell(
                    code=code,
                    quote=quote,
                    curr_date=curr_date,
                    curr_time=curr_time,
                    position=position,
                    held_day=held_info[code][InfoItem.DayCount],
                    max_price=max_prices[code] if code in max_prices else None,
                    history=cache_history[code] if code in cache_history else None,
                    ticks=today_ticks[code] if code in today_ticks else None,
                    extra=extra_datas[code] if code in extra_datas else None,
                )

    def check_sell(
        self, code: str, quote: Dict, curr_date: str, curr_time: str,
        position: BasePosition, held_day: int, max_price: Optional[float],
        history: Optional[pd.DataFrame], ticks: Optional[list[list]], extra: any,
    ) -> bool:
        return False  # False 表示没有卖过，不阻挡其他Seller卖出


class LimitedSeller(BaseSeller):
    def __init__(self, strategy_name: str, delegate: BaseDelegate, parameters):
        super().__init__(strategy_name, delegate, parameters)
        self.order_percent = parameters.order_percent if hasattr(parameters, 'order_percent') else 1.00

    def order_sell(self, code, quote, volume, remark, log=True) -> None:
        volume = math.floor(volume / 100 * self.order_percent) * 100    # 向下取整
        super().order_sell(code, quote, volume, remark, log)
