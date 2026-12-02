"""
掘金官方 gmtrade 开发文档：
https://www.myquant.cn/docs2/sdk/
"""
from __future__ import annotations

import datetime
from typing import TYPE_CHECKING

from gmtrade.api import *
from gmtrade.pb.account_pb2 import Cash

from gateway.base_delegate import BaseDelegate
from gateway.base_protocol import BasePosition
from gateway.gm_protocol import GmAsset, GmOrder, GmPosition

from credentials import GM_ACCOUNT_ID, GM_CLIENT_TOKEN

from tools.constants import MSG_OUTER_SEPARATOR, MSG_INNER_SEPARATOR
from tools.utils_basic import code_to_gmsymbol, is_stock
from tools.utils_cache import StockNames
from messager.base_messager import BaseMessager


if TYPE_CHECKING:
    from gateway.gm_callback import GmCallback


DEFAULT_GM_SERVER_HOST = 'localhost:7001'
DEFAULT_GM_STRATEGY_NAME = '模拟策略'


def init_token():
    set_token(GM_CLIENT_TOKEN)


def init_endpoint():
    set_endpoint()


class GmDelegate(BaseDelegate):
    def __init__(
        self,
        account_id: str = None,
        callback: GmCallback = None,
        messager: BaseMessager = None,
    ):
        super().__init__()
        self.messager = messager
        self.stock_names = StockNames()

        init_token()
        init_endpoint()
        self.account_id = '**' + str(account_id)[-4:]

        self.account = account(account_id=GM_ACCOUNT_ID, account_alias='')
        login(self.account)

        if callback is not None:
            self.callback = callback
            self.callback.register_callback()

    def shutdown(self):
        self.callback.unregister_callback()

    # ================================ 查询 ================================

    def check_asset(self) -> GmAsset:
        cash: Cash = get_cash(self.account)
        return GmAsset(cash)

    def check_orders(self) -> list[GmOrder]:
        orders = get_orders(self.account)
        return [GmOrder.from_order(order) for order in orders]

    def check_positions(self) -> list[GmPosition]:
        positions = get_positions(self.account)
        return [GmPosition(position) for position in positions if position.volume > 0]

    # ================================ 下单 ================================
    # order_volume 返回格式 List[Order] 的 protobuf 文本，值为 0 的字段不打印
    # Order 格式示意：
    #     account_id: "189ca421-49db-11ef-9fa8-00163e022aa6"
    #     cl_ord_id: "83fe1b04-4afa-11ef-97f5-00163e022aa6"
    #     order_id: "83fe1b0b-4afa-11ef-97f5-00163e022aa6"
    #     ex_ord_id: "83fe1b0b-4afa-11ef-97f5-00163e022aa6"
    #     symbol: "SHSE.600000"
    #     side: 1
    #     position_effect: 1
    #     order_type: 2
    #     order_qualifier: 3
    #     status: 1
    #     order_style: 1
    #     volume: 100
    #     created_at {
    #         seconds: 1721962528
    #         nanos: 852249292
    #     }
    #     updated_at {
    #         seconds: 1721962528
    #         nanos: 852249292
    #     }   

    def order_market_open(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_GM_STRATEGY_NAME,
    ):
        orders = order_volume(
            symbol=code_to_gmsymbol(code),
            price=price,
            volume=volume,
            side=OrderSide_Buy,
            order_type=OrderType_Market,
            order_qualifier=OrderQualifier_B5TC,
            position_effect=PositionEffect_Open,
        )
        remark = labels.get('reason', '')
        print(f'[{remark}] {code}\n', end='')
        if self.messager is not None:
            name = self.stock_names.get_name(code)
            self.messager.send_text_as_md(
                f'[{self.account_id}]{strategy_name} {remark}{MSG_OUTER_SEPARATOR}'
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 市买 {code} {MSG_INNER_SEPARATOR}'
                f'{name} {volume}股 {price:.2f}元', '[市买]')
        return orders

    def order_market_close(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_GM_STRATEGY_NAME,
    ):
        orders = order_volume(
            symbol=code_to_gmsymbol(code),
            price=price,
            volume=volume,
            side=OrderSide_Sell,
            order_type=OrderType_Market,
            order_qualifier=OrderQualifier_B5TC,
            position_effect=PositionEffect_Close,
        )
        remark = labels.get('reason', '')
        print(f'[{remark}] {code}\n', end='')
        if self.messager is not None:
            name = self.stock_names.get_name(code)
            self.messager.send_text_as_md(
                f'[{self.account_id}]{strategy_name} {remark}{MSG_OUTER_SEPARATOR}'
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 市卖 {code}{MSG_INNER_SEPARATOR}'
                f'{name} {volume}股 {price:.2f}元', '[市卖]')
        return orders

    def order_limit_open(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_GM_STRATEGY_NAME,
    ):
        orders = order_volume(
            symbol=code_to_gmsymbol(code),
            price=price,
            volume=volume,
            side=OrderSide_Buy,
            order_type=OrderType_Limit,
            position_effect=PositionEffect_Open,
        )
        remark = labels.get('reason', '')
        print(f'[{remark}] {code}\n', end='')
        if self.messager is not None:
            name = self.stock_names.get_name(code)
            self.messager.send_text_as_md(
                f'[{self.account_id}]{strategy_name} {remark}{MSG_OUTER_SEPARATOR}'
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 限买 {code}{MSG_INNER_SEPARATOR}'
                f'{name} {volume}股 {price:.2f}元', '[限买]')
        return orders

    def order_limit_close(
        self,
        code: str,
        price: float,
        volume: int,
        labels: dict,
        strategy_name: str = DEFAULT_GM_STRATEGY_NAME,
    ):
        orders = order_volume(
            symbol=code_to_gmsymbol(code),
            price=price,
            volume=volume,
            side=OrderSide_Sell,
            order_type=OrderType_Limit,
            position_effect=PositionEffect_Close,
        )
        remark = labels.get('reason', '')
        print(f'[{remark}] {code}\n', end='')
        if self.messager is not None:
            name = self.stock_names.get_name(code)
            self.messager.send_text_as_md(
                f'[{self.account_id}]{strategy_name} {remark}{MSG_OUTER_SEPARATOR}'
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 限卖 {code}{MSG_INNER_SEPARATOR}'
                f'{name} {volume}股 {price:.2f}元', '[限卖]')
        return orders

    # ================================ 撤单 ================================

    def order_cancel_all(self, strategy_name: str = DEFAULT_GM_STRATEGY_NAME) -> None:
        if self.messager is not None:
            self.messager.send_text_as_md(
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 全撤', '[全撤]')
        order_cancel_all()

    # get_orders 返回格式示意：
    # order_1 = {'symbol': 'SHSE.600000', 'cl_ord_id': 'cl_ord_id_1', 'price': 11, 'side': 1, 'order_type': 1}
    # order_2 = {'symbol': 'SHSE.600004', 'cl_ord_id': 'cl_ord_id_2', 'price': 11, 'side': 1, 'order_type': 1}
    # orders = [order_1, order_2]
    # order_cancel(wait_cancel_orders=orders)

    def order_cancel_buy(self, code: str, strategy_name: str = DEFAULT_GM_STRATEGY_NAME) -> None:
        if self.messager is not None:
            name = self.stock_names.get_name(code)
            self.messager.send_text_as_md(
                f'[{self.account_id}]{strategy_name} {name}{MSG_OUTER_SEPARATOR}'
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 撤买 {code}', '[撤买]')

        orders = get_orders()
        candidate = []
        for order in orders:
            if order.side == OrderSide_Buy:
                candidate.append({
                    'symbol': code_to_gmsymbol(code),
                    'cl_ord_id': order.cl_ord_id,
                })
        order_cancel(candidate)

    def order_cancel_sell(self, code: str, strategy_name: str = DEFAULT_GM_STRATEGY_NAME) -> None:
        if self.messager is not None:
            name = self.stock_names.get_name(code)
            self.messager.send_text_as_md(
                f'[{self.account_id}]{strategy_name} {name}{MSG_OUTER_SEPARATOR}'
                f'{datetime.datetime.now().strftime("%H:%M:%S")} 撤卖 {code}', '[撤卖]')

        orders = get_orders()
        candidate = []
        for order in orders:
            if order.side == OrderSide_Sell:
                candidate.append({
                    'symbol': code_to_gmsymbol(code),
                    'cl_ord_id': order.cl_ord_id,
                })
        order_cancel(candidate)

    # ================================ 辅助 ================================

    @staticmethod
    def is_position_holding(position: BasePosition) -> bool:
        return position.volume > 0

    def get_holding_position_count(
        self,
        positions: list[BasePosition],
        only_stock: bool = False,
    ) -> int:
        holding = [position for position in positions if self.is_position_holding(position)]
        if only_stock:
            holding = [position for position in holding if is_stock(position.stock_code)]
        return len(holding)
