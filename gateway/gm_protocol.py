from __future__ import annotations

from gmtrade.pb.account_pb2 import Cash, ExecRpt, Order, Position

from gateway.base_protocol import BaseAsset, BaseOrder, BasePosition
from tools.utils_basic import gmsymbol_to_code


class GmAsset(BaseAsset):
    def __init__(self, cash: Cash):
        super().__init__(
            cash=round(cash.available, 3),
            frozen_cash=round(cash.order_frozen, 3),
            market_value=round(cash.frozen, 3),
            total_asset=round(cash.nav, 3),
        )


class GmPosition(BasePosition):
    def __init__(self, position: Position):
        super().__init__(
            stock_code=gmsymbol_to_code(position.symbol),
            volume=position.volume,
            can_use_volume=position.available,
            open_price=position.vwap,
            market_value=position.amount,
        )


class GmOrder(BaseOrder):
    """掘金委托: side、status_msg 用来区分买卖和驳回原因"""

    def __init__(
        self,
        stock_code: str,
        order_id: str,
        order_volume: int,
        price: float,
        order_type: int,
        order_status: int,
        side: int = 0,
        status_msg: str = '',
    ):
        super().__init__(
            stock_code=stock_code,
            order_id=order_id,
            order_volume=order_volume,
            price=price,
            order_type=order_type,
            order_status=order_status,
        )
        self.side = side
        self.status_msg = status_msg

    @classmethod
    def from_order(cls, order: Order) -> GmOrder:
        return cls(
            stock_code=gmsymbol_to_code(order.symbol),
            order_id=str(order.order_id),
            order_volume=int(order.volume),
            price=float(order.price),
            order_type=int(order.order_type),
            order_status=int(order.status),
            side=int(order.side),
            status_msg=order.ord_rej_reason_detail or '',
        )

    @classmethod
    def from_exec_rpt(cls, report: ExecRpt) -> GmOrder:
        order = cls(
            stock_code=gmsymbol_to_code(report.symbol),
            order_id=str(report.order_id),
            order_volume=int(report.volume),
            price=float(report.price),
            order_type=0,
            order_status=0,
            side=int(report.side),
        )
        order.exec_type = int(report.exec_type)
        return order
