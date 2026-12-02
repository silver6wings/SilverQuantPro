"""掘金交易回调入口: SDK 会把 delegate/ 误判为 D: 盘符, 所以回调放在本文件, 由 GmCallback.register_callback() 加载"""
from gateway.gm_callback import (
    on_account_status,
    on_error,
    on_execution_report,
    on_order_status,
    on_trade_data_connected,
    on_trade_data_disconnected,
)

__all__ = [
    'on_account_status',
    'on_error',
    'on_execution_report',
    'on_order_status',
    'on_trade_data_connected',
    'on_trade_data_disconnected',
]
