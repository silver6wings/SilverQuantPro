import datetime
import os
import threading
from typing import Optional

from gmtrade.api import *
from gmtrade.pb.account_pb2 import Order, ExecRpt, AccountStatus

from gateway.base_callback import BaseCallback
from gateway.base_protocol import BaseOrder
from gateway.gm_protocol import GmOrder

from tools.constants import MSG_OUTER_SEPARATOR
from tools.utils_cache import StockNames, new_held, del_key, del_held_day, check_is_open_day
from tools.utils_record import record_deal
from messager.base_messager import BaseMessager


GM_ORDER_STATUS_LABELS = {
    0: '未知',
    1: '已报',
    2: '部成',
    3: '已成',
    4: '已收盘',
    5: '已撤',
    6: '待撤',
    7: '已停止',
    8: '已拒',
    9: '已挂起',
    10: '待报',
    11: '已计算',
    12: '已过期',
    13: '竞价接收',
    14: '待改',
}

GM_EXEC_TYPE_LABELS = {
    0: '未知',
    1: '已报',
    4: '已收盘',
    5: '已撤',
    6: '待撤',
    7: '已停止',
    8: '已拒',
    9: '已挂起',
    10: '待报',
    11: '已计算',
    12: '已过期',
    13: '已重述',
    14: '待改',
    15: '成交',
    16: '成交更正',
    17: '成交撤销',
    18: '订单状态',
    19: '撤单拒绝',
}

GM_SIDE_LABELS = {
    1: '买',
    2: '卖',
}


def _side_label(order: BaseOrder) -> str:
    side = getattr(order, 'side', None)
    return GM_SIDE_LABELS.get(side, str(side))


class GmCallback(BaseCallback):
    def __init__(self):
        super().__init__()
        GmCache.gm_callback = self

    # ================================ 注册回调 ================================

    @staticmethod
    def register_callback():
        # gmtrade SDK 在 Windows 下会把 delegate/ 路径首字母 d 误判为 D: 盘符 → No module named 'elegate'
        # 回调入口见 gateway/gm_helper/utils_gm.py，须从项目根目录启动策略
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        file_name = os.path.relpath(
            os.path.join(project_root, 'gateway', 'gm_helper', 'utils_gm.py'),
            os.getcwd(),
        ).replace('\\', '/')
        try:
            status = start(filename=file_name)
            if status == 0:
                print(f'[掘金信息] 使用 {file_name} 订阅回调成功\n', end='')
                return
            print(f'[掘金信息] 使用 {file_name} 订阅回调失败，状态码：{status}\n', end='')
        except Exception as e0:
            print(f'[掘金信息] 使用 {file_name} 订阅回调异常：{e0}\n', end='')

        try:
            # 兜底：把回调函数挂到 __main__ 再注册
            import sys
            from gateway import gm_callback as _cb

            _main = sys.modules['__main__']
            for _name in (
                'on_execution_report',
                'on_order_status',
                'on_trade_data_connected',
                'on_trade_data_disconnected',
                'on_account_status',
                'on_error',
            ):
                setattr(_main, _name, getattr(_cb, _name))
            status = start(filename='__main__')
            if status == 0:
                print(f'[掘金信息] 使用 __main__ 订阅回调成功\n', end='')
                return
            print(f'[掘金信息] 使用 __main__ 订阅回调失败，状态码：{status}\n', end='')
        except Exception as e1:
            print(f'[掘金信息] 使用 __main__ 订阅回调异常：{e1}\n', end='')

        try:
            status = start()
            if status == 0:
                print(f'[掘金信息] 订阅回调成功\n', end='')
            else:
                print(f'[掘金信息] 订阅回调失败，状态码：{status}\n', end='')
        except Exception as e2:
            print(f'[掘金信息] 使用空参数订阅回调也失败：{e2}\n', end='')

    @staticmethod
    def unregister_callback():
        print(f'[掘金信息] 取消订阅回调\n', end='')
        # stop()

    # ================================ 回调函数 ================================

    def on_execution_report(self, report: BaseOrder) -> None:
        exec_type = getattr(report, 'exec_type', None)
        label = GM_EXEC_TYPE_LABELS.get(exec_type, str(exec_type))
        print(
            f'[掘金回调] {report.stock_code} {_side_label(report)} {label} '
            f'{report.order_volume}股 {report.price:.3f}\n',
            end='')

    def on_order_status(self, order: BaseOrder) -> None:
        label = GM_ORDER_STATUS_LABELS.get(order.order_status, str(order.order_status))
        print(
            f'[掘金订单] {order.stock_code} {_side_label(order)} {label} '
            f'{order.order_volume}股 {order.price:.3f}\n',
            end='')


class GmProCallback(GmCallback):
    """在基础状态打印上增加持仓记账和消息通知"""
    def __init__(
        self,
        account_id: str,
        strategy_name: str,
        messager: BaseMessager,
        disk_lock: threading.Lock,
        path_deal: str,
        path_held: str,
        path_max_prices: str,
        path_min_prices: str,
        debug: bool = False,
    ):
        super().__init__()
        self.account_id = '**' + str(account_id)[-4:]
        self.strategy_name = strategy_name
        self.messager = messager
        self.disk_lock = disk_lock
        self.path_deal = path_deal
        self.path_held = path_held
        self.path_max_prices = path_max_prices
        self.path_min_prices = path_min_prices

        self.stock_names = StockNames()
        self.debug: bool = debug

    def on_execution_report(self, report: BaseOrder) -> None:
        # 订单状态更新已经足够覆盖场景，成交回报仅用于辅助调试
        return

    def on_order_status(self, order: BaseOrder) -> None:
        super().on_order_status(order)
        if not _is_gm_trading_session():
            return

        status_msg = getattr(order, 'status_msg', '')
        side = getattr(order, 'side', None)
        stock_code = order.stock_code

        if order.order_status == OrderStatus_Rejected:
            self.messager.send_text_as_md(f'订单驳回：{stock_code} {status_msg}')

        elif order.order_status == OrderStatus_Filled:
            traded_volume = order.order_volume
            traded_price = order.price

            if side == OrderSide_Sell:
                del_held_day(self.disk_lock, self.path_held, stock_code)
                del_key(self.disk_lock, self.path_max_prices, stock_code)
                del_key(self.disk_lock, self.path_min_prices, stock_code)

                name = self.stock_names.get_name(stock_code)
                record_deal(
                    lock=self.disk_lock,
                    path=self.path_deal,
                    order_time=datetime.datetime.now().timestamp(),
                    code=stock_code,
                    name=name,
                    side='卖成',
                    remark=status_msg,
                    price=traded_price,
                    volume=traded_volume,
                )
                self.messager.send_text_as_md(
                    f'{datetime.datetime.now().strftime("%H:%M:%S")} 卖成 {stock_code}{MSG_OUTER_SEPARATOR}'
                    f'{name} {traded_volume}股 {traded_price:.2f}元',
                    '[卖成]')

            elif side == OrderSide_Buy:
                new_held(self.disk_lock, self.path_held, [stock_code])

                name = self.stock_names.get_name(stock_code)
                record_deal(
                    lock=self.disk_lock,
                    path=self.path_deal,
                    order_time=datetime.datetime.now().timestamp(),
                    code=stock_code,
                    name=name,
                    side='买成',
                    remark=status_msg,
                    price=traded_price,
                    volume=traded_volume,
                )
                self.messager.send_text_as_md(
                    f'{datetime.datetime.now().strftime("%H:%M:%S")} 买成 {stock_code}{MSG_OUTER_SEPARATOR}'
                    f'{name} {traded_volume}股 {traded_price:.2f}元',
                    '[买成]')


class GmCache:
    gm_callback: Optional[GmCallback] = None


def _is_gm_trading_session(now: Optional[datetime.datetime] = None) -> bool:
    """交易日且在 09:30~11:30、13:00~15:00 连续竞价时段"""
    now = now or datetime.datetime.now()
    if not check_is_open_day(now.strftime('%Y-%m-%d')):
        return False
    curr_time = now.strftime('%H:%M')
    return ('09:30' <= curr_time <= '11:30') or ('13:00' <= curr_time <= '15:00')

# ================================ 掘金回调 ================================

def on_execution_report(rpt: ExecRpt):
    GmCache.gm_callback.on_execution_report(GmOrder.from_exec_rpt(rpt))


def on_order_status(order: Order):
    GmCache.gm_callback.on_order_status(GmOrder.from_order(order))


def on_trade_data_connected():
    print('[掘金通知] 交易服务已连接\n', end='')


def on_trade_data_disconnected():
    print('[掘金通知] 交易服务已断开\n', end='')


def on_error(error_code, error_info):
    print(f'[掘金通知] 错误码:{error_code} 错误信息:{error_info}\n', end='')

# ================================ 账户状态 ================================

GM_ACCOUNT_STATE_LABELS = {
    0: '未知',
    1: '连接中',
    2: '已连接',
    3: '已登录',
    4: '断开中',
    5: '已断开',
    6: '错误',
}

GmAccountStatus: Optional[int] = None


def on_account_status(account_status: AccountStatus):
    global GmAccountStatus
    state = account_status.status.state
    if GmAccountStatus == state:
        return
    GmAccountStatus = state
    label = GM_ACCOUNT_STATE_LABELS.get(state, f'未知({state})')
    print(f'[掘金通知] 账户状态：{label}\n', end='')
