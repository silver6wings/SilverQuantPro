"""掘金交易 demo: 在 main 里用注释开关查询和下单"""
import time

from credentials import GM_ACCOUNT_ID
from gateway.gm_callback import GmCallback
from gateway.gm_delegate import GmDelegate
from gateway.gm_protocol import GmAsset, GmOrder, GmPosition


def test_asset(delegate: GmDelegate) -> None:
    asset: GmAsset = delegate.check_asset()
    print(
        f'资金  可用 {asset.cash:.3f}  冻结 {asset.frozen_cash:.3f}  '
        f'市值 {asset.market_value:.3f}  总资产 {asset.total_asset:.3f}'
    )


def test_positions(delegate: GmDelegate) -> None:
    positions: list[GmPosition] = delegate.check_positions()
    print(f'持仓  {len(positions)}')
    for position in positions:
        print(
            f'  {position.stock_code}  数量 {position.volume}  '
            f'可用 {position.can_use_volume}  成本 {position.open_price:.3f}  '
            f'市值 {position.market_value:.3f}'
        )


def test_orders(delegate: GmDelegate) -> None:
    orders: list[GmOrder] = delegate.check_orders()
    print(f'委托  {len(orders)}')
    for order in orders:
        print(
            f'  {order.stock_code}  {order.order_id}  '
            f'方向 {order.side}  数量 {order.order_volume}  价格 {order.price:.3f}  '
            f'类型 {order.order_type}  状态 {order.order_status}'
        )


def test_limit_buy(delegate: GmDelegate) -> None:
    delegate.order_limit_open(CODE, PRICE, VOLUME, LABELS)


def test_market_buy(delegate: GmDelegate) -> None:
    delegate.order_market_open(CODE, PRICE, VOLUME, LABELS)


def test_limit_sell(delegate: GmDelegate) -> None:
    delegate.order_limit_close(CODE, PRICE, VOLUME, LABELS)


def test_market_sell(delegate: GmDelegate) -> None:
    delegate.order_market_close(CODE, PRICE, VOLUME, LABELS)


def main() -> None:
    delegate = GmDelegate(
        account_id=GM_ACCOUNT_ID,
        callback=GmCallback(),
        messager=None,
    )

    print('========== 查询 ==========\n', end='')
    test_asset(delegate)
    test_positions(delegate)
    test_orders(delegate)

    print('========== 下单 ==========\n', end='')
    # test_limit_buy(delegate)
    test_market_buy(delegate)

    # test_limit_sell(delegate)
    # test_market_sell(delegate)

    time.sleep(5)


if __name__ == '__main__':
    # 上交所市价单也需要传价格，卖出传 0 会出错

    CODE = '000001.SZ'
    PRICE = 0.00
    VOLUME = 1000
    LABELS = {'reason': '测试下单'}

    # CODE = '600000.SH'
    # PRICE = 10.20
    # VOLUME = 100
    # LABELS = {'reason': '测试下单'}

    main()
