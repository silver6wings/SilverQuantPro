"""网关数据对象只保存传入的账户、持仓和委托。"""
from gateway.base_protocol import BaseAsset, BaseOrder, BasePosition


def test_protocol_objects_keep_given_fields():
    asset = BaseAsset(100.5, 20, 80, 200.5)
    assert (asset.cash, asset.frozen_cash, asset.market_value, asset.total_asset) == (100.5, 20, 80, 200.5)

    holding = BasePosition("000001.SZ", 1000, 800, 10.5, 11000)
    assert holding.can_use_volume == 800
    assert holding.open_price == 10.5

    order = BaseOrder("600000.SH", "oid", 200, 8.8, 1, 1)
    assert order.order_id == "oid"
    assert order.order_status == 1
