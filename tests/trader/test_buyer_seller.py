"""买入槽位和卖出触发，使用假委托，不连接柜台。"""
import pandas as pd
import pytest

from gateway.base_protocol import BaseOrder
from tests.conftest import buy_parameters, position, quote, sell_parameters
from trader.buyer import BaseBuyer, LimitedBuyer
from trader.seller import BaseSeller, LimitedSeller, append_daily_quote
from trader.seller_components import FallSeller, HardSeller, SafeSeller, SwitchSeller
from trader.seller_groups import ClassicGroupSeller
from tools.constants import InfoItem


def _buyer(delegate, **overrides) -> BaseBuyer:
    return BaseBuyer("probe", delegate, buy_parameters(**overrides))


def test_buy_selections_respects_slot_cash_and_holding(delegate):
    buyer = _buyer(delegate, slot_capacity=100_000, slot_count=2, once_buy_limit=2, daily_buy_max=5)
    selections = {
        "000001.SZ": {"price": 10, "lastClose": 10},
        "600000.SH": {"price": 20, "lastClose": 20},
        "300750.SZ": {"price": 30, "lastClose": 30},
    }
    today = buyer.buy_selections(selections, {}, "2026-12-07", [], available_cash=250_000)
    bought = [item["code"] for item in delegate.market_opens]
    assert bought == ["000001.SZ", "600000.SH"]
    assert delegate.market_opens[0]["volume"] == 10000
    assert delegate.market_opens[1]["volume"] == 5000
    assert today["2026-12-07"] == set()
    assert set(buyer.order_status) == {"000001.SZ", "600000.SH"}

    delegate.market_opens.clear()
    held_buyer = _buyer(delegate, slot_capacity=100_000, slot_count=2, once_buy_limit=2)
    held_buyer.buy_selections(
        selections,
        {},
        "2026-12-07",
        [position("000001.SZ", volume=100, open_price=10)],
        available_cash=250_000,
    )
    assert [item["code"] for item in delegate.market_opens] == ["600000.SH"]


def test_market_order_uses_limit_order_near_limit_up(delegate):
    buyer = _buyer(delegate)
    assert buyer.order_buy("000001.SZ", price=10.5, last_close=10, volume=1000, remark="买", market=True)
    assert delegate.market_opens[0]["price"] == 10.68

    assert buyer.order_buy("000001.SZ", price=10.9, last_close=10, volume=1000, remark="涨停", market=True)
    assert delegate.limit_opens[0]["price"] == 11.0
    assert delegate.limit_opens[0]["volume"] == 1000


def test_buy_guards_for_board_lot_risk_and_pending(delegate):
    buyer = _buyer(delegate, risk_control=True, slot_capacity=10_000)
    assert buyer.order_buy("688001.SH", price=10, last_close=10, volume=100, remark="科创") is False
    assert delegate.market_opens == []

    assert buyer.order_buy("000001.SZ", price=10, last_close=10, volume=5000, remark="风控") is True
    assert delegate.market_opens[0]["volume"] == 1000

    delegate.orders = [BaseOrder("600000.SH", "1", 100, 8, 1, 1)]
    delegate.orders[0].side = 1
    skipped = buyer.buy_selections(
        {"600000.SH": {"price": 8, "lastClose": 8}},
        {},
        "2026-12-07",
        [],
        available_cash=500_000,
    )
    assert skipped["2026-12-07"] == set()
    assert len(delegate.market_opens) == 1


def test_pending_market_buy_confirms_after_three_ticks(delegate):
    buyer = _buyer(delegate, once_buy_limit=1, slot_count=1)
    buyer.buy_selections(
        {"000001.SZ": {"price": 10, "lastClose": 10}},
        {},
        "2026-12-07",
        [],
        available_cash=200_000,
    )
    today = {"2026-12-07": set()}
    held = []
    for _ in range(2):
        buyer.buy_selections({}, today, "2026-12-07", held, available_cash=200_000)
        assert "000001.SZ" not in today["2026-12-07"]

    held = [position("000001.SZ")]
    buyer.buy_selections({}, today, "2026-12-07", held, available_cash=200_000)
    assert today["2026-12-07"] == {"000001.SZ"}
    assert buyer.order_status == {}


def test_limited_buyer_scales_volume(delegate):
    buyer = LimitedBuyer("probe", delegate, buy_parameters(), volume_ratio=0.5)
    assert buyer.order_buy("000001.SZ", 10, 10, 350, "半仓", market=False) is True
    assert delegate.limit_opens[0]["volume"] == 100
    assert delegate.limit_opens[0]["price"] == 10.02


def test_append_daily_quote_uses_last_price_as_close():
    history = pd.DataFrame(columns=["datetime", "open", "high", "low", "close", "volume", "amount"])
    appended = append_daily_quote(history, quote(lastPrice=10.8, open=10, high=11, low=9.7, volume=5, amount=50), "20261207")
    again = append_daily_quote(appended, quote(lastPrice=11), "20261208")
    assert list(again["close"]) == [10.8, 11]
    assert list(again["datetime"]) == ["20261207", "20261208"]


def test_hard_seller_stop_loss_take_profit_and_time_gate(delegate):
    seller = HardSeller("probe", delegate, sell_parameters())
    held = position(open_price=10)
    common = dict(code="000001.SZ", curr_date="2026-12-07", position=held, held_day=1, max_price=None, history=None, ticks=None, extra=None)

    assert seller.check_sell(quote=quote(lastPrice=9.4), curr_time="10:00", **common) is True
    assert delegate.market_closes[-1]["price"] == pytest.approx(9.37)
    assert "硬止损" in delegate.market_closes[-1]["labels"]["reason"]

    assert seller.check_sell(quote=quote(lastPrice=11.0), curr_time="10:00", **common) is True
    assert "硬止盈" in delegate.market_closes[-1]["labels"]["reason"]

    assert seller.check_sell(quote=quote(lastPrice=10.2), curr_time="10:00", **common) is False
    assert seller.check_sell(quote=quote(lastPrice=9.0), curr_time="09:20", **common) is False
    assert seller.check_sell(quote=quote(lastPrice=9.0), curr_time="10:00", held_day=0, **{k: v for k, v in common.items() if k != "held_day"}) is False


def test_sell_at_limit_down_switches_to_limit_order(delegate):
    seller = BaseSeller("probe", delegate, sell_parameters(order_premium=0.03))
    seller.order_sell("000001.SZ", quote(lastPrice=9.01, lastClose=10), 100, "跌停")
    assert delegate.limit_closes[0]["price"] == 9.0
    seller.order_sell("000001.SZ", quote(lastPrice=9.01, lastClose=10), 0, "无量")
    assert len(delegate.limit_closes) == 1


def test_safe_switch_and_fall_sellers(delegate):
    held = position(open_price=10)
    common = dict(code="000001.SZ", curr_date="2026-12-07", position=held, history=None, ticks=None, extra=None)

    safe = SafeSeller("probe", delegate, sell_parameters(safe_use_high=False))
    assert safe.check_sell(quote=quote(lastPrice=9.5, open=10, lastClose=10), curr_time="09:40", held_day=1, max_price=None, **common) is True
    assert safe.check_sell(quote=quote(lastPrice=9.9, open=10, lastClose=10), curr_time="09:40", held_day=1, max_price=None, **common) is False

    switch = SwitchSeller("probe", delegate, sell_parameters())
    assert switch.check_sell(quote=quote(lastPrice=10.5), curr_time="10:00", held_day=2, max_price=None, **common) is True
    assert switch.check_sell(quote=quote(lastPrice=10.7), curr_time="10:00", held_day=2, max_price=None, **common) is False

    fall = FallSeller("probe", delegate, sell_parameters())
    assert fall.check_sell(quote=quote(lastPrice=10.0), curr_time="10:00", held_day=1, max_price=10.4, **common) is True
    assert fall.check_sell(quote=quote(lastPrice=10.3), curr_time="10:00", held_day=1, max_price=10.4, **common) is False


def test_classic_group_stops_after_first_seller(delegate):
    seller = ClassicGroupSeller("probe", delegate, sell_parameters())
    held_info = {"000001.SZ": {InfoItem.DayCount: 1}}
    seller.execute_sell(
        quotes={"000001.SZ": quote(lastPrice=9.4, open=10, volume=100)},
        curr_date="2026-12-07",
        curr_time="10:00",
        positions=[position(open_price=10)],
        held_info=held_info,
        max_prices={"000001.SZ": 11.5},
        cache_history={},
    )
    assert len(delegate.market_closes) == 1
    assert "硬止损" in delegate.market_closes[0]["labels"]["reason"]


def test_limited_seller_rounds_volume_down(delegate):
    seller = LimitedSeller("probe", delegate, sell_parameters(order_percent=0.5))
    seller.order_sell("000001.SZ", quote(lastPrice=10), 350, "减半")
    assert delegate.market_closes[0]["volume"] == 100


def test_execute_sell_skips_suspended_or_untracked_positions(delegate):
    seller = HardSeller("probe", delegate, sell_parameters())
    seller.execute_sell(
        quotes={
            "000001.SZ": quote(lastPrice=9, open=0, volume=0),
            "600000.SH": quote(lastPrice=9),
        },
        curr_date="2026-12-07",
        curr_time="10:00",
        positions=[position("000001.SZ"), position("600000.SH")],
        held_info={"000001.SZ": {InfoItem.DayCount: 1}},
        max_prices={},
        cache_history={},
    )
    assert delegate.market_closes == []
