"""发布用常量和委托流水。"""
import csv
import threading
from datetime import datetime

from tools.constants import (
    DEFAULT_DAILY_COLUMNS,
    REPURCHASE_CODES,
    DataSource,
    ExitRight,
    IndexSymbol,
    InfoItem,
)
from tools.utils_record import DEAL_HEADER, ORDER_HEADER, record_deal, record_order


def test_daily_columns_match_resample_inputs():
    assert DEFAULT_DAILY_COLUMNS == ["datetime", "open", "high", "low", "close", "volume", "amount"]


def test_constants_are_unique():
    sources = [DataSource.AKSHARE, DataSource.TUSHARE, DataSource.MOOTDX, DataSource.TDXZIP, DataSource.MINIQMT, DataSource.BAOSTOCK]
    assert len(sources) == len(set(sources))
    assert ExitRight.BFQ == ""
    assert {ExitRight.QFQ, ExitRight.HFQ} == {"qfq", "hfq"}
    indexes = [getattr(IndexSymbol, name) for name in dir(IndexSymbol) if name.startswith("INDEX_")]
    assert len(indexes) == len(set(indexes))
    assert IndexSymbol.INDEX_HS_300 == "000300"
    assert InfoItem.DayCount == "day_count"


def test_repurchase_codes_carry_exchange():
    assert REPURCHASE_CODES
    assert all(code.endswith(".SZ") or code.endswith(".SH") for code in REPURCHASE_CODES)
    assert len(REPURCHASE_CODES) == len(set(REPURCHASE_CODES))


def test_order_and_deal_logs_append_csv(tmp_path):
    order_path = tmp_path / "orders.csv"
    deal_path = tmp_path / "deals.csv"
    lock = threading.Lock()
    moment = datetime(2026, 12, 7, 10, 15, 30)

    record_order(lock, str(order_path), moment, "000001.SZ", "平安银行", "市买委托", "买入", 10.126, 100)
    record_order(lock, str(order_path), moment, "600000.SH", "浦发银行", "限买委托", "买入", 8, 200)
    record_deal(lock, str(deal_path), moment.timestamp(), "000001.SZ", "平安银行", "买入成交", "成交", 10.1, 100)

    with order_path.open(newline="", encoding="gbk") as handle:
        rows = list(csv.reader(handle))
    assert rows[0] == ORDER_HEADER
    assert rows[1][2:8] == ["000001.SZ", "平安银行", "市买委托", "买入", "10.126", "100"]
    assert rows[2][2] == "600000.SH"
    assert len(rows) == 3

    with deal_path.open(newline="", encoding="gbk") as handle:
        deal_rows = list(csv.reader(handle))
    assert deal_rows[0] == DEAL_HEADER
    assert deal_rows[1][2] == "000001.SZ"
    assert deal_rows[1][6] == "10.1"
