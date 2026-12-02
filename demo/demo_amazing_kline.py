"""
Amazing 历史日线最小示例。

query_kline 返回 dict[代码, DataFrame]，不是单独一张表。
MarketData 仍要一份交易日历，用来按 begin_date / end_date 切区间。

用法
----
    PYTHONPATH=. .venv/Scripts/python demo/demo_amazing_kline.py
"""
import AmazingData as ad

from data.delegate.amazing_helper import am_login, am_logout, get_am_data

CODE = "000001.SH"
BEGIN_DATE = 20250101
END_DATE = 20251201


def main() -> None:
    am_login()
    try:
        calendar = get_am_data().get_calendar()
        market = ad.MarketData(calendar)
        result = market.query_kline(
            code_list=[CODE],
            begin_date=BEGIN_DATE,
            end_date=END_DATE,
            period=ad.constant.Period.day.value,
        )
    finally:
        am_logout()

    print(result[CODE])


if __name__ == "__main__":
    main()
