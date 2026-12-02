import datetime

from data.delegate.amazing_delegate import AmazingDelegate
from data.delegate.amazing_helper import AmazingSecurityType
from data.tick.tick_quote import TickPayload


def callback(payload: TickPayload) -> None:
    print(f"{datetime.datetime.now()} {payload}\n", end="")


def demo() -> None:
    security_type = AmazingSecurityType.HS_ETF
    codes = AmazingDelegate.get_codes(security_type)
    print(f"{security_type}: {len(codes)}")


if __name__ == "__main__":
    demo()
