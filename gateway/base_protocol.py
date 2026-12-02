class BaseAsset:
    """账户资金"""
    def __init__(
        self,
        cash: float,            # 可用资金
        frozen_cash: float,     # 冻结资金
        market_value: float,    # 市值
        total_asset: float,     # 总资产    
    ):
        self.cash = cash
        self.frozen_cash = frozen_cash
        self.market_value = market_value
        self.total_asset = total_asset


class BasePosition:
    """持仓信息"""
    def __init__(
        self,
        stock_code: str,        # 股票代码
        volume: int,            # 持仓数量
        can_use_volume: int,    # 可使用数量
        open_price: float,      # 开仓价格
        market_value: float,    # 市值
    ):
        self.stock_code = stock_code
        self.volume = volume
        self.can_use_volume = can_use_volume
        self.open_price = open_price
        self.market_value = market_value


class BaseOrder:
    """委托订单"""
    def __init__(
        self,
        stock_code: str,        # 股票代码
        order_id: str,          # 订单ID
        order_volume: int,      # 订单数量
        price: float,           # 订单价格
        order_type: int,        # 订单类型
        order_status: int,      # 订单状态
    ):
        self.stock_code = stock_code
        self.order_id = order_id
        self.order_volume = order_volume
        self.price = price
        self.order_type = order_type
        self.order_status = order_status
