# Changelog

所有关于本项目的显著变更都将记录在本文件中

## [ 0.0.5 ] 2026-12-08

### 添加

- framework 添加 调度器 Scheduler、任务 Task、上下文 Context
- framework 添加 日线历史 daily_history
- pytest 测试，覆盖数据、框架、交易、网关与工具

### 修改

- Tick / K 线管理归入 framework/real_time
- 交易时段与开市判断收到 trading_session
- 使用新 framework 设计重构 manager_demo 

## [ 0.0.4 ] 2026-12-02

### 添加

- 交易网关，掘金委托与回调
- 消息模块，钉钉 / 飞书
- 交易模块 Buyer / Seller
- MyTT 公式计算
- parquet 盘后检查

### 修改

- 数据委托归入 data/delegate
- 样例demo代码按数据 / 交易拆分

## [ 0.0.3 ] 2026-11-13

### 添加

- framework Tick 订阅与内存管理
- Amazing K 线订阅、调度与 NATS 通道
- K 线存储与 KlineManager
- K 线 / Tick parquet 读取
- AKShare 本地缓存

### 修改

- Tick 调度入口整理
- K 线时间与交易时段

### 删除

- 旧版 Tick 调度与 Amazing 订阅器

## [ 0.0.2 ] 2026-07-11

### 添加

- data 层 producer / consumer / service 基类
- MiniQMT Tick 通道与 xtdata 委托
- Amazing / MiniQMT 统一行情结构
- Tick 调度入口

### 修改

- NATS 收发与服务管理重构

## [ 0.0.1 ] 2026-06-16

### 添加

- NATS 服务与消息收发
- Amazing Tick 行情接入与委托
- 基础工具与凭证样例

### 修改

- 行情解析与快照结构
