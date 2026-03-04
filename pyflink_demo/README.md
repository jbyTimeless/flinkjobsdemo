# PyFlink 高级特性 Demo

> 基于 PyFlink 1.17.2 的五大核心特性演示项目

## 项目概述

| 任务 | 文件 | Flink 特性 |
|:------|:-----|:-----------|
| Task 1 | `task1_eventtime_watermark.py` | Event Time, Watermark, Tumbling Window, Allowed Lateness, Side Output |
| Task 2 | `task2_exactly_once.py` | Checkpoint, Kafka Exactly-once, Upsert 幂等写入 (MongoDB) |
| Task 3 | `task3_keyed_state_ttl.py` | ValueState, MapState, StateTtlConfig, 状态治理 |
| Task 4 | `task4_temporal_join.py` | Lookup Join (MongoDB 维表), Redis 缓存, 缓存一致性 |
| Task 5 | `task5_savepoint.py` | Savepoint 触发/恢复, 状态快照, Checkpoint 对比 |

## 环境依赖

### Python 依赖
```bash
pip install apache-flink==1.17.2 kafka-python pymongo redis
```

### 外部服务
| 服务 | 地址 | 用途 |
|:-----|:-----|:-----|
| Kafka 3.5.1 | `172.16.1.66:9092` | 事件数据源 (topic: `events`) |
| MongoDB | `172.16.1.66:27017` | 维表 + 结果存储 (db: `pyflink_demo`) |
| Redis | `172.16.1.66:6379` | 缓存层 + 状态输出 |

### Flink JAR 依赖
位于 `/root/bryan/flink_jars/`:
- `flink-connector-kafka-1.17.2.jar`
- `kafka-clients-3.4.0.jar`

## 快速开始

```bash
# 1. 初始化 MongoDB & Redis
python3 pyflink_demo/init_mongodb.py

# 2. 启动 Kafka 数据生产者 (另开终端)
python3 pyflink_demo/producer.py

# 3. 运行各 Task (选择任一)
python3 pyflink_demo/task1_eventtime_watermark.py
python3 pyflink_demo/task2_exactly_once.py
python3 pyflink_demo/task3_keyed_state_ttl.py
python3 pyflink_demo/task4_temporal_join.py
python3 pyflink_demo/task5_savepoint.py
```

## 数据格式

### 事件数据 (Kafka topic: `events`)
```json
{
    "event_id": "a1b2c3d4",
    "user_id": "user_150",
    "event_time": 1740000000000,
    "action": "click",
    "value": 25.50
}
```

`producer.py` 会故意制造:
- **30% 乱序数据**: event_time 回拨 0~120 秒 (在 Watermark 范围内)
- **10% 迟到数据**: event_time 回拨 120~300 秒 (超过 allowed lateness)

### 维表数据 (MongoDB: `dim_action_config`)
| action_name | category | weight | description |
|:------------|:---------|:-------|:------------|
| click | interaction | 1.0 | 用户点击事件 |
| browse | interaction | 0.5 | 用户浏览事件 |
| search | interaction | 0.8 | 用户搜索事件 |
| order | transaction | 5.0 | 用户下单事件 |
| pay | transaction | 10.0 | 用户支付事件 |
| share | social | 2.0 | 用户分享事件 |

## 各 Task 说明

### Task 1: Event-time + Watermark + 迟到数据
- **窗口**: 1 分钟滚动窗口, 按 action 分组
- **聚合**: PV / UV / avg(value)
- **Watermark**: 最大延迟 2 分钟
- **Allowed Lateness**: 1 分钟 (窗口触发后仍接受迟到数据, 触发 UPDATE)
- **Side Output**: 超过 allowed lateness 的数据路由到侧输出

### Task 2: Exactly-once + 幂等写入
- **Checkpoint**: 10 秒间隔, EXACTLY_ONCE 模式
- **幂等策略**: MongoDB `update_one(upsert=True)`, 以 (window_start, action) 为唯一键
- **验证**: Kill 进程 -> 重启 -> 检查 MongoDB 无重复

### Task 3: Keyed State + TTL
- **ValueState**: 用户累计事件数
- **MapState**: 用户每个 action 的累计 value
- **TTL**: 5 分钟, OnCreateAndWrite, 增量清理
- **输出**: Redis `state:{user_id}`

### Task 4: 维表 Join + 缓存一致性
- **Lookup Join**: 事件 action 关联 MongoDB `dim_action_config`
- **Redis 缓存**: TTL 60 秒, 先查缓存再查 MongoDB
- **结果**: 增强事件写入 MongoDB `enriched_events`

### Task 5: Savepoint 机制
- **有状态处理**: ValueState + 窗口聚合
- **Savepoint 操作**: `flink savepoint <jobId> <path>`
- **恢复操作**: `flink run -s <savepoint-path> -py task5_savepoint.py`

## 配置修改

所有配置集中在 `config.py`, 可修改:
- 服务连接地址 (Kafka / MongoDB / Redis)
- 窗口大小 / Watermark 延迟 / TTL 等参数
- Flink JAR 路径
