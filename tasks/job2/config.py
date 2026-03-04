# -*- coding: utf-8 -*-
# author bryan.jia
"""
PyFlink 高级特性 Demo —— 统一配置中心
"""

# ==================== Kafka ====================
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",
    "topic": "events",                  # 主事件 topic
    "late_topic": "late_events",        # 迟到数据 topic
    "group_id": "pyflink_demo_group",
}

# ==================== MongoDB ====================
MONGO_CONFIG = {
    "host": "172.16.1.66",
    "port": 27017,
    "username": "root",
    "password": "magna123",
    "db": "pyflink_demo",
    "dim_collection": "dim_action_config",      # 维表
    "result_collection": "event_results",        # Task1 聚合结果
    "exactly_once_collection": "exactly_once_results",  # Task2 幂等写入
    "enriched_collection": "enriched_events",    # Task4 关联结果
}

MONGO_URI = f"mongodb://{MONGO_CONFIG['username']}:{MONGO_CONFIG['password']}@{MONGO_CONFIG['host']}:{MONGO_CONFIG['port']}"

# ---- Redis 配置（终极版） ----
REDIS_CONFIG = {
    "host": "172.16.1.66",
    "port": 6379,
    "db": 0,
    "password": "magna123",
    "decode_responses": True,
    "socket_connect_timeout": 10,
    "socket_timeout": 10,
}

# ==================== Flink ====================
FLINK_JARS_PATH = "/root/bryan/flink_jars/"

FLINK_CONFIG = {
    "host": "172.16.1.66",
    "port": 8081,
}

FLINK_KAFKA_DEPS = [
    f"file://{FLINK_JARS_PATH}flink-connector-kafka-1.17.2.jar"
    
]
# f"file://{FLINK_JARS_PATH}kafka-clients-3.4.0.jar",
FLINK_ALL_DEPS = FLINK_KAFKA_DEPS + [
    f"file://{FLINK_JARS_PATH}flink-connector-jdbc-3.1.2-1.17.jar",
    f"file://{FLINK_JARS_PATH}mysql-connector-j-8.2.0.jar",
]

# ==================== 公共常量 ====================
WATERMARK_DELAY_SECONDS = 120       # Watermark 最大延迟 2 分钟
WINDOW_SIZE_MINUTES = 1             # 滚动窗口大小 1 分钟
ALLOWED_LATENESS_SECONDS = 60       # Allowed Lateness 1 分钟
CHECKPOINT_INTERVAL_MS = 10000      # Checkpoint 间隔 10 秒
STATE_TTL_MINUTES = 5               # State TTL 5 分钟
CACHE_TTL_SECONDS = 60              # Redis 缓存 TTL 60 秒

# ==================== 模拟数据 ====================
ACTIONS = ["click", "browse", "order", "pay", "search", "share"]
USER_ID_RANGE = (100, 200)          # user_100 ~ user_199
