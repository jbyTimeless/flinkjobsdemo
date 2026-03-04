# -*- coding: utf-8 -*-
# author bryan.jia
"""
任务 4: 维表 Join (Lookup Join) + 缓存一致性

Flink 特性演示:
  ✅ Lookup Join (维表关联) —— 事件流 (Kafka) 实时关联外部静态或缓慢变化的维表 (MongoDB)
  ✅ Redis 缓存层 —— 经典的 Cache-Aside 模式，在高并发场景下大幅降低数据库压力
  ✅ 缓存一致性 —— 通过设置 Redis TTL (存活时间) 实现数据的最终一致性

Demo 效果:
  1. 事件中的 action 维度实时关联 MongoDB 中的详细配置（分类、权重、描述）
  2. 演示“缓存命中”与“缓存击穿”后的加载逻辑
  3. 增强后的事件（Enriched Events）实时写入 MongoDB，实现数据拓宽

运行方式:
  # 先初始化维表数据
  python3 pyflink_demo/init_mongodb.py
  # 再运行 Task4
  python3 pyflink_demo/task4_temporal_join.py

维表数据 (dim_action_config):
  action_name | category    | weight | description
  ─────────────────────────────────────────────────
  click       | interaction | 1.0    | 用户点击事件
  browse      | interaction | 0.5    | 用户浏览事件
  search      | interaction | 0.8    | 用户搜索事件
  order       | transaction | 5.0    | 用户下单事件
  pay         | transaction | 10.0   | 用户支付事件
  share       | social      | 2.0    | 用户分享事件
"""
import os
import sys
import json
from datetime import datetime

if __name__ == "__main__":
    parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if parent_dir not in sys.path:
        sys.path.insert(0, parent_dir)
    __package__ = "pyflink_demo"

from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaOffsetsInitializer,
)
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.common.serialization import SimpleStringSchema
import pymongo
import redis as redis_lib

from .config import (
    KAFKA_CONFIG, FLINK_JARS_PATH, MONGO_URI, MONGO_CONFIG,
    REDIS_CONFIG, CACHE_TTL_SECONDS, CHECKPOINT_INTERVAL_MS,
)


class TemporalJoinProcessor(KeyedProcessFunction):
    """
    维表 Join 处理器

    实现 Lookup Join 模式:
    1. 收到事件 -> 提取 action
    2. 先查 Redis 缓存 (key: dim:{action})
    3. 缓存未命中 -> 查 MongoDB dim_action_config
    4. 查询结果写回 Redis 缓存 (TTL 60 秒)
    5. 关联后的增强事件写入 MongoDB enriched_events

    缓存一致性策略:
    - TTL 自动过期: Redis 缓存设置 60 秒 TTL, 自动过期后下次查询会重新从 MongoDB 加载
    - 适用于维表更新频率低的场景
    - 如需强一致性, 可在维表更新时主动删除对应 Redis key
    """

    def __init__(self):
        self.redis_client = None
        self.mongo_client = None
        self.dim_collection = None
        self.enriched_collection = None
        self._cache_hits = 0
        self._cache_misses = 0
        self._processed = 0

    def open(self, runtime_context: RuntimeContext):
        """初始化 Redis 和 MongoDB 连接"""
        self.redis_client = redis_lib.Redis(**REDIS_CONFIG)
        self.mongo_client = pymongo.MongoClient(MONGO_URI)
        db = self.mongo_client[MONGO_CONFIG["db"]]
        self.dim_collection = db[MONGO_CONFIG["dim_collection"]]
        self.enriched_collection = db[MONGO_CONFIG["enriched_collection"]]
        print("✅ Redis & MongoDB 连接已建立")

    def _lookup_dimension(self, action):
        """
        维表查询 (带 Redis 缓存)

        查询流程:
        Redis 缓存 -> 命中 -> 返回
                  -> 未命中 -> MongoDB 查询 -> 写入 Redis -> 返回
        """
        cache_key = f"dim:{action}"

        # 1. 先查 Redis 缓存
        cached = self.redis_client.get(cache_key)
        if cached:
            self._cache_hits += 1
            return json.loads(cached)

        # 2. 缓存未命中, 查 MongoDB
        self._cache_misses += 1
        dim_doc = self.dim_collection.find_one(
            {"action_name": action},
            {"_id": 0, "action_name": 1, "category": 1, "weight": 1, "description": 1},
        )

        if dim_doc:
            # 3. 写回 Redis 缓存 (TTL 60 秒)
            self.redis_client.setex(
                cache_key, CACHE_TTL_SECONDS,
                json.dumps(dim_doc, ensure_ascii=False, default=str),
            )
            return dim_doc
        else:
            # 未知 action, 返回默认值
            return {
                "action_name": action,
                "category": "unknown",
                "weight": 0.0,
                "description": "未知行为",
            }

    def process_element(self, value, ctx):
        """
        处理每条事件:
        1. 查维表获取 action 的附加信息
        2. 合并为增强事件
        3. 写入 MongoDB
        """
        action = value["action"]

        # ---- 维表 Lookup ----
        dim_info = self._lookup_dimension(action)

        # ---- 构造增强事件 ----
        enriched_event = {
            "event_id": value["event_id"],
            "user_id": value["user_id"],
            "event_time": int(value["event_time"]),
            "event_time_str": datetime.fromtimestamp(
                int(value["event_time"]) / 1000
            ).strftime("%Y-%m-%d %H:%M:%S"),
            "action": action,
            "value": float(value["value"]),
            # 维表关联字段
            "category": dim_info.get("category", "unknown"),
            "weight": float(dim_info.get("weight", 0)),
            "description": dim_info.get("description", ""),
            "weighted_value": round(float(value["value"]) * float(dim_info.get("weight", 0)), 2),
            "processed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }

        # ---- 写入 MongoDB ----
        try:
            self.enriched_collection.insert_one(enriched_event.copy())
        except Exception as e:
            print(f"⚠️ MongoDB 写入失败: {e}")

        # ---- 日志输出 ----
        self._processed += 1
        if self._processed % 10 == 0:
            hit_rate = (
                round(self._cache_hits / (self._cache_hits + self._cache_misses) * 100, 1)
                if (self._cache_hits + self._cache_misses) > 0 else 0
            )
            print(
                f"\n🔗 ┌─── 维表 Join 结果 ──────────────────────────────"
                f"\n   │ event_id: {enriched_event['event_id']}"
                f"\n   │ user:     {enriched_event['user_id']}"
                f"\n   │ action:   {action} -> category: {dim_info.get('category')}"
                f"\n   │ value:    {value['value']} × weight({dim_info.get('weight')}) = "
                f"{enriched_event['weighted_value']}"
                f"\n   │"
                f"\n   │ 📊 缓存统计: 命中={self._cache_hits} 未命中={self._cache_misses}"
                f" 命中率={hit_rate}%"
                f"\n   │ 💡 Redis 缓存 TTL={CACHE_TTL_SECONDS}s, 过期后自动刷新"
                f"\n   └───────────────────────────────────────────────────"
            )

        yield json.dumps(enriched_event, ensure_ascii=False, default=str)


def run_task4():
    """运行 Task 4: 维表 Join + 缓存一致性"""

    print("\n" + "=" * 60)
    print("🚀 Task 4: 维表 Join (Temporal Join) + 缓存一致性")
    print("=" * 60)
    print(f"""
📖 维表关联 (Join) 原理与模式:
   在流处理中，维表关联是极其常见的需求（如：订单流关联用户信息）。
   
   1. Lookup Join (本 Demo 使用):
      - 方式: 来一条数据，查一次外部数据库（或缓存）。
      - 优点: 简单直观，实时性强。
      - 缺点: 对外部库压力大，性能受限于 IO（所以需要 Redis 缓存）。
   
   2. Temporal Join (时态表关联):
      - 概念: 指“关联该事件发生那一刻”的维度快照。
      - 背景: 如果维度会随时间变化（如：汇率、会员等级），Lookup Join 可能导致结果不准确（查到的是现在的值而非过去的值）。
      - 实现: 生产中常配合 Flink SQL + Changelog 流实现。
   
   3. 缓存一致性方案:
      - TTL 方案 (Demo 采用): 缓存 60秒。优点是简单，不增加链路复杂度；缺点是维表修改后有最高 60秒延迟。
      - 主动失效: 在更新维表的代码里执行 `redis.del(key)`。优点是强一致，缺点是需要代码侵入。
""")

    # ---- 创建执行环境 ----
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)

    # JAR 依赖
    env.add_jars(*[f"file://{FLINK_JARS_PATH}{jar}" for jar in [
        "flink-connector-kafka-1.17.2.jar",
        "kafka-clients-3.4.0.jar",
    ]])

    # Checkpoint
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)

    # ---- Kafka Source ----
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_CONFIG["bootstrap_servers"])
        .set_topics(KAFKA_CONFIG["topic"])
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task4")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # ---- 数据流 ----
    raw_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "kafka_source",
    )

    parsed_stream = (
        raw_stream
        .map(
            lambda x: json.loads(x),
            output_type=Types.MAP(Types.STRING(), Types.STRING()),
        )
        .filter(lambda x: x is not None)
        .map(
            lambda x: {
                "event_id": x["event_id"],
                "user_id": x["user_id"],
                "event_time": int(x["event_time"]),
                "action": x["action"],
                "value": float(x["value"]),
            },
            output_type=Types.MAP(Types.STRING(), Types.STRING()),
        )
    )

    # 按 action 分组, 执行维表 Join
    result_stream = (
        parsed_stream
        .key_by(lambda x: x["action"])
        .process(
            TemporalJoinProcessor(),
            output_type=Types.STRING(),
        )
    )

    result_stream.print().name("enriched_events")

    # ---- 执行 ----
    print("📤 提交 Flink Job...")
    env.execute("Task4_TemporalJoin_Cache_Demo")


if __name__ == "__main__":
    run_task4()
