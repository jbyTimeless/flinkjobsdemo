# -*- coding: utf-8 -*-
# author bryan.jia
"""
任务 4: 维表 Join (Lookup Join) + 缓存一致性
最终修复版：
✅ 解决 int/float 序列化 encode 错误（核心）
✅ 保留 Redis 完整认证+容错
✅ 保留 MongoDB 连接/写入容错
✅ 优化 Flink 类型声明，匹配实际数据类型
"""
import os
import sys
import json
from datetime import datetime

# ==================== 内置配置 ====================
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",
    "topic": "events",
    "group_id": "pyflink_demo_group",
}

MONGO_CONFIG = {
    "host": "172.16.1.66",
    "port": 27017,
    "username": "root",
    "password": "magna123",
    "db": "pyflink_demo",
    "dim_collection": "dim_action_config",
    "enriched_collection": "enriched_events",
}
MONGO_URI = f"mongodb://{MONGO_CONFIG['username']}:{MONGO_CONFIG['password']}@{MONGO_CONFIG['host']}:{MONGO_CONFIG['port']}"

REDIS_CONFIG = {
    "host": "172.16.1.66",
    "port": 6379,
    "db": 0,
    "username": "default",
    "password": "magna123",
    "decode_responses": True,
    "socket_connect_timeout": 10,
    "socket_timeout": 10,
}

CACHE_TTL_SECONDS = 60
CHECKPOINT_INTERVAL_MS = 10000

# ==================== 核心依赖 ====================
from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.common.serialization import SimpleStringSchema
import pymongo
import redis as redis_lib
from redis.exceptions import AuthenticationError, ConnectionError


class TemporalJoinProcessor(KeyedProcessFunction):
    """维表 Join 处理器（修复序列化+容错）"""

    def __init__(self):
        self.redis_client = None
        self.mongo_client = None
        self.dim_collection = None
        self.enriched_collection = None
        self._cache_hits = 0
        self._cache_misses = 0
        self._processed = 0
        self._redis_available = False

    def open(self, runtime_context: RuntimeContext):
        """初始化 Redis/MongoDB（保留容错逻辑）"""
        # 1. Redis 初始化 + 认证
        try:
            self.redis_client = redis_lib.Redis(**REDIS_CONFIG)
            try:
                self.redis_client.execute_command("AUTH", REDIS_CONFIG["username"], REDIS_CONFIG["password"])
            except:
                self.redis_client.execute_command("AUTH", REDIS_CONFIG["password"])
            if self.redis_client.ping():
                self._redis_available = True
                test_key = "test:task4:connection"
                self.redis_client.setex(test_key, 60, json.dumps({"status": "ok"}, ensure_ascii=False))
                print("✅ Redis 连接+认证+写入测试成功！")
            else:
                raise Exception("Redis Ping 失败")
        except (AuthenticationError, ConnectionError) as e:
            self._redis_available = False
            print(f"❌ Redis 异常: {str(e)}，降级为直连 MongoDB")
        except Exception as e:
            self._redis_available = False
            print(f"❌ Redis 初始化失败: {str(e)}，降级为直连 MongoDB")

        # 2. MongoDB 初始化
        try:
            self.mongo_client = pymongo.MongoClient(
                MONGO_URI,
                serverSelectionTimeoutMS=5000,
                retryWrites=True
            )
            self.mongo_client.admin.command('ping')
            db = self.mongo_client[MONGO_CONFIG["db"]]
            self.dim_collection = db[MONGO_CONFIG["dim_collection"]]
            self.enriched_collection = db[MONGO_CONFIG["enriched_collection"]]
            print("✅ MongoDB 连接成功！")
        except Exception as e:
            print(f"❌ MongoDB 初始化失败: {str(e)}")
            raise e

    def _lookup_dimension(self, action):
        """维表查询（保留容错）"""
        cache_key = f"dim:{action}"
        dim_doc = None

        # 1. 查 Redis（可用时）
        if self._redis_available:
            try:
                cached = self.redis_client.get(cache_key)
                if cached:
                    self._cache_hits += 1
                    dim_doc = json.loads(cached)
                    print(f"💾 Redis 缓存命中: {cache_key}")
            except Exception as e:
                print(f"⚠️ Redis 查询失败: {str(e)}，降级查 MongoDB")

        # 2. 查 MongoDB
        if dim_doc is None:
            self._cache_misses += 1
            try:
                dim_doc = self.dim_collection.find_one(
                    {"action_name": action},
                    {"_id": 0, "action_name": 1, "category": 1, "weight": 1, "description": 1},
                )
            except Exception as e:
                print(f"⚠️ MongoDB 查询失败: {str(e)}")
                dim_doc = None

        # 3. 默认值
        if not dim_doc:
            dim_doc = {
                "action_name": action,
                "category": "unknown",
                "weight": 0.0,
                "description": "未知行为",
            }

        # 4. 写回 Redis
        if self._redis_available and dim_doc:
            try:
                self.redis_client.setex(
                    cache_key,
                    CACHE_TTL_SECONDS,
                    json.dumps(dim_doc, ensure_ascii=False, default=str)
                )
                print(f"💾 Redis 缓存写入成功: {cache_key}")
            except Exception as e:
                print(f"⚠️ Redis 写入失败: {str(e)}")

        return dim_doc

    def process_element(self, value, ctx):
        """处理事件（核心修复：所有数据转为字符串）"""
        try:
            # 1. 提取字段（确保action存在）
            action = value.get("action")
            if not action:
                print(f"⚠️ 事件缺少 action 字段: {value}")
                return

            # 2. 维表关联
            dim_info = self._lookup_dimension(action)

            # 3. 构造增强事件（所有值转为字符串，避免序列化错误）
            enriched_event = {
                "event_id": str(value["event_id"]),          # 转为字符串
                "user_id": str(value["user_id"]),            # 转为字符串
                "event_time": str(value["event_time"]),      # int → str
                "event_time_str": datetime.fromtimestamp(int(value["event_time"]) / 1000).strftime("%Y-%m-%d %H:%M:%S"),
                "action": str(action),
                "value": str(value["value"]),                # float → str
                "category": str(dim_info.get("category", "unknown")),
                "weight": str(dim_info.get("weight", 0)),    # float → str
                "description": str(dim_info.get("description", "")),
                "weighted_value": str(round(float(value["value"]) * float(dim_info.get("weight", 0)), 2)),  # float → str
                "processed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "cache_status": "hit" if (self._cache_hits > 0 and self._cache_hits >= self._cache_misses) else "miss",
            }

            # 4. 写入 MongoDB
            try:
                self.enriched_collection.insert_one(enriched_event.copy())
                print(f"✅ MongoDB 写入成功: {enriched_event['event_id']}")
            except Exception as e:
                print(f"⚠️ MongoDB 写入失败: {str(e)}")

            # 5. 统计日志
            self._processed += 1
            if self._processed % 10 == 0:
                total_queries = self._cache_hits + self._cache_misses
                hit_rate = round(self._cache_hits / total_queries * 100, 1) if total_queries > 0 else 0
                print(
                    f"\n🔗 ┌─── 维表 Join 统计 ──────────────────────────────"
                    f"\n   │ 处理事件数: {self._processed}"
                    f"\n   │ 缓存命中: {self._cache_hits} | 未命中: {self._cache_misses} | 命中率: {hit_rate}%"
                    f"\n   │ Redis状态: {'可用' if self._redis_available else '不可用'}"
                    f"\n   └───────────────────────────────────────────────────"
                )

            # 输出 JSON 字符串（避免类型问题）
            yield json.dumps(enriched_event, ensure_ascii=False)

        except Exception as e:
            print(f"⚠️ 事件处理失败: {str(e)}, 原始数据: {value}")
            import traceback
            traceback.print_exc()


def run_task4():
    """运行 Task4（核心修复：移除错误的类型声明）"""
    print("\n" + "=" * 60)
    print("🚀 Task 4: 维表 Join + 缓存一致性（最终修复版）")
    print("=" * 60)

    # 1. 创建环境
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)

    # 2. Kafka Source
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_CONFIG["bootstrap_servers"])
        .set_topics(KAFKA_CONFIG["topic"])
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task4")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # 3. 数据流处理（核心修复：移除错误的 Types.MAP 类型声明）
    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "kafka_source")

    # 修复1：解析为字典后，不强制指定 Types.MAP，让 Flink 自动推断
    parsed_stream = (
        raw_stream
        .map(lambda x: json.loads(x))          # 移除 output_type，自动推断
        .filter(lambda x: x is not None)
        # 修复2：所有值转为字符串，避免类型不匹配
        .map(lambda x: {
            "event_id": str(x["event_id"]),
            "user_id": str(x["user_id"]),
            "event_time": str(x["event_time"]),  # 关键：int → str
            "action": str(x["action"]),
            "value": str(x["value"]),            # 关键：float → str
        })
    )

    # 4. 维表 Join 处理
    result_stream = (
        parsed_stream
        .key_by(lambda x: x["action"])
        .process(TemporalJoinProcessor(), output_type=Types.STRING())  # 输出为字符串，无序列化问题
    )

    result_stream.print().name("enriched_events")

    # 5. 执行
    print("📤 提交 Flink Job...")
    env.execute("Task4_TemporalJoin_Cache_Final")


if __name__ == "__main__":
    current_dir = os.path.dirname(os.path.abspath(__file__))
    if current_dir not in sys.path:
        sys.path.insert(0, current_dir)
    run_task4()