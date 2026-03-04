# -*- coding: utf-8 -*-
# author bryan.jia
"""
任务 3: Keyed State + TTL + 大状态治理（修复 Redis 写入问题）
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

CHECKPOINT_INTERVAL_MS = 10000
STATE_TTL_MINUTES = 5

# ==================== 核心依赖 ====================
from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor, MapStateDescriptor, StateTtlConfig
from pyflink.common.time import Time as TtlTime
from pyflink.common.serialization import SimpleStringSchema
import redis as redis_lib


class StatefulUserProcessor(KeyedProcessFunction):
    """有状态处理器（修复 Redis 写入）"""

    def __init__(self):
        self.event_count_state = None
        self.action_values_state = None
        self.redis_client = None
        self._processed_count = 0
        self._redis_init_failed = False  # 标记 Redis 初始化是否失败

    def open(self, runtime_context: RuntimeContext):
        """初始化 + 强制 Redis 认证（加强调试日志）"""
        try:
            # 1. 初始化 Flink 状态
            ttl_config = (
                StateTtlConfig
                .new_builder(TtlTime.minutes(STATE_TTL_MINUTES))
                .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .cleanup_incrementally(10, True)
                .build()
            )

            count_desc = ValueStateDescriptor("event_count", Types.INT())
            count_desc.enable_time_to_live(ttl_config)
            self.event_count_state = runtime_context.get_state(count_desc)

            action_desc = MapStateDescriptor("action_values", Types.STRING(), Types.DOUBLE())
            action_desc.enable_time_to_live(ttl_config)
            self.action_values_state = runtime_context.get_map_state(action_desc)

            # 2. 尝试连接并认证 Redis
            print(f"🔍 [DEBUG] 正在尝试连接 Redis: {REDIS_CONFIG['host']}:{REDIS_CONFIG['port']}, db={REDIS_CONFIG['db']}")
            self.redis_client = redis_lib.Redis(**REDIS_CONFIG)
            
            try:
                # 关键：直接使用构造函数里的 password 参数，而不是手动 AUTH
                ping_resp = self.redis_client.ping()
                if ping_resp:
                    print(f"✅ [INFO] Redis 连接成功！Ping 响应: {ping_resp}")
                    # 测试写入一条数据，确认能写入
                    test_key = "test:flink:connection"
                    self.redis_client.setex(test_key, 60, "connection_ok")
                    print(f"✅ [INFO] Redis 测试写入成功，key: {test_key}")
                else:
                    raise Exception("Ping 响应异常")
            except Exception as auth_e:
                self._redis_init_failed = True
                print(f"❌ [ERROR] Redis 认证/连接失败: {str(auth_e)}")
                print(f"🔍 [DEBUG] 请检查: 1. IP/端口是否正确；2. 密码是否为 'magna123'；3. 网络是否连通")
                self.redis_client = None  # 认证失败则禁用 Redis

            print(f"✅ [INFO] State 初始化完成, TTL = {STATE_TTL_MINUTES} 分钟")
        except Exception as e:
            print(f"❌ [ERROR] State 初始化失败: {e}")
            import traceback
            traceback.print_exc()
            raise e

    def process_element(self, value: str, ctx):
        """处理事件（确保写入）"""
        try:
            # 1. 解析数据
            data = json.loads(value)
            user_id = str(data["user_id"])
            action = str(data["action"])
            event_value = float(data["value"])

            # 2. 更新 Flink 状态
            current_count = self.event_count_state.value() or 0
            new_count = current_count + 1
            self.event_count_state.update(new_count)

            current_action_value = self.action_values_state.get(action) or 0.0
            new_action_value = current_action_value + event_value
            self.action_values_state.put(action, new_action_value)

            # 3. 遍历 MapState
            action_summary = {}
            for key in self.action_values_state.keys():
                action_summary[key] = round(self.action_values_state.get(key), 2)

            # 4. 写入 Redis（加强调试）
            if self.redis_client is not None:
                try:
                    redis_key = f"state:{user_id}"
                    redis_value = json.dumps({
                        "user_id": user_id,
                        "event_count": new_count,
                        "action_values": action_summary,
                        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    }, ensure_ascii=False)
                    
                    # 写入 Redis
                    self.redis_client.setex(redis_key, STATE_TTL_MINUTES * 60, redis_value)
                    print(f"💾 [DEBUG] 成功写入 Redis: key={redis_key}, value={redis_value[:50]}...")
                except Exception as redis_e:
                    print(f"⚠️ [WARN] Redis 写入失败: {str(redis_e)}, key={redis_key}")
            else:
                if not self._redis_init_failed:
                    print(f"⚠️ [WARN] Redis 客户端未初始化，跳过写入: user_id={user_id}")

            # 5. 打印日志
            self._processed_count += 1
            if self._processed_count % 20 == 0 or new_count == 1:
                state_tag = "🆕 NEW" if new_count == 1 else "🔄 UPDATE"
                print(
                    f"\n📊 [INFO] ┌─── Keyed State [{state_tag}] ────────────────────"
                    f"\n   │ User: {user_id}"
                    f"\n   │ 累计事件数: {new_count}"
                    f"\n   │ 当前 Action: {action} = {new_action_value}"
                    f"\n   │ 所有 Action: {action_summary}"
                    f"\n   └───────────────────────────────────────────────────"
                )

            # 6. 输出结果
            yield json.dumps({
                "user_id": user_id,
                "event_count": new_count,
                "latest_action": action,
                "latest_value": float(event_value),
            }, ensure_ascii=False)

        except Exception as e:
            print(f"⚠️ [WARN] 处理失败: {e}, 原始数据: {value[:100]}...")
            import traceback
            traceback.print_exc()
            yield json.dumps({"error": str(e), "raw_data": value[:100]})


def run_task3():
    """运行任务"""
    print("\n" + "=" * 60)
    print("🚀 [INFO] Task 3: Keyed State + TTL + 大状态治理")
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
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task3")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # 3. 数据流
    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "kafka_source")
    result_stream = (
        raw_stream
        .key_by(lambda x: json.loads(x)["user_id"])
        .process(StatefulUserProcessor(), output_type=Types.STRING())
    )
    result_stream.print().name("state_results")

    # 4. 执行
    print("📤 [INFO] 提交 Flink Job...")
    env.execute("Task3_KeyedState_TTL_Final")


if __name__ == "__main__":
    current_dir = os.path.dirname(os.path.abspath(__file__))
    if current_dir not in sys.path:
        sys.path.insert(0, current_dir)
    run_task3()