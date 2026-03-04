# -*- coding: utf-8 -*-
# author bryan.jia
"""
任务 2: Exactly-once + 幂等写入

Flink 特性演示:
  ✅ Checkpoint —— 分布式快照，是 Flink 实现容错的基础
  ✅ Kafka Source Exactly-once —— 结合 Checkpoint 记录 Offset，保证不漏读、不重读
  ✅ Upsert 幂等写入 —— 以 (window_start, action) 为唯一键写入 MongoDB，解决“重放”导致的数据重复问题
"""
import os
import sys
import json
from datetime import datetime

# ==================== 路径适配（zip 包运行时兼容） ====================
if __name__ == "__main__":
    # 把当前目录加入 sys.path，确保能直接导入 config.py
    current_dir = os.path.dirname(os.path.abspath(__file__))
    if current_dir not in sys.path:
        sys.path.insert(0, current_dir)

# ==================== 直接导入 config（不再用相对导入） ====================
from config import (
    KAFKA_CONFIG, MONGO_URI, MONGO_CONFIG,
    WATERMARK_DELAY_SECONDS, WINDOW_SIZE_MINUTES, CHECKPOINT_INTERVAL_MS,
)

# ==================== Flink 核心依赖 ====================
from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaOffsetsInitializer,
)
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import Row
import pymongo

# ==================== Timestamp Assigner ====================
class EventTimestampAssigner(TimestampAssigner):
    """从事件的 event_time 字段提取时间戳（毫秒级）"""
    def extract_timestamp(self, value, record_timestamp):
        try:
            return value["event_time"]
        except:
            return int(datetime.now().timestamp() * 1000)

# ==================== 窗口聚合 + 幂等写入 ====================
class ExactlyOnceWindowFunction(ProcessWindowFunction):
    """
    窗口聚合 + 幂等写入 MongoDB
    关键点: 使用 update_one + upsert=True 实现幂等
    """
    def process(self, key, context, elements):
        action = key
        events = list(elements)
        pv = len(events)
        user_ids = set()
        total_value = 0.0

        for event in events:
            try:
                user_ids.add(event["user_id"])
                total_value += event["value"]
            except:
                continue

        uv = len(user_ids)
        avg_value = round(total_value / pv, 2) if pv > 0 else 0.0

        window = context.window()
        win_start_str = datetime.fromtimestamp(window.start / 1000).strftime("%Y-%m-%d %H:%M:%S")
        win_end_str = datetime.fromtimestamp(window.end / 1000).strftime("%Y-%m-%d %H:%M:%S")

        # ---- 幂等写入 MongoDB ----
        try:
            client = pymongo.MongoClient(MONGO_URI)
            coll = client[MONGO_CONFIG["db"]][MONGO_CONFIG["exactly_once_collection"]]

            # Upsert: 以 (window_start, action) 为唯一键
            filter_doc = {"window_start": win_start_str, "action": action}
            update_doc = {
                "$set": {
                    "window_start": win_start_str,
                    "window_end": win_end_str,
                    "action": action,
                    "pv": pv,
                    "uv": uv,
                    "avg_value": avg_value,
                    "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }
            }
            result = coll.update_one(filter_doc, update_doc, upsert=True)

            op_type = "INSERT" if result.upserted_id else "UPDATE"
            print(
                f"\n💾 ┌─── Exactly-once 幂等写入 ────────────────────────"
                f"\n   │ 操作: {op_type}"
                f"\n   │ 窗口: [{win_start_str} ~ {win_end_str})"
                f"\n   │ Action: {action}"
                f"\n   │ PV: {pv}  |  UV: {uv}  |  avg(value): {avg_value}"
                f"\n   │ 💡 Upsert 保证: 相同 (window_start, action) 不会重复"
                f"\n   └───────────────────────────────────────────────────"
            )
            client.close()
        except Exception as e:
            print(f"❌ MongoDB 写入失败: {e}")

        yield Row(
            window_start=win_start_str,
            window_end=win_end_str,
            action=action,
            pv=pv, uv=uv, avg_value=avg_value,
        )

# ==================== 主程序 ====================
def run_task2():
    print("\n" + "=" * 60)
    print("🚀 Task 2: Exactly-once + 幂等写入")
    print("=" * 60)

    # ---- 创建执行环境 ----
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)

    # ---- Checkpoint 配置 (核心) ----
    checkpoint_cfg = env.get_checkpoint_config()
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
    
    # Exactly-once 模式
    from pyflink.datastream import CheckpointingMode
    checkpoint_cfg.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    
    # Checkpoint 存储路径
    checkpoint_cfg.set_checkpoint_storage_dir("file:///tmp/flink-checkpoints/task2")
    
    # 取消作业时保留 Checkpoint
    from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup
    checkpoint_cfg.enable_externalized_checkpoints(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )
    
    # 最小间隔
    checkpoint_cfg.set_min_pause_between_checkpoints(5000)

    print("✅ Checkpoint 配置完成:")
    print(f"   - 间隔: {CHECKPOINT_INTERVAL_MS}ms")
    print(f"   - 模式: EXACTLY_ONCE")
    print(f"   - 存储: file:///tmp/flink-checkpoints/task2")
    print(f"   - 外部化: RETAIN_ON_CANCELLATION\n")

    # ---- Kafka Source ----
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_CONFIG["bootstrap_servers"])
        .set_topics(KAFKA_CONFIG["topic"])
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task2")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # ---- 数据流处理 ----
    raw_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "kafka_source",
    )

    # 解析 JSON（修复类型问题：用 ROW 替代 MAP，避免类型不匹配）
    parsed_stream = (
        raw_stream
        .map(lambda x: json.loads(x))
        .filter(lambda x: x is not None)
        .map(
            lambda x: Row(
                event_id=x["event_id"],
                user_id=x["user_id"],
                event_time=int(x["event_time"]),
                action=x["action"],
                value=float(x["value"]),
            ),
            output_type=Types.ROW_NAMED(
                ["event_id", "user_id", "event_time", "action", "value"],
                [Types.STRING(), Types.STRING(), Types.LONG(), Types.STRING(), Types.DOUBLE()],
            ),
        )
    )

    # 分配 Watermark
    watermarked = parsed_stream.assign_timestamps_and_watermarks(
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_DELAY_SECONDS))
        .with_timestamp_assigner(EventTimestampAssigner())
    )

    # 窗口聚合 + 幂等写入
    result_stream = (
        watermarked
        .key_by(lambda x: x.action)  # 修复：Row 类型用 .action 访问
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_SIZE_MINUTES)))
        .process(
            ExactlyOnceWindowFunction(),
            output_type=Types.ROW_NAMED(
                ["window_start", "window_end", "action", "pv", "uv", "avg_value"],
                [Types.STRING(), Types.STRING(), Types.STRING(),
                 Types.INT(), Types.INT(), Types.DOUBLE()],
            ),
        )
    )

    result_stream.print().name("exactly_once_results")

    # ---- 执行 ----
    print("📤 提交 Flink Job...")
    env.execute("Task2_Exactly_Once_Demo")

if __name__ == "__main__":
    run_task2()