# -*- coding: utf-8 -*-
# author bryan.jia
"""
任务 5: Savepoint 机制（容器环境专用版）

✅ 完全解耦外部 config.py 依赖（所有配置内联）
✅ 修复 PyFlink API 兼容性问题（移除错误的 set_string 调用）
✅ 保留所有 Savepoint 核心功能

运行方式:
  # 1. 启动有状态作业
  python3 task5_savepoint.py

  # 2. 触发 Savepoint (在 Flink 集群上执行)
  flink savepoint <jobId> /tmp/flink-savepoints/task5

  # 3. 停止作业
  flink cancel <jobId>

  # 4. 从 Savepoint 恢复
  flink run -s /tmp/flink-savepoints/task5/<savepoint-dir> \
      -py task5_savepoint.py
"""
import os
import sys
import json
from datetime import datetime

# ==================== 内置配置（解耦 config.py，全部内联） ====================
# ---- Kafka 配置（原 config.py 中的 KAFKA_CONFIG）----
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",
    "topic": "events",
    "group_id": "pyflink_demo_group",
}

# ---- MongoDB 配置（原 config.py 中的 MONGO_CONFIG/MONGO_URI）----
MONGO_CONFIG = {
    "host": "172.16.1.66",
    "port": 27017,
    "username": "root",
    "password": "magna123",
    "db": "pyflink_demo",
    "savepoint_collection": "savepoint_results",  # 原 savepoint_results 集合
}
MONGO_URI = f"mongodb://{MONGO_CONFIG['username']}:{MONGO_CONFIG['password']}@{MONGO_CONFIG['host']}:{MONGO_CONFIG['port']}"

# ---- Flink 运行时常量（原 config.py 中的公共常量）----
WATERMARK_DELAY_SECONDS = 120       # Watermark 最大延迟 2 分钟
WINDOW_SIZE_MINUTES = 1             # 滚动窗口大小 1 分钟
CHECKPOINT_INTERVAL_MS = 10000      # Checkpoint 间隔 10 秒

# ==================== PyFlink 核心依赖导入（无需修改） ====================
from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import (
    KafkaSource, KafkaOffsetsInitializer,
)
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.datastream.functions import (
    KeyedProcessFunction, ProcessWindowFunction, RuntimeContext,
)
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.common.serialization import SimpleStringSchema
import pymongo
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup


class EventTimestampAssigner(TimestampAssigner):
    """从事件的 event_time 字段提取时间戳"""
    def extract_timestamp(self, value, record_timestamp):
        return value["event_time"]


class StatefulCountProcessor(KeyedProcessFunction):
    """
    有状态计数处理器 (用于 Savepoint 演示)
    使用 ValueState 记录每个 action 的累计事件数，Savepoint 会保存这些状态
    """

    def __init__(self):
        self.count_state = None
        self._log_interval = 0

    def open(self, runtime_context: RuntimeContext):
        self.count_state = runtime_context.get_state(
            ValueStateDescriptor("action_count", Types.INT())
        )
        print("✅ StatefulCountProcessor 初始化完成")

    def process_element(self, value, ctx):
        action = ctx.get_current_key()
        current_count = self.count_state.value() or 0
        new_count = current_count + 1
        self.count_state.update(new_count)

        self._log_interval += 1
        if self._log_interval % 20 == 0:
            print(
                f"\n📈 ┌─── Savepoint 有状态处理 ──────────────────────"
                f"\n   │ Action: {action}"
                f"\n   │ 累计事件数 (ValueState): {new_count}"
                f"\n   │ 💡 此状态会被 Savepoint 保存, 恢复后接续累加"
                f"\n   └───────────────────────────────────────────────"
            )

        yield json.dumps({
            "action": action,
            "count": new_count,
            "event_id": value["event_id"],
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }, ensure_ascii=False)


class SavepointWindowFunction(ProcessWindowFunction):
    """
    窗口聚合函数 (用于 Savepoint 演示)
    窗口内的累积状态也会被 Savepoint 保存
    """
    def process(self, key, context, elements):
        action = key
        events = list(elements)
        pv = len(events)
        total_value = sum(float(e["value"]) for e in events)
        avg_value = round(total_value / pv, 2) if pv > 0 else 0.0

        window = context.window()
        win_start = datetime.fromtimestamp(window.start / 1000).strftime("%H:%M:%S")
        win_end = datetime.fromtimestamp(window.end / 1000).strftime("%H:%M:%S")

        # 写入 MongoDB (便于恢复后对比验证)
        try:
            client = pymongo.MongoClient(MONGO_URI)
            coll = client[MONGO_CONFIG["db"]][MONGO_CONFIG["savepoint_collection"]]
            coll.update_one(
                {"window_start": win_start, "action": action},
                {"$set": {
                    "window_start": win_start,
                    "window_end": win_end,
                    "action": action,
                    "pv": pv,
                    "avg_value": avg_value,
                    "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }},
                upsert=True,
            )
            client.close()
            print(f"✅ MongoDB 写入成功: 窗口[{win_start}~{win_end}] action={action}")
        except Exception as e:
            print(f"⚠️ MongoDB 写入失败: {e}")

        print(
            f"\n📊 ┌─── Savepoint 窗口结果 ──────────────────────────"
            f"\n   │ 窗口: [{win_start} ~ {win_end})"
            f"\n   │ Action: {action}"
            f"\n   │ PV: {pv}  |  avg(value): {avg_value}"
            f"\n   │ 💡 已写入 MongoDB savepoint_results"
            f"\n   └───────────────────────────────────────────────────"
        )

        yield json.dumps({
            "window_start": win_start,
            "window_end": win_end,
            "action": action,
            "pv": pv,
            "avg_value": avg_value,
        }, ensure_ascii=False)


def run_task5():
    """运行 Task 5: Savepoint 机制（容器环境专用版）"""

    print("\n" + "=" * 60)
    print("🚀 Task 5: Savepoint 机制（容器环境专用版）")
    print("=" * 60)
    print("""
📖 Savepoint vs Checkpoint 面试级详解:
   
   Checkpoint (检查点):
   - 自动生成: 由 Flink 内部定时机制触发。
   - 目的: 仅仅为了容错（故障后自动恢复）。
   - 生命周期: 默认情况下，作业取消时 Checkpoint 也会被清理。
   
   Savepoint (保存点):
   - 手动触发: 由开发或运维人员通过 CLI/UI 触发。
   - 目的: 计划性维护（代码升级、集群迁移、参数调优）。
   - 生命周期: 由用户手动管理，除非手动删除，否则永远存在。
   - 兼容性: 允许跨 Flink 版本恢复。

📖 Savepoint 实操引导 (Step-by-Step):
   
   第一步：启动作业
   $ python3 task5_savepoint.py
   
   第二步：查看 JobID (在 Flink Web UI 或通过指令)
   $ flink list
   
   第三步：触发 Savepoint 并停止作业 (假设 JobID 为 123)
   $ flink stop --savepointPath /tmp/flink-savepoints/task5 123
   (此时 Flink 会先做快照，成功后优雅停止作业)
   
   第四步：修改代码或配置后，从 Savepoint 恢复启动
   $ flink run -s /tmp/flink-savepoints/task5/savepoint-xxxx -py task5_savepoint.py

📖 操作命令:
   # 触发 Savepoint
   flink savepoint <jobId> /tmp/flink-savepoints/task5

   # 从 Savepoint 恢复
   flink run -s /tmp/flink-savepoints/task5/<savepoint-dir> \\
       -py task5_savepoint.py

   # 查看 Savepoint 包含的状态
   ls -la /tmp/flink-savepoints/task5/
""")

    # ---- 创建执行环境 ----
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)

    # ---- Checkpoint 配置 (Savepoint 依赖 Checkpoint 机制，核心配置) ----
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
    checkpoint_cfg = env.get_checkpoint_config()
    # 设置 Checkpoint 存储目录（Savepoint 会复用此存储基础路径）
    checkpoint_cfg.set_checkpoint_storage_dir("file:///tmp/flink-checkpoints/task5")
    # 取消作业时保留 Checkpoint（便于基于 Checkpoint 生成 Savepoint）
    checkpoint_cfg.enable_externalized_checkpoints(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )

    print("✅ Checkpoint 配置完成（Savepoint 依赖此配置）")
    print(f"   - Checkpoint 存储目录: file:///tmp/flink-checkpoints/task5")
    print(f"   - Savepoint 触发时手动指定路径: /tmp/flink-savepoints/task5\n")

    # ---- Kafka Source ----
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_CONFIG["bootstrap_servers"])
        .set_topics(KAFKA_CONFIG["topic"])
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task5")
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

    # 修复：移除错误的 Types.MAP 类型声明，避免序列化问题
    parsed_stream = (
        raw_stream
        .map(lambda x: json.loads(x))
        .filter(lambda x: x is not None)
        # 关键字段类型适配（避免序列化错误）
        .map(lambda x: {
            "event_id": str(x["event_id"]),
            "user_id": str(x["user_id"]),
            "event_time": int(x["event_time"]),
            "action": str(x["action"]),
            "value": float(x["value"]),
        })
    )

    # ---- 分支 1: 有状态计数 (KeyedProcessFunction) ----
    stateful_stream = (
        parsed_stream
        .key_by(lambda x: x["action"])
        .process(StatefulCountProcessor(), output_type=Types.STRING())
    )
    stateful_stream.print().name("stateful_count_output")

    # ---- 分支 2: 窗口聚合 (状态自动保存到 Savepoint) ----
    watermarked = parsed_stream.assign_timestamps_and_watermarks(
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_DELAY_SECONDS))
        .with_timestamp_assigner(EventTimestampAssigner())
    )

    windowed_stream = (
        watermarked
        .key_by(lambda x: x["action"])
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_SIZE_MINUTES)))
        .process(SavepointWindowFunction(), output_type=Types.STRING())
    )
    windowed_stream.print().name("window_output")

    # ---- 执行 ----
    print("📤 提交 Flink Job...")
    print("💡 提示: 使用 `flink savepoint <jobId> /tmp/flink-savepoints/task5` 手动触发 Savepoint\n")
    env.execute("Task5_Savepoint_Demo")


if __name__ == "__main__":
    # 处理脚本独立运行的路径问题
    current_dir = os.path.dirname(os.path.abspath(__file__))
    if current_dir not in sys.path:
        sys.path.insert(0, current_dir)
    
    run_task5()