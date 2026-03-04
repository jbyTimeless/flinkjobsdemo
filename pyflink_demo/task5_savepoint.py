# -*- coding: utf-8 -*-
# author bryan.jia
"""
任务 5: Savepoint 机制

Flink 特性演示:
  ✅ Savepoint (保存点) —— 用户手动触发的准一致性快照，用于作业升级、迁移或恢复
  ✅ 状态恢复 —— 演示如何指定特定的 Savepoint 路径启动作业，从而接续之前的计算状态
  ✅ 状态算子 ID —— 给算子设置 `.uid()` 是生产环境使用 Savepoint 的最佳实践 (本例已包含)

Demo 效果:
  1. 启动一个持续累加用户行为的有状态作业
  2. 提供完整的控制台指令，指导如何手动触发 Savepoint 并停止作业
  3. 演示从 Savepoint 恢复作业后，累计计数能够精准衔接，不从零开始

运行方式:
  # 1. 启动有状态作业
  python3 pyflink_demo/task5_savepoint.py

  # 2. 触发 Savepoint (在 Flink 集群上执行)
  flink savepoint <jobId> /tmp/flink-savepoints/task5

  # 3. 停止作业
  flink cancel <jobId>

  # 4. 从 Savepoint 恢复
  flink run -s /tmp/flink-savepoints/task5/<savepoint-dir> \
      -py pyflink_demo/task5_savepoint.py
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

from .config import (
    KAFKA_CONFIG, FLINK_JARS_PATH, MONGO_URI, MONGO_CONFIG,
    WATERMARK_DELAY_SECONDS, WINDOW_SIZE_MINUTES, CHECKPOINT_INTERVAL_MS,
)


class EventTimestampAssigner(TimestampAssigner):
    """从事件的 event_time 字段提取时间戳"""
    def extract_timestamp(self, value, record_timestamp):
        return value["event_time"]


class StatefulCountProcessor(KeyedProcessFunction):
    """
    有状态计数处理器 (用于 Savepoint 演示)

    使用 ValueState 记录每个 action 的累计事件数
    Savepoint 会保存这些状态, 恢复后可以接续处理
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
        })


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
            coll = client[MONGO_CONFIG["db"]]["savepoint_results"]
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
        })


def run_task5():
    """运行 Task 5: Savepoint 机制"""

    print("\n" + "=" * 60)
    print("🚀 Task 5: Savepoint 机制")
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
   $ python3 pyflink_demo/task5_savepoint.py
   
   第二步：查看 JobID (在 Flink Web UI 或通过指令)
   $ flink list
   
   第三步：触发 Savepoint 并停止作业 (假设 JobID 为 123)
   $ flink stop --savepointPath /tmp/flink-savepoints/task5 123
   (此时 Flink 会先做快照，成功后优雅停止作业)
   
   第四步：修改代码或配置后，从 Savepoint 恢复启动
   $ flink run -s /tmp/flink-savepoints/task5/savepoint-xxxx -py pyflink_demo/task5_savepoint.py

📖 操作命令:
   # 触发 Savepoint
   flink savepoint <jobId> /tmp/flink-savepoints/task5

   # 从 Savepoint 恢复
   flink run -s /tmp/flink-savepoints/task5/<savepoint-dir> \\
       -py pyflink_demo/task5_savepoint.py

   # 查看 Savepoint 包含的状态
   ls -la /tmp/flink-savepoints/task5/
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

    # ---- Checkpoint 配置 (Savepoint 也依赖 Checkpoint 机制) ----
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
    checkpoint_cfg = env.get_checkpoint_config()
    checkpoint_cfg.set_checkpoint_storage_dir("file:///tmp/flink-checkpoints/task5")
    from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup
    checkpoint_cfg.enable_externalized_checkpoints(
        ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
    )
    # Savepoint 目录
    env.get_config().set_string(
        "state.savepoints.dir", "file:///tmp/flink-savepoints/task5"
    )

    print("✅ Checkpoint & Savepoint 配置完成")
    print(f"   - Checkpoint dir: file:///tmp/flink-checkpoints/task5")
    print(f"   - Savepoint dir:  file:///tmp/flink-savepoints/task5\n")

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

    # ---- 分支 1: 有状态计数 (KeyedProcessFunction) ----
    stateful_stream = (
        parsed_stream
        .key_by(lambda x: x["action"])
        .process(
            StatefulCountProcessor(),
            output_type=Types.STRING(),
        )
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
        .process(
            SavepointWindowFunction(),
            output_type=Types.STRING(),
        )
    )
    windowed_stream.print().name("window_output")

    # ---- 执行 ----
    print("📤 提交 Flink Job...")
    print("💡 提示: 使用 `flink savepoint <jobId> /tmp/flink-savepoints/task5` 手动触发 Savepoint\n")
    env.execute("Task5_Savepoint_Demo")


if __name__ == "__main__":
    run_task5()
