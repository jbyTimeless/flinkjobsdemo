# -*- coding: utf-8 -*-
import os
import sys
import json
from datetime import datetime

# 适配 flink run 打包的路径处理
if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    __package__ = "pyflink_demo"

# 核心依赖导入
from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.datastream.functions import ProcessWindowFunction

# ==================== 内联配置（替代 config.py，避免打包依赖） ====================
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",
    "topic": "events",
    "group_id": "pyflink_demo_group",
}
WATERMARK_DELAY_SECONDS = 120
WINDOW_SIZE_MINUTES = 1

# ==================== 核心逻辑（保持不变） ====================
class StringTimestampAssigner(TimestampAssigner):
    """直接从 JSON 字符串里提取时间戳，不转对象"""
    def extract_timestamp(self, value, record_timestamp):
        try:
            obj = json.loads(value)
            return int(obj["event_time"])
        except:
            return int(datetime.now().timestamp() * 1000)

class SimpleWindowAgg(ProcessWindowFunction):
    """窗口聚合：输入是字符串，输出也是字符串"""
    def process(self, key, context, elements):
        action = key
        events = list(elements)
        
        pv = 0
        user_ids = set()
        total_value = 0.0

        for json_str in events:
            try:
                obj = json.loads(json_str)
                pv += 1
                user_ids.add(obj["user_id"])
                total_value += float(obj["value"])
            except:
                continue

        uv = len(user_ids)
        avg_value = round(total_value / pv, 2) if pv > 0 else 0.0

        window = context.window()
        win_start = datetime.fromtimestamp(window.start / 1000).strftime("%H:%M:%S")
        win_end = datetime.fromtimestamp(window.end / 1000).strftime("%H:%M:%S")

        # 日志输出到 Docker TaskManager 日志
        print(f"\n📊 [窗口触发] [{win_start}~{win_end}] Action: {action} | PV={pv} | UV={uv} | Avg={avg_value}")

        result = json.dumps({
            "window_start": win_start,
            "window_end": win_end,
            "action": action,
            "pv": pv,
            "uv": uv,
            "avg_value": avg_value
        }, ensure_ascii=False)
        
        yield result

# ==================== 主程序（适配定制镜像集群） ====================
def run_task1():
    # 1. 创建执行环境（无需远程配置，集群自动管理）
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # 2. 基础配置（复用你的原有逻辑）
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(2)  # 并行度（也可在 flink run 中用 -p 覆盖）
    env.set_buffer_timeout(0)

    # 3. Kafka Source（镜像内置 Jar 包，无需 add_jars）
    from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
    from pyflink.common.serialization import SimpleStringSchema

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_CONFIG["bootstrap_servers"])
        .set_topics(KAFKA_CONFIG["topic"])
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task1_custom_image")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # 4. 数据流处理（逻辑不变）
    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "kafka_source")
    
    watermarked_stream = raw_stream.assign_timestamps_and_watermarks(
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_DELAY_SECONDS))
        .with_timestamp_assigner(StringTimestampAssigner())
    )

    windowed_stream = (
        watermarked_stream
        .key_by(lambda x: json.loads(x)["action"])
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_SIZE_MINUTES)))
        .process(SimpleWindowAgg(), output_type=Types.STRING())
    )

    # 5. 打印结果
    windowed_stream.print("📊 [最终结果]").name("final_result_print")

    # 6. 执行任务
    env.execute("Task1_Custom_Flink_Image_Version")

if __name__ == "__main__":
    run_task1()