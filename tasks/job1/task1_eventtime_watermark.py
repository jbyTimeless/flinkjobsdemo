# -*- coding: utf-8 -*-
# author bryan.jia
import os
import sys
import json
from datetime import datetime

# 适配 flink run 打包的路径处理
if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    __package__ = "job1"

# 核心依赖导入
from pyflink.common import Types, WatermarkStrategy, Duration
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.window import TumblingEventTimeWindows, Time
from pyflink.datastream.functions import ProcessWindowFunction

# ==================== 内联配置 ====================
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",
    "topic": "events",
    "group_id": "pyflink_demo_group",
}
WATERMARK_DELAY_SECONDS = 5  # 5秒延迟
WINDOW_SIZE_MINUTES = 0.17   # 10秒窗口

# ==================== 修复时间戳解析（匹配毫秒级时间戳） ====================
class StringTimestampAssigner(TimestampAssigner):
    """解析Kafka里的毫秒级event_time（如1772517991694）"""
    def extract_timestamp(self, value, record_timestamp):
        try:
            obj = json.loads(value)
            # 校验核心字段（匹配Kafka实际字段：event_time(毫秒)、action、user_id、value）
            if not all(k in obj for k in ["event_time", "action", "user_id", "value"]):
                print(f"⚠️ 数据字段缺失：{value} | 缺少必要字段")
                return int(datetime.now().timestamp() * 1000)
            
            # 直接用Kafka里的毫秒级时间戳（无需时区转换，本身就是UTC时间戳）
            event_time_ms = int(obj["event_time"])
            print(f"✅ 解析时间戳成功：{event_time_ms} → {datetime.fromtimestamp(event_time_ms/1000).strftime('%H:%M:%S')}")
            return event_time_ms
        except Exception as e:
            print(f"❌ 时间戳解析失败：{value} | 错误：{str(e)}")
            return int(datetime.now().timestamp() * 1000)

# ==================== 修复窗口聚合（匹配user_id字段） ====================
class SimpleWindowAgg(ProcessWindowFunction):
    """窗口聚合：使用Kafka实际的user_id字段"""
    def process(self, key, context, elements):
        action = key
        events = list(elements)
        print(f"🔍 当前窗口[{action}]收到 {len(events)} 条数据")  # 新增：打印窗口收到的数据量
        
        pv = 0
        user_ids = set()
        total_value = 0.0

        for json_str in events:
            try:
                obj = json.loads(json_str)
                # 校验字段（匹配Kafka的user_id）
                if not all(k in obj for k in ["user_id", "value"]):
                    print(f"⚠️ 聚合数据字段缺失：{json_str}")
                    continue
                
                pv += 1
                user_ids.add(obj["user_id"])  # 修复：取user_id字段
                total_value += float(obj["value"])
            except Exception as e:
                print(f"❌ 聚合解析失败：{json_str} | 错误：{str(e)}")
                continue

        uv = len(user_ids)
        avg_value = round(total_value / pv, 2) if pv > 0 else 0.0

        window = context.window()
        win_start = datetime.fromtimestamp(window.start / 1000).strftime("%H:%M:%S")
        win_end = datetime.fromtimestamp(window.end / 1000).strftime("%H:%M:%S")

        print(f"\n📊 [窗口触发] [{win_start}~{win_end}] 行为类型: {action} | PV={pv} | UV={uv} | 平均金额={avg_value}")

        result = json.dumps({
            "window_start": win_start,
            "window_end": win_end,
            "action": action,
            "pv": pv,
            "uv": uv,
            "avg_value": avg_value
        }, ensure_ascii=False)
        
        yield result

# ==================== 主程序 ====================
def run_task1():
    # 1. 创建执行环境
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # 2. 基础配置
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)
    env.set_buffer_timeout(100)
    env.get_config().set_auto_watermark_interval(1000)

    # 3. Kafka Source
    from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
    from pyflink.common.serialization import SimpleStringSchema

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_CONFIG["bootstrap_servers"])
        .set_topics(KAFKA_CONFIG["topic"])
        .set_group_id(KAFKA_CONFIG["group_id"] + "_task1_custom_image")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # 4. 数据流处理
    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "kafka_source")
    raw_stream.print("🟢 原始Kafka数据").name("print_raw_kafka_data")
    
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