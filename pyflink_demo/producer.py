# -*- coding: utf-8 -*-
# author bryan.jia
"""
PyFlink 高级特性 Demo —— Kafka 数据生产者
发送到 topic: events
字段: event_id, user_id, event_time(ms), action, value

故意制造乱序与迟到:
  - 30% 概率: event_time 回拨 0~120 秒 (乱序但在 Watermark 范围内)
  - 10% 概率: event_time 回拨 120~300 秒 (超过 allowed lateness, 成为迟到数据)
"""
import json
import time
import random
import uuid
import argparse
from datetime import datetime
from kafka import KafkaProducer

from config import KAFKA_CONFIG, ACTIONS, USER_ID_RANGE


def create_producer():
    """创建 Kafka 生产者"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_CONFIG["bootstrap_servers"],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        api_version=(3, 5, 1),
    )


def generate_event():
    """
    生成一条模拟事件数据，有概率制造乱序/迟到
    """
    now_ms = int(time.time() * 1000)

    # 决定延迟类型
    rand = random.random()
    if rand < 0.10:
        # 10% 概率: 超过 allowed lateness (120~300 秒)
        delay_ms = random.randint(120_000, 300_000)
        event_time_ms = now_ms - delay_ms
        delay_tag = "🔴 VERY_LATE"
    elif rand < 0.40:
        # 30% 概率: 乱序但在 Watermark 范围内 (0~120 秒)
        delay_ms = random.randint(0, 120_000)
        event_time_ms = now_ms - delay_ms
        delay_tag = "🟡 OUT_OF_ORDER"
    else:
        # 60% 概率: 正常数据
        event_time_ms = now_ms
        delay_tag = "🟢 ON_TIME"

    event = {
        "event_id": str(uuid.uuid4())[:8],
        "user_id": f"user_{random.randint(*USER_ID_RANGE)}",
        "event_time": event_time_ms,
        "action": random.choice(ACTIONS),
        "value": round(random.uniform(1.0, 100.0), 2),
    }
    return event, delay_tag


def main():
    parser = argparse.ArgumentParser(description="PyFlink Demo Kafka Producer")
    parser.add_argument("--rate", type=float, default=0.3,
                        help="每条消息间隔秒数 (默认 0.3)")
    parser.add_argument("--count", type=int, default=0,
                        help="发送总条数, 0=无限 (默认 0)")
    args = parser.parse_args()

    producer = create_producer()
    topic = KAFKA_CONFIG["topic"]
    print(f"🚀 开始向 Kafka topic [{topic}] 发送事件数据...")
    print(f"   发送速率: 每 {args.rate}s 一条 | 乱序30% / 迟到10%")
    print(f"   按 Ctrl+C 停止\n")

    sent = 0
    try:
        while True:
            event, delay_tag = generate_event()
            producer.send(topic=topic, value=event)
            sent += 1

            # 格式化 event_time 用于展示
            et = datetime.fromtimestamp(event["event_time"] / 1000)
            now = datetime.now()
            diff = (now - et).total_seconds()

            if sent % 5 == 0 or "LATE" in delay_tag:
                print(
                    f"[{sent:>5}] {delay_tag}  "
                    f"action={event['action']:<8} "
                    f"user={event['user_id']:<10} "
                    f"event_time={et.strftime('%H:%M:%S')} "
                    f"(延迟 {diff:.0f}s) "
                    f"value={event['value']}"
                )

            if args.count > 0 and sent >= args.count:
                print(f"\n✅ 已发送 {sent} 条，达到上限")
                break

            time.sleep(args.rate)
    except KeyboardInterrupt:
        print(f"\n⚠️ 用户终止，共发送 {sent} 条")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
