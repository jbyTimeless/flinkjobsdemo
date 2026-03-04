# -*- coding: utf-8 -*-
import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

KAFKA_BOOTSTRAP_SERVERS = "172.16.1.66:9092"
KAFKA_TOPIC = "user_behavior_topic"

# 模拟数据配置
USER_IDS = [f"user_{i}" for i in range(100, 200)]  # 100个模拟用户
BEHAVIOR_TYPES = ["browse", "click", "order", "pay"]  # 行为类型
PRODUCT_IDS = [f"product_{i}" for i in range(1000, 1100)]  # 100个模拟商品

def create_producer():
    """创建Kafka生产者"""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
        api_version=(3, 5, 1)  # 适配你的Kafka 3.5.1版本
    )
    return producer

def generate_user_behavior():
    """生成单条模拟用户行为数据"""
    return {
        "user_id": random.choice(USER_IDS),
        "behavior_type": random.choice(BEHAVIOR_TYPES),
        "product_id": random.choice(PRODUCT_IDS),
        "behavior_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "device": random.choice(["mobile", "pc", "pad"]),  # 额外字段，用于演示过滤
        "ip": f"192.168.{random.randint(1, 255)}.{random.randint(1, 255)}"
    }

if __name__ == "__main__":
    producer = create_producer()
    print(f"开始向Kafka Topic {KAFKA_TOPIC} 写入用户行为数据（按Ctrl+C停止）...")
    try:
        count = 0
        while True:
            # 生成1条用户行为数据
            behavior_data = generate_user_behavior()
            # 发送到Kafka
            producer.send(
                topic=KAFKA_TOPIC,
                value=behavior_data
            )
            count += 1
            if count % 10 == 0:
                print(f"已写入{count}条数据，最新数据：{behavior_data}")
            # 每0.5秒发送1条，模拟实时数据流
            time.sleep(0.5)
    except KeyboardInterrupt:
        print(f"\n停止写入，总计写入{count}条数据")
    finally:
        producer.close()