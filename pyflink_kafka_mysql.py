# -*- coding: utf-8 -*-
import json
import pymysql
from kafka import KafkaConsumer
from pymysql.err import OperationalError
import time

# ========== 核心配置（和你原来的一致） ==========
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",
    "topic": "user_behavior_topic",
    "group_id": "python_kafka_consumer"
}
MYSQL_CONFIG = {
    "host": "172.16.1.66",
    "port": 3306,
    "user": "root",
    "password": "magna123",
    "db": "flink_kafka_demo",
    "table": "user_behavior_stats",
    "charset": "utf8mb4"
}
# 批量写入大小（和你原来的5条一致）
BATCH_SIZE = 5

# ========== MySQL连接工具 ==========
def get_mysql_conn():
    """创建MySQL连接（自动重连）"""
    while True:
        try:
            conn = pymysql.connect(
                host=MYSQL_CONFIG["host"],
                port=MYSQL_CONFIG["port"],
                user=MYSQL_CONFIG["user"],
                password=MYSQL_CONFIG["password"],
                db=MYSQL_CONFIG["db"],
                charset=MYSQL_CONFIG["charset"],
                autocommit=True  # 自动提交
            )
            return conn
        except OperationalError as e:
            print(f"MySQL连接失败，5秒后重试：{e}")
            time.sleep(5)

# ========== 数据处理+批量写入 ==========
def consume_kafka_to_mysql():
    # 1. 初始化Kafka消费者（从头消费）
    consumer = KafkaConsumer(
        KAFKA_CONFIG["topic"],
        bootstrap_servers=KAFKA_CONFIG["bootstrap_servers"],
        group_id=KAFKA_CONFIG["group_id"],
        auto_offset_reset="earliest",  # 从头消费
        value_deserializer=lambda m: m.decode('utf-8')  # 字符串反序列化
    )
    print(f"✅ 成功连接Kafka：{KAFKA_CONFIG['bootstrap_servers']}")

    # 2. 初始化MySQL连接+批量缓存
    conn = get_mysql_conn()
    cursor = conn.cursor()
    batch_data = []

    # 3. 消费Kafka数据
    try:
        print("🚀 开始消费Kafka数据（按Ctrl+C停止）...")
        for msg in consumer:
            # 解析JSON数据
            json_str = msg.value
            try:
                data = json.loads(json_str)
                # 过滤pad设备
                if data.get("device") == "pad":
                    continue
                # 提取核心字段（确保字符串类型）
                row = (
                    str(data.get("user_id", "")),
                    str(data.get("behavior_type", "")),
                    str(data.get("product_id", "")),
                    str(data.get("behavior_time", ""))
                )
                batch_data.append(row)
                print(f"📥 接收数据：{row}")

                # 批量写入MySQL（达到5条就写入）
                if len(batch_data) >= BATCH_SIZE:
                    insert_sql = f"""
                        INSERT INTO {MYSQL_CONFIG['table']} (user_id, behavior_type, product_id, behavior_time)
                        VALUES (%s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE create_time = CURRENT_TIMESTAMP
                    """
                    cursor.executemany(insert_sql, batch_data)
                    print(f"✅ 批量写入{len(batch_data)}条数据到MySQL")
                    batch_data.clear()  # 清空缓存

            except json.JSONDecodeError as e:
                print(f"❌ JSON解析失败：{e}，原始数据：{json_str}")
            except Exception as e:
                print(f"❌ 数据处理失败：{e}，原始数据：{json_str}")

    except KeyboardInterrupt:
        print("\n⚠️ 用户手动停止消费")
        # 处理剩余的批量数据
        if batch_data:
            insert_sql = f"""
                INSERT INTO {MYSQL_CONFIG['table']} (user_id, behavior_type, product_id, behavior_time)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE create_time = CURRENT_TIMESTAMP
            """
            cursor.executemany(insert_sql, batch_data)
            print(f"✅ 写入剩余{len(batch_data)}条数据到MySQL")
    finally:
        # 关闭连接
        cursor.close()
        conn.close()
        consumer.close()
        print("✅ 连接已关闭，消费结束")

# ========== 主函数 ==========
if __name__ == "__main__":
    # 先检查MySQL表是否存在（自动创建）
    conn = get_mysql_conn()
    cursor = conn.cursor()
    create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {MYSQL_CONFIG['table']} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            user_id VARCHAR(50) NOT NULL,
            behavior_type VARCHAR(20) NOT NULL,
            product_id VARCHAR(50) NOT NULL,
            behavior_time VARCHAR(50) NOT NULL,
            create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY uk_user_behavior (user_id, behavior_type, product_id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """
    cursor.execute(create_table_sql)
    conn.commit()
    cursor.close()
    conn.close()
    print("✅ MySQL表检查/创建完成")

    # 开始消费
    consume_kafka_to_mysql()