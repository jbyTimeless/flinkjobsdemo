# -*- coding: utf-8 -*-
from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col
from pyflink.table.types import DataTypes
import os
import time

# 核心配置（改回宿主机IP，本地能访问）
KAFKA_CONFIG = {
    "bootstrap_servers": "172.16.1.66:9092",  
    "topic": "user_behavior_topic",
    "group_id": "pyflink_kafka_consumer"
}
MYSQL_CONFIG = {
    "host": "172.16.1.66",  
    "port": 3306,
    "user": "root",
    "password": "magna123",
    "db": "flink_kafka_demo",
    "table": "user_behavior_stats"
}
BATCH_SIZE = 1
JARS_PATH = "/root/bryan/flink_jars/"
DEPENDENCIES = [
    f"file://{JARS_PATH}flink-connector-kafka-1.17.2.jar",
    f"file://{JARS_PATH}kafka-clients-3.4.0.jar",
    f"file://{JARS_PATH}flink-connector-jdbc-3.1.2-1.17.jar",
    f"file://{JARS_PATH}mysql-connector-j-8.2.0.jar"
]

def create_flink_env():
    """创建Flink环境"""
    env_settings = EnvironmentSettings.new_instance() \
        .in_streaming_mode() \
        .build()
    t_env = TableEnvironment.create(env_settings)
    jar_dependencies = ";".join(DEPENDENCIES)
    t_env.get_config().set("pipeline.jars", jar_dependencies)
    t_env.get_config().set("execution.checkpointing.interval", "5s")
    t_env.get_config().set("parallelism.default", "1")  
    return t_env

def register_kafka_source(t_env):
    """注册Kafka源表"""
    kafka_source_ddl = f"""
        CREATE TABLE user_behavior_kafka (
            user_id STRING,
            behavior_type STRING,
            product_id STRING,
            behavior_time STRING,
            device STRING,
            ip STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{KAFKA_CONFIG["topic"]}',
            'properties.bootstrap.servers' = '{KAFKA_CONFIG["bootstrap_servers"]}',
            'properties.group.id' = '{KAFKA_CONFIG["group_id"]}',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """
    t_env.execute_sql(kafka_source_ddl)
    print("✅ Kafka源表注册成功")

def register_mysql_sink(t_env):
    """注册MySQL汇表"""
    mysql_url = f"jdbc:mysql://{MYSQL_CONFIG['host']}:{MYSQL_CONFIG['port']}/{MYSQL_CONFIG['db']}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
    mysql_sink_ddl = f"""
        CREATE TABLE user_behavior_mysql (
            user_id STRING NOT NULL,
            behavior_type STRING NOT NULL,
            product_id STRING NOT NULL,
            behavior_time TIMESTAMP NOT NULL
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{mysql_url}',
            'table-name' = '{MYSQL_CONFIG["table"]}',
            'username' = '{MYSQL_CONFIG["user"]}',
            'password' = '{MYSQL_CONFIG["password"]}',
            'driver' = 'com.mysql.cj.jdbc.Driver',
            'sink.buffer-flush.max-rows' = '{BATCH_SIZE}',
            'sink.buffer-flush.interval' = '1s',
            'sink.max-retries' = '3'
        )
    """
    t_env.execute_sql(mysql_sink_ddl)
    print("✅ MySQL汇表注册成功")

def process_and_write_data(t_env):
    """核心修改：移除阻塞的print操作，直接提交写入任务"""
    # 1. 读取Kafka数据（无阻塞）
    kafka_table = t_env.from_path("user_behavior_kafka")
    
    # 2. 数据转换（只保留核心逻辑）
    processed_table = kafka_table.select(
        col("user_id"),
        col("behavior_type"),
        col("product_id"),
        col("behavior_time").cast(DataTypes.TIMESTAMP(3)).alias("behavior_time")
    )
    
    # 3. 提交写入任务（异步执行，不阻塞）
    print("📤 提交数据写入任务到Flink...")
    insert_result = processed_table.execute_insert("user_behavior_mysql")
    print("✅ 数据写入任务提交成功！")
    print("ℹ️  程序将持续运行，实时消费Kafka并写入MySQL（按Ctrl+C停止）")
    
    while True:
        time.sleep(1)

if __name__ == "__main__":
    try:
        # 1. 创建环境（核心：设置并行度，避免卡住）
        t_env = create_flink_env()
        
        # 2. 注册表（无卡顿）
        register_kafka_source(t_env)
        register_mysql_sink(t_env)
        
        # 3. 处理数据（移除阻塞操作）
        process_and_write_data(t_env)
        
    except KeyboardInterrupt:
        print("\n⚠️ 用户终止程序，停止数据写入")
    except Exception as e:
        print(f"\n❌ 执行出错：{str(e)}")
        import traceback
        traceback.print_exc()
        raise