# -*- coding: utf-8 -*-
# author bryan.jia
import os
import sys              

# When running the module directly (python3 userjob.py) the working
# directory is the package folder itself. Python will therefore look for
# a package named "pyflinkjob" inside that folder and fail.  To make the
# script self-contained we ensure the parent directory is on sys.path
# before doing any imports that reference the package name, and we
# explicitly set __package__ so relative imports work.
if __name__ == "__main__":
    parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if parent_dir not in sys.path:
        sys.path.insert(0, parent_dir)
    # allow relative imports to work when executed as a script
    __package__ = "pyflinkjob"

from pyflink.table.expressions import col
from pyflink.table.types import DataTypes
from .kafka2mysql import Kafka2MysqlFlinkJob

class UserKafka2MysqlFlinkJob(Kafka2MysqlFlinkJob):
    """
    最终业务层：专门处理 user_behavior_topic 写入 MySQL 业务
    """
    def register_source(self):
        ddl = f"""
            CREATE TABLE user_behavior_kafka (
                user_id STRING,
                behavior_type STRING,
                product_id STRING,
                behavior_time STRING,
                device STRING,
                ip STRING
            ) WITH (
                'connector' = 'kafka',
                'topic' = '{self.kafka_config["topic"]}',
                'properties.bootstrap.servers' = '{self.kafka_config["bootstrap_servers"]}',
                'properties.group.id' = '{self.kafka_config["group_id"]}',
                'scan.startup.mode' = 'earliest-offset',
                'format' = 'json',
                'json.fail-on-missing-field' = 'false',
                'json.ignore-parse-errors' = 'true'
            )
        """
        self.run_sql(ddl)
        print("✅ Kafka 源表注册成功")

    def register_sink(self):
        url = f"jdbc:mysql://{self.mysql_config['host']}:{self.mysql_config['port']}/{self.mysql_config['db']}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
        ddl = f"""
            CREATE TABLE user_behavior_stats (
                user_id STRING NOT NULL,
                behavior_type STRING NOT NULL,
                product_id STRING NOT NULL,
                behavior_time TIMESTAMP NOT NULL
            ) WITH (
                'connector' = 'jdbc',
                'url' = '{url}',
                'table-name' = '{self.mysql_config["table"]}',
                'username' = '{self.mysql_config["user"]}',
                'password' = '{self.mysql_config["password"]}',
                'driver' = 'com.mysql.cj.jdbc.Driver',
                'sink.buffer-flush.max-rows' = '{self.batch_size}',
                'sink.buffer-flush.interval' = '1s',
                'sink.max-retries' = '3'
            )
        """
        self.run_sql(ddl)
        print("✅ MySQL 汇表注册成功")

    def process(self):
        table = self.t_env.from_path("user_behavior_kafka")
        processed = table.select(
            col("user_id"),
            col("behavior_type"),
            col("product_id"),
            col("behavior_time").cast(DataTypes.TIMESTAMP(3)).alias("behavior_time")
        )
        print("📤 提交数据写入任务到Flink...")

        # 处理





        processed.execute_insert("user_behavior_stats")
        print("✅ 数据写入任务提交成功！")

if __name__ == "__main__":
    KAFKA_CFG = {
        "bootstrap_servers": "172.16.1.66:9092",
        "topic": "user_behavior_topic",
        "group_id": "pyflink_kafka_consumer"
    }
    MYSQL_CFG = {
        "host": "172.16.1.66",
        "port": 3306,
        "user": "root",
        "password": "magna123",
        "db": "flink_kafka_demo",
        "table": "user_behavior_stats"
    }
    # 启动业务任务作业
    job = UserKafka2MysqlFlinkJob(kafka_config=KAFKA_CFG, mysql_config=MYSQL_CFG)
    job.run()
