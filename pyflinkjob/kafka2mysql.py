# -*- coding: utf-8 -*-
# author bryan.jia
from .basejob import BaseFlinkJob

class Kafka2MysqlFlinkJob(BaseFlinkJob):
    """
    中间层抽象：Kafka 写入 MySQL 通用框架
    负责注入依赖的 mysql 与 kafka 驱动组件
    """
    def __init__(self, kafka_config, mysql_config, batch_size=1, *args, **kwargs):
        jars_path = kwargs.get("jars_path", "/root/bryan/flink_jars/")
        deps = kwargs.get("dependencies", [
            f"file://{jars_path}flink-connector-kafka-1.17.2.jar",
            f"file://{jars_path}kafka-clients-3.4.0.jar",
            f"file://{jars_path}flink-connector-jdbc-3.1.2-1.17.jar",
            f"file://{jars_path}mysql-connector-j-8.2.0.jar"
        ])
        kwargs["dependencies"] = deps
        super().__init__(*args, **kwargs)
        self.kafka_config = kafka_config
        self.mysql_config = mysql_config
        self.batch_size = batch_size
