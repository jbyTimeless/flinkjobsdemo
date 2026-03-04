# -*- coding: utf-8 -*-
# author bryan.jia
from .basejob import BaseFlinkJob

class Kafka2RedisFlinkJob(BaseFlinkJob):
    """
    中间层抽象：Kafka 写入 Redis 通用框架
    负责注入依赖的 redis 与 kafka 驱动组件
    """
    def __init__(self, kafka_config, redis_config, *args, **kwargs):
        jars_path = kwargs.get("jars_path", "/root/bryan/flink_jars/")
        deps = kwargs.get("dependencies", [
            f"file://{jars_path}flink-connector-kafka-1.17.2.jar",
            f"file://{jars_path}kafka-clients-3.4.0.jar",
            f"file://{jars_path}flink-connector-redis_2.11-1.1.5.jar" 
        ])
        kwargs["dependencies"] = deps
        super().__init__(*args, **kwargs)
        self.kafka_config = kafka_config
        self.redis_config = redis_config
