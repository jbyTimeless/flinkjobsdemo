# -*- coding: utf-8 -*-
# author bryan.jia
"""
PyFlink 高级特性 Demo —— 基础 Job 类
沿用 pyflinkjob 三层架构，支持 Table API 与 DataStream API
"""
import time
import pymongo
import redis

from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

from .config import (
    FLINK_KAFKA_DEPS, MONGO_URI, MONGO_CONFIG,
    REDIS_CONFIG, CHECKPOINT_INTERVAL_MS,
)


class DemoBaseJob:
    """
    Demo 基础 Job 类
    - 支持 StreamExecutionEnvironment（DataStream API）
    - 支持 StreamTableEnvironment（Table API + SQL）
    - 内置 Checkpoint / MongoDB / Redis 工具方法
    """

    def __init__(self, job_name="pyflink_demo", dependencies=None, use_datastream=False):
        self.job_name = job_name
        self.dependencies = dependencies or FLINK_KAFKA_DEPS
        self.use_datastream = use_datastream

        if use_datastream:
            self.env = StreamExecutionEnvironment.get_execution_environment()
            self.env.set_parallelism(1)
            self.t_env = StreamTableEnvironment.create(self.env)
        else:
            env_settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
            self.t_env = TableEnvironment.create(env_settings)

        # 配置 JAR 依赖
        if self.dependencies:
            self.t_env.get_config().set("pipeline.jars", ";".join(self.dependencies))

        self.t_env.get_config().set("parallelism.default", "1")

    # -------------------- Checkpoint 配置 --------------------

    def enable_checkpoint(self, interval_ms=None, mode="EXACTLY_ONCE"):
        """启用 Checkpoint"""
        interval = interval_ms or CHECKPOINT_INTERVAL_MS
        cfg = self.t_env.get_config()
        cfg.set("execution.checkpointing.interval", f"{interval}ms")
        cfg.set("execution.checkpointing.mode", mode)
        cfg.set("state.backend", "hashmap")
        cfg.set("state.checkpoints.dir", "file:///tmp/flink-checkpoints")
        cfg.set("execution.checkpointing.min-pause", "5000ms")
        cfg.set("execution.checkpointing.externalized-checkpoint-retention",
                "RETAIN_ON_CANCELLATION")
        print(f"✅ Checkpoint 已启用: interval={interval}ms, mode={mode}")

    # -------------------- MongoDB 工具 --------------------

    @staticmethod
    def get_mongo_client():
        """获取 MongoDB 客户端"""
        return pymongo.MongoClient(MONGO_URI)

    @staticmethod
    def get_mongo_db():
        """获取 MongoDB 数据库"""
        client = pymongo.MongoClient(MONGO_URI)
        return client[MONGO_CONFIG["db"]]

    @staticmethod
    def get_mongo_collection(collection_name):
        """获取 MongoDB Collection"""
        client = pymongo.MongoClient(MONGO_URI)
        return client[MONGO_CONFIG["db"]][collection_name]

    # -------------------- Redis 工具 --------------------

    @staticmethod
    def get_redis_client():
        """获取 Redis 客户端"""
        return redis.Redis(**REDIS_CONFIG)

    # -------------------- 生命周期 --------------------

    def run_sql(self, sql):
        """执行 Flink SQL"""
        return self.t_env.execute_sql(sql)

    def register_source(self):
        """注册数据源（子类实现）"""
        raise NotImplementedError

    def register_sink(self):
        """注册数据汇（子类实现）"""
        raise NotImplementedError

    def process(self):
        """业务处理逻辑（子类实现）"""
        raise NotImplementedError

    def run(self):
        """统一作业管线"""
        print(f"\n{'='*60}")
        print(f"🚀 启动 PyFlink Demo: {self.job_name}")
        print(f"{'='*60}\n")
        self.register_source()
        self.register_sink()
        self.process()
        self.keep_running()

    def keep_running(self):
        """保持流处理任务在后台持续运行"""
        print("\nℹ️  程序持续运行中，按 Ctrl+C 停止...\n")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n⚠️ 用户终止程序")
        except Exception as e:
            print(f"\n❌ 运行出错：{str(e)}")
            import traceback
            traceback.print_exc()
            raise
