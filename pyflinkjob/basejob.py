# -*- coding: utf-8 -*-
# author bryan.jia
from pyflink.table import EnvironmentSettings, TableEnvironment
import time

class BaseFlinkJob:
    """
    最底层的 Flink 作业基类
    封装了环境初始化、基本 sql 执行与挂起运行的基础能力
    """
    def __init__(self, jars_path="/root/bryan/flink_jars/", dependencies=None):
        self.jars_path = jars_path
        self.dependencies = dependencies or []
        self.t_env = self._create_env()

    def _create_env(self):
        """初始化创建 Flink TableEnvironment 对象"""
        env_settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
        t_env = TableEnvironment.create(env_settings)
        if self.dependencies:
            t_env.get_config().set("pipeline.jars", ";".join(self.dependencies))
        t_env.get_config().set("execution.checkpointing.interval", "5s")
        t_env.get_config().set("parallelism.default", "1")
        return t_env

    def run_sql(self, sql):
        """执行 Flink SQL"""
        return self.t_env.execute_sql(sql)

    def register_source(self):
        """注册数据源（需子类实现）"""
        raise NotImplementedError

    def register_sink(self):
        """注册数据汇（需子类实现）"""
        raise NotImplementedError

    def process(self):
        """业务处理逻辑（需子类实现）"""
        raise NotImplementedError

    def run(self):
        """统一作业管线"""
        self.register_source()
        self.register_sink()
        self.process()
        self.keep_running()

    def keep_running(self):
        """保持流处理任务在后台持续运行"""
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
