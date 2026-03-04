# -*- coding: utf-8 -*-
# author bryan.jia
"""
PyFlink 高级特性 Demo —— MongoDB 初始化脚本
创建数据库 & Collections，插入维表数据
"""
import pymongo
from datetime import datetime

from config import MONGO_URI, MONGO_CONFIG


def init_dim_action_config(db):
    """
    初始化 dim_action_config 维表
    存储 action 维度的配置信息: category, weight, description
    """
    coll = db[MONGO_CONFIG["dim_collection"]]

    # 清空旧数据
    coll.delete_many({})

    dim_data = [
        {
            "action_name": "click",
            "category": "interaction",
            "weight": 1.0,
            "description": "用户点击事件",
            "update_time": datetime.now(),
        },
        {
            "action_name": "browse",
            "category": "interaction",
            "weight": 0.5,
            "description": "用户浏览事件",
            "update_time": datetime.now(),
        },
        {
            "action_name": "search",
            "category": "interaction",
            "weight": 0.8,
            "description": "用户搜索事件",
            "update_time": datetime.now(),
        },
        {
            "action_name": "order",
            "category": "transaction",
            "weight": 5.0,
            "description": "用户下单事件",
            "update_time": datetime.now(),
        },
        {
            "action_name": "pay",
            "category": "transaction",
            "weight": 10.0,
            "description": "用户支付事件",
            "update_time": datetime.now(),
        },
        {
            "action_name": "share",
            "category": "social",
            "weight": 2.0,
            "description": "用户分享事件",
            "update_time": datetime.now(),
        },
    ]

    result = coll.insert_many(dim_data)
    print(f"✅ dim_action_config 维表已初始化, 插入 {len(result.inserted_ids)} 条记录")

    # 创建索引
    coll.create_index("action_name", unique=True)
    print("   ✅ 已创建 action_name 唯一索引")


def init_result_collections(db):
    """初始化结果 Collections（清空旧数据）"""

    collections = [
        MONGO_CONFIG["result_collection"],       # event_results
        MONGO_CONFIG["exactly_once_collection"],  # exactly_once_results
        MONGO_CONFIG["enriched_collection"],      # enriched_events
    ]

    for coll_name in collections:
        db[coll_name].delete_many({})
        print(f"✅ {coll_name} 已清空")

    # 为 exactly_once_results 创建唯一索引 (幂等写入用)
    db[MONGO_CONFIG["exactly_once_collection"]].create_index(
        [("window_start", pymongo.ASCENDING), ("action", pymongo.ASCENDING)],
        unique=True,
    )
    print("   ✅ exactly_once_results 已创建 (window_start, action) 唯一索引")


def clear_redis_cache():
    """清除 Redis 中 Demo 相关的缓存"""
    try:
        import redis
        from config import REDIS_CONFIG
        r = redis.Redis(**REDIS_CONFIG)

        # 清除维表缓存
        keys = r.keys("dim:*")
        if keys:
            r.delete(*keys)
            print(f"✅ Redis 缓存已清除 ({len(keys)} 个 key)")
        else:
            print("✅ Redis 无需清除 (未发现 demo 缓存)")

        # 清除状态缓存
        keys = r.keys("state:*")
        if keys:
            r.delete(*keys)
            print(f"   ✅ 清除 state 缓存 ({len(keys)} 个 key)")

    except Exception as e:
        print(f"⚠️ Redis 清除失败 (可忽略): {e}")


def main():
    print("\n" + "=" * 60)
    print("🔧 PyFlink Demo —— MongoDB & Redis 初始化")
    print("=" * 60 + "\n")

    client = pymongo.MongoClient(MONGO_URI)
    db = client[MONGO_CONFIG["db"]]

    # 1. 初始化维表
    init_dim_action_config(db)

    # 2. 初始化结果 Collections
    init_result_collections(db)

    # 3. 清除 Redis 缓存
    clear_redis_cache()

    # 4. 验证
    print(f"\n📋 数据库 [{MONGO_CONFIG['db']}] 中的 Collections:")
    for name in db.list_collection_names():
        count = db[name].count_documents({})
        print(f"   - {name}: {count} 条记录")

    client.close()
    print("\n✅ 初始化完成!\n")


if __name__ == "__main__":
    main()
