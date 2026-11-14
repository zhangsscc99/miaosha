#!/usr/bin/env python3
"""第 20 章成本模型：锁放在热路径上，和只锁胜出者，差多少台 Redis。

单价沿用仓库里其它章节的口径：Redis 社区版 1GB 标准版 151.2 元/月（按量 0.21 元/小时）。
本机实测吞吐（8 条连接，3 轮中位数）：
  Lua 原子扣减            47,310 QPS / 个 Redis 进程
  每商品一把锁（1000 把） 13,415 QPS
  一把全局锁               3,822 QPS（单 key，加机器也不会变快）
"""

LUA_QPS = 47_310
SHARDED_LOCK_QPS = 13_415
GLOBAL_LOCK_QPS = 3_822
PRICE_PER_REDIS_MONTH = 151.2

TIERS = [("10 万点击/秒", 100_000), ("100 万点击/秒", 1_000_000), ("1000 万点击/秒", 10_000_000)]


def ceildiv(a, b):
    return -(-a // b)


def main():
    print(f"{'档位':<16}{'Lua 分片':>10}{'分片锁':>10}{'全局锁':>12}"
          f"{'Lua 月费':>12}{'分片锁月费':>12}{'每月多花':>12}")
    print("（全局锁一列是「按 3,822 除出来的分片数」，实际上一个 key 只能在一个分片，物理上限就是 3,822 QPS）")
    for name, qps in TIERS:
        lua = ceildiv(qps, LUA_QPS)
        shard = ceildiv(qps, SHARDED_LOCK_QPS)
        glob = ceildiv(qps, GLOBAL_LOCK_QPS)
        print(f"{name:<16}{lua:>10}{shard:>10}{glob:>12}"
              f"{lua * PRICE_PER_REDIS_MONTH:>12,.0f}{shard * PRICE_PER_REDIS_MONTH:>12,.0f}"
              f"{(shard - lua) * PRICE_PER_REDIS_MONTH:>12,.0f}")

    print()
    print("只锁胜出者（库存 5000）：")
    for name, qps in TIERS:
        # 胜出者数量固定 5000，锁路径 5000 / 3822 ≈ 1.3 秒；Lua 5000 / 47310 ≈ 0.11 秒
        lock_s = 5000 / GLOBAL_LOCK_QPS
        lua_s = 5000 / LUA_QPS
        print(f"  {name:<16} 5000 单串行耗时：锁 {lock_s:.2f}s，Lua {lua_s:.2f}s，"
              f"多 {lock_s - lua_s:.2f}s；Redis 都是 1 个分片")

    print()
    print("一次临界区的 Redis 命令数：")
    print("  Lua 原子扣减      1 条 EVAL")
    print("  锁（SET NX + GET + DECR + SADD + 释放 Lua） 5 条")
    print("  锁的 p99（8 线程，同一把锁）32.8 ms，Lua 1.0 ms，32 倍")


if __name__ == "__main__":
    main()
