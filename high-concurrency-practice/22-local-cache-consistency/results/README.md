# 第 22 章原始数据

`bash run.sh` 跑 3 轮，每轮的每个用例写一行 JSON。文件名对应用例，`all.jsonl` 是全部行的合集（66 行 = 22 行 × 3 轮）。

| 文件 | 内容 |
| --- | --- |
| `all.jsonl` | 全部用例的合集，权威数据 |
| `hotread.jsonl` | 热读：Redis `GET` / 进程内命中 / 进程内命中 + TTL |
| `clock.jsonl` | `System.nanoTime()` 在 1/2/4/8 线程下的单次成本 |
| `staleness.jsonl` | TTL / 轮询 / 广播三种失效方式的脏读与观测延迟 |
| `race.jsonl` | 读老值写回，三种写法各留下多少次 |
| `lostmsg.jsonl` | 订阅断开期间发生更新，重连后的恢复时间 |
| `storm.jsonl` | 一次失效的回源次数和未命中读延迟 |
| `oversell.jsonl` | 本地库存快照 vs Redis Lua |
| `mem.jsonl` | 5 万条 1 KB 值的进程内/Redis 内存 |
| `fanout.jsonl` | 一次 `PUBLISH` 扇出到 8 个订阅者的吞吐 |
| `cost-model.json` | `scripts/cost_model.py` 的输出：输入、假设、三档 QPS 的分片和月费 |
| `env.txt` | 每轮的机器、负载、Java、Redis 版本，跑实验时 load 5~8 |

## 字段

公共字段：`lab`（用例名），其余按用例不同。

| 用例 | 关键字段 |
| --- | --- |
| `hotread` | `impl`、`threads`、`ops`、`qps`、`ns_per_op_p50/p99/max`（每 2 ms 一批的批均值）、`redis_cmds`、`redis_cpu_s`、`proc_cpu_ns_per_op`（整进程 CPU / 次数） |
| `clock` | `threads`、`ns_per_call` |
| `staleness` | `mode`（pubsub/ttl/poll）、`reads`、`stale_reads`、`stale_pct`、`loads_per_update`、`obs_p50_ms/obs_p99_ms`（发布到第一次读出新版本）、`updates`、`final_lag`（结束时各实例落后几版） |
| `race` | `mode`（unconditional/put-if-newer/tombstone）、`trials`、`stale_left`、`empty_left`、`fresh_left` |
| `lostmsg` | `mode`、`version_before_break`、`version_after_updates`、`recovered`（1/0）、`recovery_ms`（-1 表示等满 `waited_ms` 仍未恢复） |
| `storm` | `mode`（raw/singleflight/swr）、`loads_per_update`、`miss_p50_us/miss_p99_us`、`stale_pct` |
| `oversell` | `local_snapshot_sold`、`local_snapshot_redis_stock`、`local_snapshot_oversold`、`lua_sold`、`lua_rejected` |
| `mem` | `entries`、`local_bytes_per_entry`、`redis_bytes_per_key_sample`、`redis_used_memory` |
| `fanout` | `subs`、`messages`、`publish_per_s`、`delivered_per_s`、`redis_cpu_s` |

## 引用时注意

- 这是 8 核 Apple M3，跑实验时 load 5~8（桌面程序占着 3~5 个核）。绝对 QPS 只会偏保守，**只用同一轮里的比例**。
- `storm` 的 `stale_pct` 三轮是 0.477%、0.361%、8.273%（第三轮订阅线程被调度器挤开），中位数 0.477%；引用时用「0.4%~0.9%」，不要用单轮。
- `staleness` 的 `obs_p50_ms` 三轮里 TTL 组是 33、69、111 ms，因为 TTL 到期时刻和写者的 100 ms 周期没有对齐；只引用「约 70~110 ms」这个量级。
- `hotread` 的 `local-hit` 是 8 线程合计的紧循环，不是接口 QPS；`proc_cpu_ns_per_op` 才是能拿去做容量规划的数。
- `mem` 的值里有中文商品名，`String` 是 UTF-16，所以本地每条 2,239 字节偏高；纯 ASCII 的值会低一些，但对象头和 `HashMap` 节点的开销不变。
- 所有「多实例」都是同一进程里的多个缓存对象 + 多条订阅连接，没有跨机器 RTT。
