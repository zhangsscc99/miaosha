# 第 20 章原始结果

`bash run.sh` 写出来的 JSON，每个文件里的 `rounds` 数组是一轮一个对象。`pass` 不适用这一章：有些组的结论是「必须出错」，比如不 fencing 的那组必须超卖。

| 文件 | 场景 | 关键字段 |
| --- | --- | --- |
| `pause-plain.json` | TTL 100 ms，不 fencing | `success` / `stock` / `oversell` / `maxOverlap` |
| `pause-fenced.json` | TTL 100 ms，fencing | `staleRejected` |
| `pause-longttl.json` | TTL 5 s | 对照：`maxOverlap` 应为 1 |
| `unlock-naive.json` | `DEL` 不校验 | `unlockDeletedOtherLock` / `cEnteredWhileBHeld` |
| `unlock-compare.json` | Lua 比较 token | `unlockRefused` |
| `watchdog.json` | 续期 + 停 600 ms | `healthyRenewOk` / `stalledRenewFail` / `oldWriteRejected` |
| `tp-lua.json` | Lua 原子扣减 | `qps` / `p99us` |
| `tp-lua-item.json` | Lua，1000 个商品 key | |
| `tp-per-item.json` | 每商品一把锁，8 线程 | |
| `tp-per-item-t32.json` | 每商品一把锁，32 线程 | |
| `tp-global.json` | 一把全局锁，8 线程 | `retries` |
| `tp-global-t32.json` | 一把全局锁，32 线程 | 应当更慢、`retries` 更大 |
| `tp-pubsub.json` | 全局锁 + `BLPOP` 等待 | `blocked` |
| `quorum-all.json` | 3 节点都在 | `nodesUp=3` / `acquireOkOf20` |
| `quorum-one-down.json` | 杀 1 个节点 | `nodesUp=2`，仍应 20/20 |
| `quorum-majority-down.json` | 冻结 2 个节点 | `failOf5=5` / `totalMs` |

延迟都是直方图桶的上界。`p99us` 是 4096 表示「不超过 4096 微秒」，不是精确值。
