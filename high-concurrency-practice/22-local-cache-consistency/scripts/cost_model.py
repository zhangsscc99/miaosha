#!/usr/bin/env python3
"""第 22 章的成本模型：把本机实测的数字按除法放大到 10 万 / 100 万 / 1000 万点击 QPS。

所有输入都先读 results/all.jsonl（本机实测），只有下面 ASSUMPTIONS 里的几个「每台/每 Pod」
参数是假设，文档里也写了。跑法：

    python3 scripts/cost_model.py
"""

import json
import math
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "results" / "all.jsonl"
OUT = ROOT / "results" / "cost-model.json"

# ---- 价格：和前几章一致（4c8g 应用机 940 元/月，1GB Redis 分片 151.2 元/月）----
APP_CNY = 940.0
REDIS_CNY = 151.2

# ---- 假设（不是实测）----
POD_QPS = 5_000          # 一个 4c8g Pod 在带 HTTP/Tomcat 之后能稳住的接口 QPS
ITEMS_PER_POD = 50_000   # 每个 Pod 的本地缓存条目数
UPDATES_PER_SEC = 1_000  # 商品详情每秒的变更次数（大促里已经算很高）
HIT_RATIOS = (0.99, 1.0)


def load_rows():
    rows = []
    with RAW.open() as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def med(rows, lab, key, **match):
    vals = [r[key] for r in rows if r.get("lab") == lab and all(r.get(k) == v for k, v in match.items())
            and isinstance(r.get(key), (int, float))]
    return statistics.median(vals) if vals else None


def summarize(rows):
    s = {}
    s["redis_get_qps"] = med(rows, "hotread", "qps", impl="redis-get")
    s["redis_get_ns"] = med(rows, "hotread", "ns_per_op_p50", impl="redis-get")
    s["local_hit_qps"] = med(rows, "hotread", "qps", impl="local-hit")
    s["local_hit_ns"] = med(rows, "hotread", "ns_per_op_p50", impl="local-hit")
    s["local_hit_ttl_ns"] = med(rows, "hotread", "ns_per_op_p50", impl="local-hit-ttl")
    s["clock_ns_1"] = med(rows, "clock", "ns_per_call", threads=1)
    s["clock_ns_8"] = med(rows, "clock", "ns_per_call", threads=8)
    s["stale_pubsub"] = med(rows, "staleness", "stale_pct", mode="pubsub")
    s["stale_ttl"] = med(rows, "staleness", "stale_pct", mode="ttl")
    s["stale_poll"] = med(rows, "staleness", "stale_pct", mode="poll")
    s["obs_pubsub_p50"] = med(rows, "staleness", "obs_p50_ms", mode="pubsub")
    s["obs_pubsub_p99"] = med(rows, "staleness", "obs_p99_ms", mode="pubsub")
    s["obs_ttl_p50"] = med(rows, "staleness", "obs_p50_ms", mode="ttl")
    s["obs_poll_p50"] = med(rows, "staleness", "obs_p50_ms", mode="poll")
    s["race_unconditional"] = med(rows, "race", "stale_left", mode="unconditional")
    s["race_put_if_newer"] = med(rows, "race", "stale_left", mode="put-if-newer")
    s["race_tombstone"] = med(rows, "race", "stale_left", mode="tombstone")
    s["race_trials"] = med(rows, "race", "trials", mode="tombstone")
    s["lost_pubsub_recovered"] = med(rows, "lostmsg", "recovered", mode="pubsub")
    s["lost_ttl_recovery_ms"] = med(rows, "lostmsg", "recovery_ms", mode="pubsub+ttl")
    s["lost_poll_recovery_ms"] = med(rows, "lostmsg", "recovery_ms", mode="pubsub+poll")
    s["storm_raw_loads"] = med(rows, "storm", "loads_per_update", mode="raw")
    s["storm_sf_loads"] = med(rows, "storm", "loads_per_update", mode="singleflight")
    s["storm_swr_loads"] = med(rows, "storm", "loads_per_update", mode="swr")
    s["storm_raw_miss_p50"] = med(rows, "storm", "miss_p50_us", mode="raw")
    s["storm_raw_miss_p99"] = med(rows, "storm", "miss_p99_us", mode="raw")
    s["storm_sf_miss_p99"] = med(rows, "storm", "miss_p99_us", mode="singleflight")
    s["oversell_sold"] = med(rows, "oversell", "local_snapshot_sold")
    s["oversell_oversold"] = med(rows, "oversell", "local_snapshot_oversold")
    s["mem_local_bpe"] = med(rows, "mem", "local_bytes_per_entry")
    s["mem_redis_bpe"] = med(rows, "mem", "redis_bytes_per_key_sample")
    s["fanout_delivered_per_s"] = med(rows, "fanout", "delivered_per_s")
    s["fanout_publish_per_s"] = med(rows, "fanout", "publish_per_s")
    return s


def model(s):
    out = {"inputs": s, "assumptions": {
        "app_cny_per_4c8g": APP_CNY,
        "redis_cny_per_1gb": REDIS_CNY,
        "pod_qps": POD_QPS,
        "items_per_pod": ITEMS_PER_POD,
        "updates_per_sec": UPDATES_PER_SEC,
        "hit_ratios": list(HIT_RATIOS),
    }, "scale": []}

    redis_qps = s["redis_get_qps"]
    fanout_qps = s["fanout_delivered_per_s"]
    heap_mb = ITEMS_PER_POD * s["mem_local_bpe"] / 1e6

    for qps in (100_000, 1_000_000, 10_000_000):
        pods = math.ceil(qps / POD_QPS)
        shards_all = math.ceil(qps / redis_qps)
        row = {
            "qps": qps,
            "pods": pods,
            "redis_shards_if_every_request": shards_all,
            "redis_cny_if_every_request": round(shards_all * REDIS_CNY, 1),
            "fanout_msgs_per_s": UPDATES_PER_SEC * pods,
            "local_heap_mb_per_pod": round(heap_mb, 1),
            "variants": [],
        }
        for hit in HIT_RATIOS:
            shards = max(1, math.ceil(qps * (1 - hit) / redis_qps))
            cny = shards * REDIS_CNY
            row["variants"].append({
                "hit_ratio": hit,
                "redis_shards": shards,
                "redis_cny": round(cny, 1),
                "saved_cny": round(shards_all * REDIS_CNY - cny, 1),
                "saved_pct": round(100.0 * (shards_all - shards) / shards_all, 1),
            })
        row["fanout_shards_needed"] = max(1, math.ceil(row["fanout_msgs_per_s"] / fanout_qps))
        row["fanout_cny"] = round(row["fanout_shards_needed"] * REDIS_CNY, 1)
        out["scale"].append(row)
    return out


def main():
    rows = load_rows()
    if not rows:
        raise SystemExit("no results/all.jsonl, run bash run.sh first")
    s = summarize(rows)
    result = model(s)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps(result["inputs"], ensure_ascii=False, indent=2))
    print()
    print("| 点击 QPS | Pod | 每请求都 GET | 命中 99% | 命中 100% | 广播分片（元/月） | 净省（99%） | 净省（100%） |")
    print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in result["scale"]:
        v99, v100 = r["variants"]
        net99 = v99["saved_cny"] - r["fanout_cny"]
        net100 = v100["saved_cny"] - r["fanout_cny"]
        print(f"| {r['qps']:,} | {r['pods']} | {r['redis_shards_if_every_request']} 片 | "
              f"{v99['redis_shards']} 片 | {v100['redis_shards']} 片 | "
              f"{r['fanout_shards_needed']} 片 / {r['fanout_cny']:,.0f} | "
              f"{net99:,.0f} 元/月 | {net100:,.0f} 元/月 |")
    print()
    print(f"written: {OUT}")


if __name__ == "__main__":
    main()
