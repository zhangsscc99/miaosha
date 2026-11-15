package com.geekq.lab.localcache;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * 一个够用的进程内缓存：值 + 版本号 + 可选 TTL + 可选「失效水位」。
 *
 * <p>刻意不引 Caffeine：这一章要量的是「本地缓存」这个层次本身——命中一次要多少纳秒、
 * 失效之后谁去回源、回源的人有几个——而不是某个库的 W-TinyLFU 淘汰策略。
 * 真实项目里换成 Caffeine 只是把这几个数字再往下压一点，语义（TTL、失效、并发回源）不变。
 */
public final class LocalCache {

    public static final class Entry {
        final String value;
        final long version;
        final long expireAtNanos;

        Entry(String value, long version, long expireAtNanos) {
            this.value = value;
            this.version = version;
            this.expireAtNanos = expireAtNanos;
        }
    }

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<String>> inflight = new ConcurrentHashMap<>();
    /** 失效水位：已经知道「至少到这一版」都作废了，比它旧的值不许再写回来。 */
    private final ConcurrentHashMap<String, Long> floor = new ConcurrentHashMap<>();
    private final long ttlMillis;

    public LocalCache(long ttlMillis) {
        this.ttlMillis = ttlMillis;
    }

    /** 每次都判 TTL。这个判断本身（读时钟）也要算进命中成本。 */
    public String get(String key) {
        Entry e = map.get(key);
        if (e == null) {
            return null;
        }
        if (ttlMillis > 0 && System.nanoTime() - e.expireAtNanos > 0) {
            map.remove(key, e);
            return null;
        }
        return e.value;
    }

    public long version(String key) {
        Entry e = map.get(key);
        return e == null ? -1 : e.version;
    }

    public void put(String key, String value, long version) {
        map.put(key, new Entry(value, version, System.nanoTime() + ttlMillis * 1_000_000L));
    }

    /** 失效，同时记下水位：比这一版旧的迟到写一律拒绝。 */
    public void invalidateUpTo(String key, long version) {
        floor.merge(key, version, Math::max);
        map.remove(key);
    }

    public void invalidate(String key) {
        map.remove(key);
    }

    /** 只有拿到更新（或同样新）的版本才覆盖，且不能低于失效水位。 */
    public boolean putIfNewer(String key, String value, long version) {
        Long f = floor.get(key);
        if (f != null && version < f) {
            return false;
        }
        for (;;) {
            Entry cur = map.get(key);
            if (cur != null && cur.version >= version) {
                return false;
            }
            Entry fresh = new Entry(value, version, System.nanoTime() + ttlMillis * 1_000_000L);
            if (cur == null) {
                if (map.putIfAbsent(key, fresh) == null) {
                    return true;
                }
            } else if (map.replace(key, cur, fresh)) {
                return true;
            }
        }
    }

    public int size() {
        return map.size();
    }

    /**
     * 回源。singleflight 打开时，同一个 key 上只有一个线程打 Redis，其余等它的结果。
     * 注意它是「每个进程内」的，跨进程不合并——这一点在 storm 那一节量。
     */
    public String getOrLoad(String key, Supplier<String> loader, boolean singleflight) {
        String hit = get(key);
        if (hit != null) {
            return hit;
        }
        if (!singleflight) {
            String v = loader.get();
            if (v != null) {
                put(key, v, parseVersion(v));
            }
            return v;
        }
        CompletableFuture<String> mine = new CompletableFuture<>();
        CompletableFuture<String> running = inflight.putIfAbsent(key, mine);
        if (running != null) {
            try {
                return running.get();
            } catch (Exception e) {
                return null;
            }
        }
        try {
            String v = loader.get();
            mine.complete(v);
            if (v != null) {
                put(key, v, parseVersion(v));
            }
            return v;
        } catch (Throwable t) {
            mine.completeExceptionally(t);
            throw t;
        } finally {
            inflight.remove(key, mine);
        }
    }

    /** 值的格式是「版本|正文」，这样本地缓存不用再问 Redis 版本号。 */
    public static long parseVersion(String value) {
        int i = value.indexOf('|');
        return Long.parseLong(i < 0 ? "0" : value.substring(0, i));
    }
}
