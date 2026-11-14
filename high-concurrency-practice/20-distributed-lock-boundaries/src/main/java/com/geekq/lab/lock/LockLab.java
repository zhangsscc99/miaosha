package com.geekq.lab.lock;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.params.SetParams;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * 第 20 章：分布式锁的边界。
 *
 * 全部是本机实测：一个 Jedis 客户端进程 + 一个/三个 Redis 进程。
 * 每个 mode 对应 README 里的一节，输出一行 JSON。
 */
public final class LockLab {

    static final String LOCK = "lock:stock";
    static final String FENCE = "fence:stock";
    static final String STOCK = "stock";
    static final String BOUGHT = "bought";
    static final String MAXFENCE = "maxfence";

    /** 只有 value 还是自己的 token 才删。 */
    static final String UNLOCK =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end";

    /** 续期：token 没变才 PEXPIRE。 */
    static final String RENEW =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end";

    /**
     * 带 fencing 的扣减：fence 比存储记住的最大值小，就是过期持有者的迟到写入。
     * 返回 1 扣减成功、0 售罄、2 重复、-1 被 fence 拒绝。
     */
    static final String FENCED_BUY =
            "local mf = tonumber(redis.call('GET', KEYS[3]) or '0')\n" +
            "if tonumber(ARGV[2]) < mf then return -1 end\n" +
            "redis.call('SET', KEYS[3], ARGV[2])\n" +
            "local s = tonumber(redis.call('GET', KEYS[1]) or '0')\n" +
            "if s <= 0 then return 0 end\n" +
            "if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return 2 end\n" +
            "redis.call('DECR', KEYS[1])\n" +
            "redis.call('SADD', KEYS[2], ARGV[1])\n" +
            "return 1";

    /** 第 1 章那种「一段 Lua 完成判断 + 扣减」，本章的吞吐基线。 */
    static final String BUY_LUA =
            "local s = tonumber(redis.call('GET', KEYS[1]) or '0')\n" +
            "if s <= 0 then return 0 end\n" +
            "if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return 2 end\n" +
            "redis.call('DECR', KEYS[1])\n" +
            "redis.call('SADD', KEYS[2], ARGV[1])\n" +
            "return 1";

    static JedisPool pool(int port) {
        JedisPoolConfig cfg = new JedisPoolConfig();
        cfg.setMaxTotal(256);
        cfg.setMaxIdle(256);
        cfg.setMinIdle(8);
        return new JedisPool(cfg, "127.0.0.1", port, 2000);
    }

    static boolean acquire(Jedis j, String key, String token, long ttlMs) {
        String r = j.set(key, token, SetParams.setParams().nx().px(ttlMs));
        return "OK".equals(r);
    }

    static boolean release(Jedis j, String key, String token) {
        Object r = j.eval(UNLOCK, Collections.singletonList(key), Collections.singletonList(token));
        return r instanceof Number && ((Number) r).longValue() == 1L;
    }

    static boolean acquireSpin(Jedis j, String key, String token, long ttlMs,
                               long deadlineNanos, AtomicInteger retries) {
        while (System.nanoTime() < deadlineNanos) {
            if (acquire(j, key, token, ttlMs)) return true;
            retries.incrementAndGet();
            LockSupport.parkNanos(50_000);
        }
        return false;
    }

    static void reset(Jedis j) {
        reset(j, 100);
    }

    static void reset(Jedis j, int stock) {
        j.flushDB();
        j.set(STOCK, Integer.toString(stock));
        j.set(MAXFENCE, "0");
    }

    static String jstr(String k, Object v) {
        if (v == null) return "\"" + k + "\":null";
        if (v instanceof Number || v instanceof Boolean) return "\"" + k + "\":" + v;
        return "\"" + k + "\":\"" + v + "\"";
    }

    // ------------------------------------------------------------------
    // A. 持锁的人停住：TTL 到期、锁被抢、临界区重叠
    // ------------------------------------------------------------------
    static void pause(int port, long ttlMs, boolean fenced, int rounds) throws Exception {
        JedisPool p = pool(port);
        StringBuilder roundsJson = new StringBuilder("[");
        for (int r = 0; r < rounds; r++) {
            try (Jedis j = p.getResource()) { reset(j, 5); }
            int threads = 12, attempts = 24;
            AtomicInteger success = new AtomicInteger(), stale = new AtomicInteger();
            AtomicInteger maxOverlap = new AtomicInteger(), cur = new AtomicInteger();
            AtomicInteger retries = new AtomicInteger(), acquireFail = new AtomicInteger();
            AtomicInteger pauses = new AtomicInteger();
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> ts = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                Thread th = new Thread(() -> {
                    try (Jedis j = p.getResource()) {
                        start.await();
                        for (int i = 0; i < attempts; i++) {
                            String token = "t" + tid + "-" + i;
                            boolean got = acquireSpin(j, LOCK, token, ttlMs,
                                    System.nanoTime() + 2_000_000_000L, retries);
                            if (!got) { acquireFail.incrementAndGet(); continue; }
                            long fence = fenced ? ((Number) j.incr(FENCE)).longValue() : 0L;
                            maxOverlap.accumulateAndGet(cur.incrementAndGet(), Math::max);
                            try {
                                if (fenced) {
                                    if (i % 5 == 0) { pauses.incrementAndGet(); Thread.sleep(200); }
                                    Object res = j.eval(FENCED_BUY,
                                            List.of(STOCK, BOUGHT, MAXFENCE),
                                            List.of("u" + tid + "-" + i, Long.toString(fence)));
                                    long v = ((Number) res).longValue();
                                    if (v == 1L) success.incrementAndGet();
                                    else if (v == -1L) stale.incrementAndGet();
                                } else {
                                    // 读和写之间被暂停：这就是 GC 停顿/网络卡顿下丢更新的形状
                                    String s = j.get(STOCK);
                                    if (i % 5 == 0) { pauses.incrementAndGet(); Thread.sleep(200); }
                                    if (s != null && Integer.parseInt(s) > 0) {
                                        j.decr(STOCK);
                                        j.sadd(BOUGHT, "u" + tid + "-" + i);
                                        success.incrementAndGet();
                                    }
                                }
                            } finally {
                                cur.decrementAndGet();
                                release(j, LOCK, token);
                            }
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                });
                ts.add(th);
                th.start();
            }
            long t0 = System.nanoTime();
            start.countDown();
            for (Thread th : ts) th.join();
            long ms = (System.nanoTime() - t0) / 1_000_000L;
            int finalStock;
            long bought;
            try (Jedis j = p.getResource()) {
                finalStock = Integer.parseInt(j.get(STOCK));
                bought = j.scard(BOUGHT);
            }
            roundsJson.append("{")
                    .append(jstr("success", success.get())).append(',')
                    .append(jstr("stock", finalStock)).append(',')
                    .append(jstr("bought", bought)).append(',')
                    .append(jstr("oversell", Math.max(0, success.get() - 5))).append(',')
                    .append(jstr("maxOverlap", maxOverlap.get())).append(',')
                    .append(jstr("staleRejected", stale.get())).append(',')
                    .append(jstr("retries", retries.get())).append(',')
                    .append(jstr("acquireFail", acquireFail.get())).append(',')
                    .append(jstr("pauses", pauses.get())).append(',')
                    .append(jstr("wallMs", ms))
                    .append("}");
            if (r < rounds - 1) roundsJson.append(',');
        }
        roundsJson.append("]");
        System.out.println("{\"exp\":\"pause\",\"ttlMs\":" + ttlMs + ",\"fenced\":" + fenced
                + ",\"rounds\":" + roundsJson + "}");
        p.close();
    }

    // ------------------------------------------------------------------
    // B. 释放时不校验 token：删掉的是别人的锁
    // ------------------------------------------------------------------
    static void unlock(int port, boolean compareDel, int rounds) throws Exception {
        JedisPool p = pool(port);
        StringBuilder arr = new StringBuilder("[");
        for (int r = 0; r < rounds; r++) {
            try (Jedis j = p.getResource()) { j.flushDB(); }
            AtomicInteger maxOverlap = new AtomicInteger();
            AtomicInteger cur = new AtomicInteger();
            AtomicInteger unlockRefused = new AtomicInteger();
            AtomicInteger deletedOther = new AtomicInteger();
            AtomicInteger cEntered = new AtomicInteger();
            AtomicInteger cEnteredWhileBHeld = new AtomicInteger();
            AtomicBoolean bInside = new AtomicBoolean(false);

            Thread a = new Thread(() -> {
                try (Jedis j = p.getResource()) {
                    acquire(j, LOCK, "A", 150);
                    Thread.sleep(300);                       // 超过 TTL，锁已经不属于 A
                    if (compareDel) {
                        if (!release(j, LOCK, "A")) unlockRefused.incrementAndGet();
                    } else {
                        long n = j.del(LOCK);                    // 不校验，直接删
                        if (n == 1) deletedOther.incrementAndGet();
                    }
                } catch (Exception e) { e.printStackTrace(); }
            });

            Thread b = new Thread(() -> {
                try (Jedis j = p.getResource()) {
                    Thread.sleep(160);                       // 等 A 的锁过期
                    acquire(j, LOCK, "B", 5000);
                    maxOverlap.accumulateAndGet(cur.incrementAndGet(), Math::max);
                    bInside.set(true);
                    Thread.sleep(400);                       // B 在临界区里
                    bInside.set(false);
                    cur.decrementAndGet();
                    release(j, LOCK, "B");
                } catch (Exception e) { e.printStackTrace(); }
            });

            Thread c = new Thread(() -> {
                try (Jedis j = p.getResource()) {
                    Thread.sleep(320);                       // A 在这一刻释放
                    long deadline = System.nanoTime() + 2_000_000_000L;
                    while (System.nanoTime() < deadline) {
                        if (acquire(j, LOCK, "C", 5000)) {
                            cEntered.incrementAndGet();
                            if (bInside.get()) cEnteredWhileBHeld.incrementAndGet();
                            maxOverlap.accumulateAndGet(cur.incrementAndGet(), Math::max);
                            cur.decrementAndGet();
                            release(j, LOCK, "C");
                            break;
                        }
                        LockSupport.parkNanos(50_000);
                    }
                } catch (Exception e) { e.printStackTrace(); }
            });

            a.start(); b.start(); c.start();
            a.join(); b.join(); c.join();
            arr.append("{").append(jstr("maxOverlap", maxOverlap.get())).append(',')
                    .append(jstr("unlockRefused", unlockRefused.get())).append(',')
                    .append(jstr("unlockDeletedOtherLock", deletedOther.get())).append(',')
                    .append(jstr("cEnteredWhileBHeld", cEnteredWhileBHeld.get())).append("}");
            if (r < rounds - 1) arr.append(',');
        }
        arr.append("]");
        System.out.println("{\"exp\":\"unlock\",\"compareDel\":" + compareDel + ",\"rounds\":" + arr + "}");
        p.close();
    }

    // ------------------------------------------------------------------
    // C. 看门狗续期：正常续命，以及进程停住时续不上
    // ------------------------------------------------------------------
    static void watchdog(int port, int rounds) throws Exception {
        JedisPool p = pool(port);
        long ttl = 300;
        StringBuilder arr = new StringBuilder("[");
        for (int r = 0; r < rounds; r++) {
            try (Jedis j = p.getResource()) { reset(j); }

            // 健康：持锁 2 秒，每 100ms 续一次
            AtomicInteger renewOk = new AtomicInteger();
            AtomicInteger renewLost = new AtomicInteger();
            Thread holder = new Thread(() -> {
                try (Jedis j = p.getResource()) {
                    acquire(j, LOCK, "H", ttl);
                    long end = System.nanoTime() + 2_000_000_000L;
                    while (System.nanoTime() < end) {
                        Thread.sleep(100);
                        Object v = j.eval(RENEW, Collections.singletonList(LOCK),
                                List.of("H", Long.toString(ttl)));
                        if (((Number) v).longValue() == 1L) renewOk.incrementAndGet();
                        else renewLost.incrementAndGet();
                    }
                    release(j, LOCK, "H");
                } catch (Exception e) { e.printStackTrace(); }
            });
            holder.start();
            holder.join();

            // 停住：TTL 内不续期，另一个客户端抢到锁，然后老持有者醒来继续写
            try (Jedis j = p.getResource()) { reset(j); }
            AtomicInteger stalledRenewFail = new AtomicInteger();
            AtomicInteger competitorAcquired = new AtomicInteger();
            AtomicInteger oldWritePlainOk = new AtomicInteger();
            AtomicInteger oldWriteFencedOk = new AtomicInteger();
            AtomicInteger oldWriteRejected = new AtomicInteger();
            AtomicInteger consumerFence = new AtomicInteger();

            Thread old = new Thread(() -> {
                try (Jedis j = p.getResource()) {
                    acquire(j, LOCK, "OLD", ttl);
                    long fence = ((Number) j.incr(FENCE)).longValue();
                    Thread.sleep(250);                       // 正常续一次
                    Object v = j.eval(RENEW, Collections.singletonList(LOCK),
                            List.of("OLD", Long.toString(ttl)));
                    if (((Number) v).longValue() != 1L) stalledRenewFail.incrementAndGet();
                    Thread.sleep(600);                       // 假装整进程停了，超过 TTL
                    // 醒来后继续写，不带 fence
                    String s = j.get(STOCK);
                    if (s != null && Integer.parseInt(s) > 0) {
                        j.decr(STOCK);
                        j.sadd(BOUGHT, "old");
                        oldWritePlainOk.incrementAndGet();
                    }
                    // 带 fence 的迟到写
                    Object res = j.eval(FENCED_BUY, List.of(STOCK, BOUGHT, MAXFENCE),
                            List.of("old-fenced", Long.toString(fence)));
                    long wr = ((Number) res).longValue();
                    if (wr == -1L) oldWriteRejected.incrementAndGet();
                    else if (wr == 1L) oldWriteFencedOk.incrementAndGet();
                } catch (Exception e) { e.printStackTrace(); }
            });
            old.start();
            Thread.sleep(450);                               // 等 TTL 真的过期
            try (Jedis j = p.getResource()) {
                if (acquire(j, LOCK, "NEW", 5000)) {
                    competitorAcquired.incrementAndGet();
                    int f = ((Number) j.incr(FENCE)).intValue();
                    consumerFence.set(f);
                    // 新持有者做一次合法的带 fence 写入，把存储的 maxfence 推高
                    j.eval(FENCED_BUY, List.of(STOCK, BOUGHT, MAXFENCE),
                            List.of("new", Integer.toString(f)));
                    Thread.sleep(300);                       // 新持有者在临界区里
                    release(j, LOCK, "NEW");
                }
            }
            old.join();

            arr.append("{").append(jstr("healthyRenewOk", renewOk.get())).append(',')
                    .append(jstr("healthyRenewLost", renewLost.get())).append(',')
                    .append(jstr("stalledRenewFail", stalledRenewFail.get())).append(',')
                    .append(jstr("competitorAcquired", competitorAcquired.get())).append(',')
                    .append(jstr("oldWritePlainOk", oldWritePlainOk.get())).append(',')
                    .append(jstr("oldWriteFencedOk", oldWriteFencedOk.get())).append(',')
                    .append(jstr("oldWriteRejected", oldWriteRejected.get())).append(',')
                    .append(jstr("fenceGap", consumerFence.get()))
                    .append("}");
            if (r < rounds - 1) arr.append(',');
        }
        arr.append("]");
        System.out.println("{\"exp\":\"watchdog\",\"ttlMs\":" + ttl + ",\"rounds\":" + arr + "}");
        p.close();
    }

    // ------------------------------------------------------------------
    // D. 吞吐与锁粒度：全局锁 / 每商品一把锁 / Lua / 阻塞等待
    // ------------------------------------------------------------------
    static void throughput(int port, String mode, int threads, int ops, int rounds) throws Exception {
        JedisPool p = pool(port);
        String[] itemKeys = new String[1000];
        String[] itemLocks = new String[1000];
        for (int i = 0; i < itemKeys.length; i++) {
            itemKeys[i] = "stock:" + i;
            itemLocks[i] = "lock:item:" + i;
        }
        StringBuilder arr = new StringBuilder("[");
        for (int r = 0; r < rounds; r++) {
            try (Jedis j = p.getResource()) {
                j.flushDB();
                if (mode.equals("per-item") || mode.equals("lua-item")) {
                    for (String k : itemKeys) j.set(k, "1000000");
                } else {
                    j.set(STOCK, "1000000000");
                }
            }
            Hist hist = new Hist();
            AtomicInteger retries = new AtomicInteger();
            AtomicInteger blocked = new AtomicInteger();
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> ts = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int tid = t;
                Thread th = new Thread(() -> {
                    try (Jedis j = p.getResource()) {
                        Random rnd = new Random(tid * 31L + 7);
                        start.await();
                        for (int i = 0; i < ops; i++) {
                            long t0 = System.nanoTime();
                            String user = "u" + tid + "-" + i;
                            switch (mode) {
                                case "lua": {
                                    j.eval(BUY_LUA, List.of(STOCK, BOUGHT), List.of(user));
                                    break;
                                }
                                case "lua-item": {
                                    String k = itemKeys[rnd.nextInt(itemKeys.length)];
                                    j.eval(BUY_LUA, List.of(k, "bought:" + k), List.of(user));
                                    break;
                                }
                                case "global": {
                                    String token = "g" + tid + "-" + i;
                                    if (!acquireSpin(j, LOCK, token, 5000,
                                            System.nanoTime() + 2_000_000_000L, retries)) break;
                                    try {
                                        j.incr(STOCK);
                                    } finally {
                                        release(j, LOCK, token);
                                    }
                                    break;
                                }
                                case "per-item": {
                                    int idx = rnd.nextInt(itemKeys.length);
                                    String token = "p" + tid + "-" + i;
                                    if (!acquireSpin(j, itemLocks[idx], token, 5000,
                                            System.nanoTime() + 2_000_000_000L, retries)) break;
                                    try {
                                        j.decr(itemKeys[idx]);
                                    } finally {
                                        release(j, itemLocks[idx], token);
                                    }
                                    break;
                                }
                                case "pubsub": {
                                    String token = "b" + tid + "-" + i;
                                    long deadline = System.nanoTime() + 2_000_000_000L;
                                    while (!acquire(j, LOCK, token, 5000)) {
                                        retries.incrementAndGet();
                                        blocked.incrementAndGet();
                                        j.blpop(1, "lock:waiters");
                                        if (System.nanoTime() > deadline) break;
                                    }
                                    try {
                                        j.incr(STOCK);
                                        j.del(LOCK);
                                        j.lpush("lock:waiters", "1");
                                        j.ltrim("lock:waiters", 0, 0);
                                    } finally {
                                        // 已经 DEL，不再走 compare-del
                                    }
                                    break;
                                }
                                default: throw new IllegalArgumentException(mode);
                            }
                            hist.add((System.nanoTime() - t0) / 1000L);
                        }
                    } catch (Exception e) { e.printStackTrace(); }
                });
                ts.add(th);
                th.start();
            }
            long t0 = System.nanoTime();
            start.countDown();
            for (Thread th : ts) th.join();
            double sec = (System.nanoTime() - t0) / 1e9;
            arr.append("{").append(jstr("qps", Math.round(threads * (double) ops / sec))).append(',')
                    .append(jstr("p50us", hist.pct(0.50))).append(',')
                    .append(jstr("p99us", hist.pct(0.99))).append(',')
                    .append(jstr("p999us", hist.pct(0.999))).append(',')
                    .append(jstr("maxus", hist.max())).append(',')
                    .append(jstr("retries", retries.get())).append(',')
                    .append(jstr("blocked", blocked.get())).append(',')
                    .append(jstr("wallMs", Math.round(sec * 1000)))
                    .append("}");
            if (r < rounds - 1) arr.append(',');
        }
        arr.append("]");
        System.out.println("{\"exp\":\"throughput\",\"mode\":\"" + mode + "\",\"threads\":" + threads
                + ",\"opsPerThread\":" + ops + ",\"rounds\":" + arr + "}");
        p.close();
    }

    // ------------------------------------------------------------------
    // E. 三个节点的 quorum 锁
    // ------------------------------------------------------------------
    static List<JedisPool> quorumPools(String hosts) {
        List<JedisPool> ps = new ArrayList<>();
        for (String h : hosts.split(",")) {
            int port = Integer.parseInt(h.trim());
            JedisPoolConfig cfg = new JedisPoolConfig();
            cfg.setMaxTotal(32);
            ps.add(new JedisPool(cfg, "127.0.0.1", port, 200));
        }
        return ps;
    }

    static boolean quorumAcquire(List<JedisPool> ps, String token, long ttlMs) {
        int ok = 0;
        for (JedisPool p : ps) {
            try (Jedis j = p.getResource()) {
                if (acquire(j, "qlock", token, ttlMs)) ok++;
            } catch (Exception ignored) { }
        }
        return ok >= ps.size() / 2 + 1;
    }

    static void quorumRelease(List<JedisPool> ps, String token) {
        for (JedisPool p : ps) {
            try (Jedis j = p.getResource()) { release(j, "qlock", token); }
            catch (Exception ignored) { }
        }
    }

    static void quorum(int port, String hosts, int rounds, boolean majorityDown) throws Exception {
        List<JedisPool> ps = quorumPools(hosts);
        JedisPool store = pool(port);
        StringBuilder arr = new StringBuilder("[");
        for (int r = 0; r < rounds; r++) {
            if (majorityDown) {
                // 多数派不可达：每次加锁都要等两个节点的连接超时
                int fail = 0;
                long t1 = System.nanoTime();
                for (int i = 0; i < 5; i++) {
                    if (!quorumAcquire(ps, "f" + i, 500)) fail++;
                }
                arr.append("{").append(jstr("mode", "majority-down")).append(',')
                        .append(jstr("failOf5", fail)).append(',')
                        .append(jstr("totalMs", (System.nanoTime() - t1) / 1_000_000L)).append("}");
                if (r < rounds - 1) arr.append(',');
                continue;
            }

            // 清掉上一轮可能留下的锁
            for (JedisPool p : ps) {
                try (Jedis j = p.getResource()) { j.del("qlock"); } catch (Exception ignored) { }
            }

            // 记录此刻真正能连上的节点数
            int nodesUp = 0;
            for (JedisPool p : ps) {
                try (Jedis j = p.getResource()) { if ("PONG".equals(j.ping())) nodesUp++; }
                catch (Exception ignored) { }
            }

            // 1) 三节点都在时，连续的加锁/解锁
            int okCount = 0;
            long t0 = System.nanoTime();
            for (int i = 0; i < 20; i++) {
                String token = "q" + i;
                if (quorumAcquire(ps, token, 2000)) { okCount++; quorumRelease(ps, token); }
            }
            long acquireMs = (System.nanoTime() - t0) / 1_000_000L;

            // 2) A 持锁停住超过 TTL，B 再拿到锁：两个持有者都写
            try (Jedis j = store.getResource()) { j.flushDB(); j.set(STOCK, "100"); j.set(MAXFENCE, "0"); }
            boolean a = quorumAcquire(ps, "A", 500);
            long fenceA;
            try (Jedis j = store.getResource()) { fenceA = ((Number) j.incr(FENCE)).longValue(); }
            Thread.sleep(700);
            boolean b = quorumAcquire(ps, "B", 5000);
            long fenceB;
            try (Jedis j = store.getResource()) { fenceB = ((Number) j.incr(FENCE)).longValue(); }

            int plainWrites = 0;
            try (Jedis j = store.getResource()) {
                j.decr(STOCK); plainWrites++;                  // B 的写
                j.decr(STOCK); plainWrites++;                  // A 的迟到写，不带 fence 也成功
            }
            int fencedOk = 0, fencedRejected = 0;
            try (Jedis j = store.getResource()) {
                Object rb = j.eval(FENCED_BUY, List.of(STOCK, BOUGHT, MAXFENCE),
                        List.of("B-fenced", Long.toString(fenceB)));
                if (((Number) rb).longValue() == 1L) fencedOk++;
                Object ra = j.eval(FENCED_BUY, List.of(STOCK, BOUGHT, MAXFENCE),
                        List.of("A-fenced", Long.toString(fenceA)));
                long va = ((Number) ra).longValue();
                if (va == 1L) fencedOk++;
                else if (va == -1L) fencedRejected++;
            }
            quorumRelease(ps, "B");

            arr.append("{").append(jstr("nodesUp", nodesUp)).append(',')
                    .append(jstr("acquireOkOf20", okCount)).append(',')
                    .append(jstr("acquireTotalMs", acquireMs)).append(',')
                    .append(jstr("aAcquired", a)).append(',')
                    .append(jstr("bAcquired", b)).append(',')
                    .append(jstr("fenceGap", fenceB - fenceA)).append(',')
                    .append(jstr("plainWritesSucceeded", plainWrites)).append(',')
                    .append(jstr("fencedOk", fencedOk)).append(',')
                    .append(jstr("fencedRejected", fencedRejected))
                    .append("}");
            if (r < rounds - 1) arr.append(',');
        }
        arr.append("]");
        System.out.println("{\"exp\":\"quorum\",\"hosts\":\"" + hosts + "\",\"majorityDown\":"
                + majorityDown + ",\"rounds\":" + arr + "}");
        for (JedisPool p : ps) p.close();
        store.close();
    }

    public static void main(String[] args) throws Exception {
        int port = 6391;
        String mode = "pause";
        long ttl = 100;
        boolean fenced = false, compareDel = true, majorityDown = false;
        int rounds = 3, threads = 8, ops = 3000;
        String hosts = "6381,6382,6383";
        for (String a : args) {
            if (a.startsWith("--port=")) port = Integer.parseInt(a.substring(7));
            else if (a.startsWith("--mode=")) mode = a.substring(7);
            else if (a.startsWith("--ttl=")) ttl = Long.parseLong(a.substring(6));
            else if (a.equals("--fenced")) fenced = true;
            else if (a.equals("--no-compare")) compareDel = false;
            else if (a.startsWith("--rounds=")) rounds = Integer.parseInt(a.substring(9));
            else if (a.startsWith("--threads=")) threads = Integer.parseInt(a.substring(10));
            else if (a.startsWith("--ops=")) ops = Integer.parseInt(a.substring(6));
            else if (a.startsWith("--hosts=")) hosts = a.substring(8);
            else if (a.equals("--majority-down")) majorityDown = true;
        }
        switch (mode) {
            case "pause" -> pause(port, ttl, fenced, rounds);
            case "unlock" -> unlock(port, compareDel, rounds);
            case "watchdog" -> watchdog(port, rounds);
            case "throughput" -> throughput(port, System.getProperty("lockMode", "global"), threads, ops, rounds);
            case "quorum" -> quorum(port, hosts, rounds, majorityDown);
            default -> {
                if (mode.startsWith("tp-")) throughput(port, mode.substring(3), threads, ops, rounds);
                else throw new IllegalArgumentException(mode);
            }
        }
    }
}
