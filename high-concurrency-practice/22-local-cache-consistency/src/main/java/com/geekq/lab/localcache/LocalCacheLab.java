package com.geekq.lab.localcache;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;
import redis.clients.jedis.Pipeline;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * 第 22 章：多级缓存的一致性。所有数字都是本机实测，输出 JSON 行，由 run.sh 落到 results/。
 *
 * <pre>
 *   hotread    热 key 从 Redis 读 vs 从进程内读，各要多少纳秒、多少 QPS
 *   clock      本机 System.nanoTime() 在 1/2/4/8 线程下各要多少纳秒
 *   staleness  TTL / 广播 / 轮询 三种失效方式，脏读比例和「发布到看见」的延迟
 *   race       读老值 → 收到失效 → 把老值写回（三种写法各中多少次）
 *   lostmsg    订阅连接断掉期间发布，重连后能不能自己恢复
 *   storm      一次失效让所有实例同时回源，Redis 要吃多少次 GET，读被挡住多久
 *   oversell   把库存放进本地缓存会卖成什么样
 *   mem        本地缓存和 Redis 各占多少字节
 *   fanout     一次 PUBLISH 扇出到 N 个订阅者，广播本身要多少吞吐
 * </pre>
 */
public final class LocalCacheLab {

    static final String HOST = "127.0.0.1";
    static final int PORT = Integer.getInteger("redis.port", 6401);
    static final String KEY = "item:1001";
    static final String VER_KEY = "item:1001:ver";
    static final String CHANNEL = "cache:invalidate";

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: LocalCacheLab <hotread|clock|staleness|race|lostmsg|storm|oversell|mem> [--k=v]");
            System.exit(2);
        }
        Map<String, String> a = parse(args);
        switch (args[0]) {
            case "hotread" -> hotread(a);
            case "clock" -> clock(a);
            case "staleness" -> staleness(a);
            case "race" -> race(a);
            case "lostmsg" -> lostmsg(a);
            case "storm" -> storm(a);
            case "oversell" -> oversell(a);
            case "mem" -> mem(a);
            case "fanout" -> fanout(a);
            default -> {
                System.err.println("unknown mode " + args[0]);
                System.exit(2);
            }
        }
    }

    // ------------------------------------------------------------------ hotread

    /** 热 key：每个请求都问 Redis，和进程内命中，差多少个数量级。 */
    static void hotread(Map<String, String> a) throws Exception {
        int threads = intArg(a, "threads", 8);
        int seconds = intArg(a, "seconds", 3);
        int size = intArg(a, "size", 1024);
        String[] impls = a.getOrDefault("impls", "redis-get,local-hit,local-hit-ttl").split(",");

        try (Jedis j = conn()) {
            j.set(KEY, value(1, size));
        }
        for (String impl : impls) {
            LocalCache cache = new LocalCache(impl.equals("local-hit-ttl") ? 60_000 : 0);
            cache.put(KEY, value(1, size), 1);
            long cmds0;
            double cpu0;
            long procCpu0;
            try (Jedis j = conn()) {
                cmds0 = redisCommands(j);
                cpu0 = redisCpuSeconds(j);
            }
            com.sun.management.OperatingSystemMXBean os =
                    (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory.getOperatingSystemMXBean();
            procCpu0 = os.getProcessCpuTime();
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            AtomicLong ops = new AtomicLong();
            AtomicLong sink = new AtomicLong();
            AtomicLong errors = new AtomicLong();
            ConcurrentLinkedQueue<Long> batchMeans = new ConcurrentLinkedQueue<>();
            long deadline = System.nanoTime() + seconds * 1_000_000_000L;
            CountDownLatch done = new CountDownLatch(threads);
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    try (Jedis jj = impl.equals("redis-get") ? conn() : null) {
                        long local = 0;
                        long total = 0;
                        long batchStart = System.nanoTime();
                        int inBatch = 0;
                        while (System.nanoTime() < deadline) {
                            for (int i = 0; i < 64; i++) {
                                String v = impl.equals("redis-get") ? jj.get(KEY) : cache.get(KEY);
                                local += v == null ? 0 : v.length();
                            }
                            inBatch += 64;
                            total += 64;
                            long now = System.nanoTime();
                            if (now - batchStart >= 2_000_000L) {
                                // 每 2 ms 记一次「批均值」，这样 nanoTime 本身不会变成被测对象
                                batchMeans.add((now - batchStart) / inBatch);
                                inBatch = 0;
                                batchStart = now;
                            }
                        }
                        ops.addAndGet(total);
                        sink.addAndGet(local);
                    } catch (Throwable e) {
                        errors.incrementAndGet();
                    } finally {
                        done.countDown();
                    }
                });
            }
            done.await(seconds + 30, TimeUnit.SECONDS);
            pool.shutdownNow();

            long[] means = batchMeans.stream().mapToLong(Long::longValue).sorted().toArray();
            try (Jedis j = conn()) {
                long cmds1 = redisCommands(j);
                double cpu1 = redisCpuSeconds(j);
                long procCpu1 = os.getProcessCpuTime();
                long o = ops.get();
                print("hotread", "impl=" + impl,
                        "threads=" + threads,
                        "ops=" + o,
                        "qps=" + (o / seconds),
                        "ns_per_op_p50=" + pct(means, 50),
                        "ns_per_op_p99=" + pct(means, 99),
                        "ns_per_op_max=" + (means.length == 0 ? -1 : means[means.length - 1]),
                        "redis_cmds=" + (cmds1 - cmds0),
                        "redis_cpu_s=" + round(cpu1 - cpu0, 3),
                        "proc_cpu_ns_per_op=" + round((procCpu1 - procCpu0) / Math.max(1.0, o), 2),
                        "errors=" + errors.get(),
                        "sink=" + sink.get());
            }
        }
        System.out.flush();
    }

    // -------------------------------------------------------------------- clock

    /** System.nanoTime() 本身要多少纳秒。命中路径上判一次 TTL 就要读一次时钟。 */
    static void clock(Map<String, String> a) throws Exception {
        int seconds = intArg(a, "seconds", 2);
        for (int threads : new int[]{1, 2, 4, 8}) {
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            AtomicLong ops = new AtomicLong();
            AtomicLong sink = new AtomicLong();
            long deadline = System.nanoTime() + seconds * 1_000_000_000L;
            CountDownLatch done = new CountDownLatch(threads);
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    long local = 0;
                    long n = 0;
                    while (System.nanoTime() < deadline) {
                        for (int i = 0; i < 256; i++) {
                            local += System.nanoTime();
                        }
                        n += 256;
                    }
                    ops.addAndGet(n);
                    sink.addAndGet(local);
                    done.countDown();
                });
            }
            done.await(seconds + 30, TimeUnit.SECONDS);
            pool.shutdownNow();
            long o = ops.get();
            print("clock", "threads=" + threads, "ops=" + o,
                    "ns_per_call=" + round(1e9 * seconds * threads / Math.max(1.0, o), 2),
                    "sink=" + sink.get());
        }
        System.out.flush();
    }

    // --------------------------------------------------------------- staleness

    /**
     * 三种失效方式：只靠 TTL、Redis pub/sub 广播、定时轮询版本号。
     * 读者一直从本地缓存读，写者每 updateMs 改一次。脏读 = 读到旧版本的那次读。
     */
    static void staleness(Map<String, String> a) throws Exception {
        String mode = a.getOrDefault("mode", "pubsub");
        int instances = intArg(a, "instances", 3);
        int readers = intArg(a, "readers", 4);
        int seconds = intArg(a, "seconds", 8);
        int updateMs = intArg(a, "update", 100);
        int ttlMs = intArg(a, "ttl", 1000);
        int pollMs = intArg(a, "poll", 200);
        int size = intArg(a, "size", 1024);
        int rate = intArg(a, "rate", 2000);           // 每个读线程每秒读多少次

        try (Jedis j = conn()) {
            j.set(KEY, value(0, size));
            j.set(VER_KEY, "0");
        }
        AtomicInteger latest = new AtomicInteger(0);
        Map<Integer, Long> publishedAt = new HashMap<>();
        AtomicLong reads = new AtomicLong();
        AtomicLong stale = new AtomicLong();
        AtomicLong loads = new AtomicLong();
        AtomicLong polls = new AtomicLong();
        ConcurrentLinkedQueue<Long> obsMillis = new ConcurrentLinkedQueue<>();

        boolean usePubSub = !mode.equals("ttl") && !mode.equals("poll");
        boolean usePoll = mode.equals("poll");
        long ttl = mode.equals("ttl") ? ttlMs : 0;

        List<AtomicLong> seenVersions = new ArrayList<>();
        List<JedisPubSub> subs = Collections.synchronizedList(new ArrayList<>());
        ExecutorService pool = Executors.newCachedThreadPool();
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;

        for (int i = 0; i < instances; i++) {
            LocalCache cache = new LocalCache(ttl);
            AtomicLong seen = new AtomicLong(0);
            seenVersions.add(seen);
            cache.put(KEY, value(0, size), 0);

            if (usePubSub) {
                Thread t = new Thread(() -> {
                    try (Jedis sj = conn()) {
                        JedisPubSub ps = new JedisPubSub() {
                            @Override
                            public void onMessage(String channel, String message) {
                                cache.invalidate(KEY);
                            }
                        };
                        subs.add(ps);
                        sj.subscribe(ps, CHANNEL);
                    } catch (Exception ignore) {
                    }
                }, "sub-" + i);
                t.setDaemon(true);
                t.start();
            }
            if (usePoll) {
                Thread t = new Thread(() -> {
                    try (Jedis pj = conn()) {
                        while (System.nanoTime() < deadline + 2_000_000_000L) {
                            String v = pj.get(VER_KEY);
                            polls.incrementAndGet();
                            if (v != null && Long.parseLong(v) > seen.get()) {
                                cache.invalidate(KEY);
                            }
                            Thread.sleep(pollMs);
                        }
                    } catch (Exception ignore) {
                    }
                }, "poll-" + i);
                t.setDaemon(true);
                t.start();
            }
            final int idx = i;
            for (int r = 0; r < readers; r++) {
                pool.submit(() -> {
                    try (Jedis jj = conn()) {
                        long interval = rate > 0 ? 1_000_000_000L / rate : 0;
                        long next = System.nanoTime();
                        while (System.nanoTime() < deadline) {
                            String v = cache.get(KEY);
                            if (v == null) {
                                v = jj.get(KEY);
                                loads.incrementAndGet();
                                if (v != null) {
                                    cache.put(KEY, v, LocalCache.parseVersion(v));
                                }
                            }
                            reads.incrementAndGet();
                            if (v == null) {
                                continue;
                            }
                            long seenVer = LocalCache.parseVersion(v);
                            if (seenVer < latest.get()) {
                                stale.incrementAndGet();
                            }
                            long prev = seenVersions.get(idx).get();
                            if (seenVer > prev && seenVersions.get(idx).compareAndSet(prev, seenVer)) {
                                Long p;
                                synchronized (publishedAt) {
                                    p = publishedAt.get((int) seenVer);
                                }
                                if (p != null) {
                                    obsMillis.add((System.nanoTime() - p) / 1_000_000L);
                                }
                            }
                            if (interval > 0) {
                                next += interval;
                                long d = next - System.nanoTime();
                                if (d > 0) {
                                    LockSupport.parkNanos(d);
                                }
                            }
                        }
                    } catch (Exception ignore) {
                    }
                });
            }
        }

        Thread writer = new Thread(() -> {
            try (Jedis wj = conn()) {
                while (System.nanoTime() < deadline) {
                    int nv = latest.incrementAndGet();
                    wj.set(KEY, value(nv, size));
                    wj.set(VER_KEY, String.valueOf(nv));
                    synchronized (publishedAt) {
                        publishedAt.put(nv, System.nanoTime());
                    }
                    wj.publish(CHANNEL, String.valueOf(nv));
                    Thread.sleep(updateMs);
                }
            } catch (Exception ignore) {
            }
        }, "writer");
        writer.setDaemon(true);
        writer.start();

        Thread.sleep(seconds * 1000L + 50);
        pool.shutdownNow();
        writer.interrupt();
        for (JedisPubSub ps : subs) {
            try {
                ps.unsubscribe();
            } catch (Exception ignore) {
            }
        }

        List<Long> obs = new ArrayList<>(obsMillis);
        Collections.sort(obs);
        int finalVersion = latest.get();
        StringBuilder lag = new StringBuilder();
        for (int i = 0; i < instances; i++) {
            lag.append(i == 0 ? "" : ",").append(finalVersion - seenVersions.get(i).get());
        }
        print("staleness", "mode=" + mode,
                "instances=" + instances,
                "readers=" + readers,
                "update_ms=" + updateMs,
                "ttl_ms=" + ttl,
                "poll_ms=" + (usePoll ? pollMs : 0),
                "reads=" + reads.get(),
                "target_rate=" + (rate * readers * instances),
                "stale_reads=" + stale.get(),
                "stale_pct=" + round(100.0 * stale.get() / Math.max(1, reads.get()), 4),
                "loads=" + loads.get(),
                "loads_per_update=" + round((double) loads.get() / Math.max(1, finalVersion), 2),
                "polls=" + polls.get(),
                "obs_p50_ms=" + (obs.isEmpty() ? -1 : obs.get(obs.size() / 2)),
                "obs_p99_ms=" + (obs.isEmpty() ? -1 : obs.get((int) (obs.size() * 0.99))),
                "obs_max_ms=" + (obs.isEmpty() ? -1 : obs.get(obs.size() - 1)),
                "updates=" + finalVersion,
                "final_lag=" + lag);
        System.out.flush();
    }

    // -------------------------------------------------------------------- race

    /**
     * 读路径的经典竞态：读线程 GET 到老值 → 写线程改库并广播失效 → 读线程把老值写回缓存。
     * 用 1000 次单发试验，把「失效发生在 put 之前」做成确定事件，省掉订阅线程的抖动。
     */
    static void race(Map<String, String> a) throws Exception {
        int trials = intArg(a, "trials", 1000);
        int delayMs = intArg(a, "loader-delay", 1);
        int size = intArg(a, "size", 1024);
        String[] variants = a.getOrDefault("variants", "unconditional,put-if-newer,tombstone").split(",");

        for (String variant : variants) {
            LocalCache cache = new LocalCache(0);
            int staleLeft = 0;
            int emptyLeft = 0;
            long sumStaleMs = 0;
            for (int i = 1; i <= trials; i++) {
                long v0 = i * 2L;
                cache.put(KEY, value((int) v0, size), v0);
                CountDownLatch got = new CountDownLatch(1);
                String[] fetched = new String[1];
                Thread reader = new Thread(() -> {
                    try (Jedis jj = conn()) {
                        fetched[0] = jj.get(KEY);
                        got.countDown();
                        Thread.sleep(delayMs);
                        long vv = LocalCache.parseVersion(fetched[0]);
                        if (variant.equals("unconditional")) {
                            cache.put(KEY, fetched[0], vv);
                        } else {
                            cache.putIfNewer(KEY, fetched[0], vv);
                        }
                    } catch (Exception ignore) {
                    }
                });
                reader.start();
                got.await();
                long nv = v0 + 1;
                long t0 = System.nanoTime();
                try (Jedis w = conn()) {
                    w.set(KEY, value((int) nv, size));
                }
                if (variant.equals("tombstone")) {
                    cache.invalidateUpTo(KEY, nv);
                } else {
                    cache.invalidate(KEY);
                }
                reader.join();
                long cv = cache.version(KEY);
                if (cv >= 0 && cv < nv) {
                    staleLeft++;
                    sumStaleMs += (System.nanoTime() - t0) / 1_000_000L;
                } else if (cv < 0) {
                    emptyLeft++;
                }
            }
            print("race", "mode=" + variant,
                    "trials=" + trials,
                    "loader_delay_ms=" + delayMs,
                    "stale_left=" + staleLeft,
                    "empty_left=" + emptyLeft,
                    "fresh_left=" + (trials - staleLeft - emptyLeft),
                    "stale_pct=" + round(100.0 * staleLeft / trials, 1),
                    "stale_avg_ms=" + (staleLeft == 0 ? 0 : sumStaleMs / staleLeft));
        }
        System.out.flush();
    }

    // ----------------------------------------------------------------- lostmsg

    /**
     * 实例的订阅连接断掉（网络抖动、发版重连），期间发生了几次更新，然后重连。
     * pub/sub 没有补发：重连之后缓存还是旧值，只能靠 TTL 或轮询兜底。
     */
    static void lostmsg(Map<String, String> a) throws Exception {
        String mode = a.getOrDefault("mode", "pubsub");   // pubsub | pubsub+ttl | pubsub+poll
        int ttlMs = intArg(a, "ttl", 2000);
        int pollMs = intArg(a, "poll", 200);
        int waitMs = intArg(a, "wait", 5000);
        int size = intArg(a, "size", 1024);

        long ttl = mode.equals("pubsub+ttl") ? ttlMs : 0;
        boolean usePoll = mode.equals("pubsub+poll");

        try (Jedis w = conn()) {
            w.set(KEY, value(1, size));
            w.set(VER_KEY, "1");
        }
        LocalCache cache = new LocalCache(ttl);
        cache.put(KEY, value(1, size), 1);

        Jedis j1 = conn();
        JedisPubSub ps1 = new JedisPubSub() {
            @Override
            public void onMessage(String channel, String message) {
                cache.invalidate(KEY);
            }
        };
        Thread t1 = new Thread(() -> {
            try {
                j1.subscribe(ps1, CHANNEL);
            } catch (Exception ignore) {
            }
        }, "sub-1");
        t1.setDaemon(true);
        t1.start();
        Thread.sleep(200);

        AtomicInteger version = new AtomicInteger(1);
        try (Jedis w = conn()) {
            for (int i = 0; i < 3; i++) {
                int nv = version.incrementAndGet();
                w.set(KEY, value(nv, size));
                w.set(VER_KEY, String.valueOf(nv));
                w.publish(CHANNEL, String.valueOf(nv));
                Thread.sleep(50);
            }
        }
        Thread.sleep(100);
        String warmed = warmRead(cache);
        long verBeforeBreak = warmed == null ? -1 : LocalCache.parseVersion(warmed);

        // 断掉订阅，模拟实例重启/网络抖动期间发布
        ps1.unsubscribe();
        j1.close();
        try (Jedis w = conn()) {
            for (int i = 0; i < 3; i++) {
                int nv = version.incrementAndGet();
                w.set(KEY, value(nv, size));
                w.set(VER_KEY, String.valueOf(nv));
                w.publish(CHANNEL, String.valueOf(nv));
                Thread.sleep(50);
            }
        }

        // 重连
        long reconnectAt = System.nanoTime();
        Jedis j2 = conn();
        JedisPubSub ps2 = new JedisPubSub() {
            @Override
            public void onMessage(String channel, String message) {
                cache.invalidate(KEY);
            }
        };
        Thread t2 = new Thread(() -> {
            try {
                j2.subscribe(ps2, CHANNEL);
            } catch (Exception ignore) {
            }
        }, "sub-2");
        t2.setDaemon(true);
        t2.start();

        AtomicLong polls = new AtomicLong();
        AtomicBoolean stop = new AtomicBoolean(false);
        Thread poller = new Thread(() -> {
            try (Jedis pj = conn()) {
                while (!stop.get()) {
                    String v = pj.get(VER_KEY);
                    polls.incrementAndGet();
                    if (v != null && Long.parseLong(v) > cache.version(KEY)) {
                        cache.invalidate(KEY);
                    }
                    Thread.sleep(pollMs);
                }
            } catch (Exception ignore) {
            }
        });
        if (usePoll) {
            poller.setDaemon(true);
            poller.start();
        }

        long recoveryMs = -1;
        long observeStart = System.nanoTime();
        while ((System.nanoTime() - observeStart) < waitMs * 1_000_000L) {
            String v = warmRead(cache);           // 读者照常读：命中就拿，未命中才回源
            if (v != null && LocalCache.parseVersion(v) == version.get()) {
                recoveryMs = (System.nanoTime() - reconnectAt) / 1_000_000L;
                break;
            }
            Thread.sleep(2);
        }
        stop.set(true);
        ps2.unsubscribe();
        j2.close();

        print("lostmsg", "mode=" + mode,
                "ttl_ms=" + ttl,
                "poll_ms=" + (usePoll ? pollMs : 0),
                "version_before_break=" + verBeforeBreak,
                "version_after_updates=" + version.get(),
                "recovered=" + (recoveryMs >= 0 ? 1 : 0),
                "recovery_ms=" + recoveryMs,
                "waited_ms=" + waitMs,
                "polls=" + polls.get());
        System.out.flush();
    }

    private static String warmRead(LocalCache cache) {
        String v = cache.get(KEY);
        if (v != null) {
            return v;
        }
        try (Jedis j = conn()) {
            v = j.get(KEY);
        }
        if (v != null) {
            cache.put(KEY, v, LocalCache.parseVersion(v));
        }
        return v;
    }

    // ------------------------------------------------------------------- storm

    /**
     * 一次失效，所有实例的读线程同时未命中。Redis 要吃多少次 GET，
     * 单飞（每进程一个）能收到多少，stale-while-revalidate 能不能把读挡在回源之外。
     */
    static void storm(Map<String, String> a) throws Exception {
        String mode = a.getOrDefault("mode", "raw");   // raw | singleflight | swr
        int instances = intArg(a, "instances", 8);
        int readers = intArg(a, "readers", 8);
        int seconds = intArg(a, "seconds", 5);
        int updateMs = intArg(a, "update", 200);
        int size = intArg(a, "size", 1024);
        int rate = intArg(a, "rate", 2500);

        try (Jedis j = conn()) {
            j.set(KEY, value(0, size));
            j.set(VER_KEY, "0");
        }
        AtomicInteger latest = new AtomicInteger(0);
        AtomicLong reads = new AtomicLong();
        AtomicLong loads = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        AtomicLong stale = new AtomicLong();
        ConcurrentLinkedQueue<Long> hitLatUs = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<Long> missLatUs = new ConcurrentLinkedQueue<>();
        List<JedisPubSub> subs = Collections.synchronizedList(new ArrayList<>());
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;
        ExecutorService pool = Executors.newCachedThreadPool();

        for (int i = 0; i < instances; i++) {
            LocalCache cache = new LocalCache(0);
            cache.put(KEY, value(0, size), 0);
            AtomicBoolean refreshing = new AtomicBoolean(false);
            final String[] lastGood = {value(0, size)};

            Jedis sj = conn();
            JedisPubSub ps = new JedisPubSub() {
                @Override
                public void onMessage(String channel, String message) {
                    if (mode.equals("swr")) {
                        if (refreshing.compareAndSet(false, true)) {
                            pool.submit(() -> {
                                try (Jedis jj = conn()) {
                                    String v = jj.get(KEY);
                                    loads.incrementAndGet();
                                    if (v != null) {
                                        cache.putIfNewer(KEY, v, LocalCache.parseVersion(v));
                                    }
                                } finally {
                                    refreshing.set(false);
                                }
                            });
                        }
                    } else {
                        cache.invalidate(KEY);
                    }
                }
            };
            subs.add(ps);
            Thread st = new Thread(() -> sj.subscribe(ps, CHANNEL), "sub-" + i);
            st.setDaemon(true);
            st.start();

            for (int r = 0; r < readers; r++) {
                pool.submit(() -> {
                    try (Jedis jj = conn()) {
                        long n = 0;
                        long interval = rate > 0 ? 1_000_000_000L / rate : 0;
                        long next = System.nanoTime();
                        while (System.nanoTime() < deadline) {
                            n++;
                            boolean miss = cache.get(KEY) == null;
                            long t0 = System.nanoTime();
                            String v;
                            if (mode.equals("swr")) {
                                v = miss ? lastGood[0] : cache.get(KEY);
                            } else {
                                v = cache.getOrLoad(KEY, () -> {
                                    String nv = jj.get(KEY);
                                    loads.incrementAndGet();
                                    return nv;
                                }, mode.equals("singleflight"));
                            }
                            long dt = System.nanoTime() - t0;
                            if (miss) {
                                misses.incrementAndGet();
                                missLatUs.add(dt / 1000);
                            } else if ((n & 0xFFF) == 0) {
                                // 命中几千万次，每 4096 次采一个样就够算分位了
                                hitLatUs.add(dt / 1000);
                            }
                            if (v != null) {
                                lastGood[0] = v;
                            }
                            reads.incrementAndGet();
                            if (v != null && LocalCache.parseVersion(v) < latest.get()) {
                                stale.incrementAndGet();
                            }
                            if (interval > 0) {
                                next += interval;
                                long d = next - System.nanoTime();
                                if (d > 0) {
                                    LockSupport.parkNanos(d);
                                }
                            }
                        }
                    } catch (Exception ignore) {
                    }
                });
            }
        }

        Thread writer = new Thread(() -> {
            try (Jedis wj = conn()) {
                while (System.nanoTime() < deadline) {
                    int nv = latest.incrementAndGet();
                    wj.set(KEY, value(nv, size));
                    wj.set(VER_KEY, String.valueOf(nv));
                    wj.publish(CHANNEL, String.valueOf(nv));
                    Thread.sleep(updateMs);
                }
            } catch (Exception ignore) {
            }
        }, "writer");
        writer.setDaemon(true);
        writer.start();

        Thread.sleep(seconds * 1000L + 50);
        pool.shutdownNow();
        writer.interrupt();
        for (JedisPubSub ps : subs) {
            try {
                ps.unsubscribe();
            } catch (Exception ignore) {
            }
        }
        long[] hit = hitLatUs.stream().mapToLong(Long::longValue).sorted().toArray();
        long[] miss = missLatUs.stream().mapToLong(Long::longValue).sorted().toArray();
        int updates = Math.max(1, latest.get());

        print("storm", "mode=" + mode,
                "instances=" + instances,
                "readers=" + readers,
                "updates=" + updates,
                "reads=" + reads.get(),
                "target_rate=" + (rate * readers * instances),
                "misses=" + misses.get(),
                "loads=" + loads.get(),
                "loads_per_update=" + round((double) loads.get() / updates, 2),
                "hit_p50_us=" + pct(hit, 50),
                "hit_p99_us=" + pct(hit, 99),
                "miss_p50_us=" + pct(miss, 50),
                "miss_p99_us=" + pct(miss, 99),
                "miss_max_us=" + (miss.length == 0 ? -1 : miss[miss.length - 1]),
                "stale_pct=" + round(100.0 * stale.get() / Math.max(1, reads.get()), 3));
        System.out.flush();
    }

    // ---------------------------------------------------------------- oversell

    /** 库存放进本地缓存：每个实例都以为有 100 件。 */
    static void oversell(Map<String, String> a) throws Exception {
        int instances = intArg(a, "instances", 4);
        int threads = intArg(a, "threads", 16);
        int stock = intArg(a, "stock", 100);

        try (Jedis j = conn()) {
            j.set("stock", String.valueOf(stock));
            j.del("sold");
        }
        AtomicLong soldLocal = new AtomicLong();
        AtomicLong attempts = new AtomicLong();
        ExecutorService pool = Executors.newFixedThreadPool(instances * threads);
        List<AtomicInteger> locals = new ArrayList<>();
        for (int i = 0; i < instances; i++) {
            locals.add(new AtomicInteger(stock));   // 每个实例各拿一份快照
        }
        CountDownLatch go = new CountDownLatch(1);
        for (int i = 0; i < instances; i++) {
            AtomicInteger local = locals.get(i);
            for (int r = 0; r < threads; r++) {
                pool.submit(() -> {
                    try (Jedis j = conn()) {
                        go.await();
                        for (;;) {
                            int s = local.get();
                            if (s <= 0) {
                                break;
                            }
                            if (local.compareAndSet(s, s - 1)) {
                                attempts.incrementAndGet();
                                j.incr("sold");
                                soldLocal.incrementAndGet();
                            }
                        }
                    } catch (Exception ignore) {
                    }
                });
            }
        }
        go.countDown();
        pool.shutdown();
        pool.awaitTermination(30, TimeUnit.SECONDS);
        int redisStock;
        long soldA;
        try (Jedis j = conn()) {
            redisStock = Integer.parseInt(j.get("stock"));
            String sold = j.get("sold");
            soldA = sold == null ? 0 : Long.parseLong(sold);
        }

        try (Jedis j = conn()) {
            j.set("stock", String.valueOf(stock));
            j.del("sold");
        }
        String lua = """
                local s = tonumber(redis.call('GET', KEYS[1]) or '0')
                if s <= 0 then return 0 end
                redis.call('DECR', KEYS[1])
                redis.call('INCR', KEYS[2])
                return 1
                """;
        AtomicLong rejected = new AtomicLong();
        AtomicLong attemptsB = new AtomicLong();
        ExecutorService pool2 = Executors.newFixedThreadPool(instances * threads);
        CountDownLatch go2 = new CountDownLatch(1);
        for (int i = 0; i < instances * threads; i++) {
            pool2.submit(() -> {
                try (Jedis j = conn()) {
                    go2.await();
                    for (int k = 0; k < stock; k++) {
                        attemptsB.incrementAndGet();
                        Object r = j.eval(lua, List.of("stock", "sold"), List.of());
                        if (((Long) r) != 1L) {
                            rejected.incrementAndGet();
                        }
                    }
                } catch (Exception ignore) {
                }
            });
        }
        go2.countDown();
        pool2.shutdown();
        pool2.awaitTermination(60, TimeUnit.SECONDS);
        int redisStockB;
        long soldB;
        try (Jedis j = conn()) {
            redisStockB = Integer.parseInt(j.get("stock"));
            String sold = j.get("sold");
            soldB = sold == null ? 0 : Long.parseLong(sold);
        }

        print("oversell", "instances=" + instances,
                "threads_per_instance=" + threads,
                "stock=" + stock,
                "local_snapshot_attempts=" + attempts.get(),
                "local_snapshot_sold=" + soldA,
                "local_snapshot_redis_stock=" + redisStock,
                "local_snapshot_oversold=" + (soldA - stock),
                "lua_attempts=" + attemptsB.get(),
                "lua_sold=" + soldB,
                "lua_rejected=" + rejected.get(),
                "lua_redis_stock=" + redisStockB,
                "lua_oversold=" + (soldB - stock));
        System.out.flush();
    }

    // --------------------------------------------------------------------- mem

    /** 10 万条 1KB 的值，进程内和 Redis 各占多少字节。 */
    static void mem(Map<String, String> a) throws Exception {
        int entries = intArg(a, "entries", 50_000);
        int size = intArg(a, "size", 1024);

        System.gc();
        Thread.sleep(200);
        Runtime rt = Runtime.getRuntime();
        long before = rt.totalMemory() - rt.freeMemory();
        LocalCache cache = new LocalCache(0);
        List<String> keep = new ArrayList<>(entries);
        for (int i = 0; i < entries; i++) {
            String v = value(i, size);
            keep.add(v);
            cache.put("item:" + i, v, i);
        }
        System.gc();
        Thread.sleep(200);
        long after = rt.totalMemory() - rt.freeMemory();
        long localBytes = after - before;

        try (Jedis j = conn()) {
            j.flushDB();
            int batch = 1000;
            for (int i = 0; i < entries; i += batch) {
                Pipeline p = j.pipelined();
                for (int k = i; k < Math.min(entries, i + batch); k++) {
                    p.set("item:" + k, value(k, size));
                }
                p.sync();
            }
            long used = infoMemory(j, "used_memory");
            Object mu = j.eval("return redis.call('MEMORY','USAGE',KEYS[1])", List.of("item:1"), List.of());
            print("mem", "entries=" + entries,
                    "value_size=" + size,
                    "local_bytes_total=" + localBytes,
                    "local_bytes_per_entry=" + (localBytes / entries),
                    "redis_used_memory=" + used,
                    "redis_bytes_per_key_sample=" + ((Long) mu),
                    "redis_keys=" + j.dbSize());
            j.flushDB();
        }
        System.out.flush();
        if (keep.size() != entries || cache.size() != entries) {
            System.err.println("size mismatch");
        }
    }

    // ------------------------------------------------------------------ fanout

    /** 失效广播本身的成本：一个 PUBLISH 扇出到 N 个订阅连接，publisher 能吃多少条/秒。 */
    static void fanout(Map<String, String> a) throws Exception {
        int subs = intArg(a, "subs", 8);
        int messages = intArg(a, "messages", 100_000);
        int payload = intArg(a, "size", 64);

        AtomicLong delivered = new AtomicLong();
        List<JedisPubSub> list = Collections.synchronizedList(new ArrayList<>());
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < subs; i++) {
            Jedis sj = conn();
            JedisPubSub ps = new JedisPubSub() {
                @Override
                public void onMessage(String channel, String message) {
                    delivered.incrementAndGet();
                }
            };
            list.add(ps);
            Thread t = new Thread(() -> sj.subscribe(ps, CHANNEL), "fan-" + i);
            t.setDaemon(true);
            t.start();
            threads.add(t);
        }
        Thread.sleep(500);   // 等订阅建立

        String body = "x".repeat(payload);
        double cpu0;
        try (Jedis j = conn()) {
            cpu0 = redisCpuSeconds(j);
        }
        long t0 = System.nanoTime();
        try (Jedis j = conn()) {
            for (int i = 0; i < messages; i++) {
                j.publish(CHANNEL, body);
            }
        }
        long publishNanos = System.nanoTime() - t0;
        long want = (long) messages * subs;
        long waitUntil = System.nanoTime() + 5_000_000_000L;
        while (delivered.get() < want && System.nanoTime() < waitUntil) {
            Thread.sleep(5);
        }
        long totalNanos = System.nanoTime() - t0;
        double cpu1;
        try (Jedis j = conn()) {
            cpu1 = redisCpuSeconds(j);
        }
        for (JedisPubSub ps : list) {
            try {
                ps.unsubscribe();
            } catch (Exception ignore) {
            }
        }
        print("fanout", "subs=" + subs,
                "messages=" + messages,
                "payload=" + payload,
                "publish_per_s=" + round(messages * 1e9 / Math.max(1, publishNanos), 0),
                "delivered=" + delivered.get(),
                "want=" + want,
                "delivered_per_s=" + round(delivered.get() * 1e9 / Math.max(1, totalNanos), 0),
                "fanout_total_ms=" + round(totalNanos / 1e6, 1),
                "redis_cpu_s=" + round(cpu1 - cpu0, 3));
        System.out.flush();
    }

    // ----------------------------------------------------------------- helpers

    static Jedis conn() {
        Jedis j = new Jedis(HOST, PORT, 5000);
        j.connect();
        return j;
    }

    static long redisCommands(Jedis j) {
        String info = j.info("stats");
        for (String line : info.split("\n")) {
            if (line.startsWith("total_commands_processed:")) {
                return Long.parseLong(line.substring(line.indexOf(':') + 1).trim());
            }
        }
        return 0;
    }

    static double redisCpuSeconds(Jedis j) {
        String info = j.info("cpu");
        double sum = 0;
        for (String line : info.split("\n")) {
            if (line.startsWith("used_cpu_sys:") || line.startsWith("used_cpu_user:")) {
                sum += Double.parseDouble(line.substring(line.indexOf(':') + 1).trim());
            }
        }
        return sum;
    }

    static long infoMemory(Jedis j, String field) {
        String info = j.info("memory");
        for (String line : info.split("\n")) {
            if (line.startsWith(field + ":")) {
                return Long.parseLong(line.substring(line.indexOf(':') + 1).trim());
            }
        }
        return -1;
    }

    static String value(int version, int size) {
        StringBuilder sb = new StringBuilder(size + 16);
        sb.append(version).append('|');
        sb.append("{\"id\":1001,\"name\":\"秒杀商品\",\"price\":99.00,\"v\":").append(version).append(",\"pad\":\"");
        while (sb.length() < size - 2) {
            sb.append('x');
        }
        sb.append("\"}");
        return sb.toString();
    }

    static long pct(long[] sorted, double p) {
        if (sorted.length == 0) {
            return -1;
        }
        return sorted[Math.min(sorted.length - 1, (int) (sorted.length * p / 100.0))];
    }

    static double round(double v, int digits) {
        double f = Math.pow(10, digits);
        return Math.round(v * f) / f;
    }

    static Map<String, String> parse(String[] args) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            String s = args[i];
            if (s.startsWith("--") && s.contains("=")) {
                int eq = s.indexOf('=');
                m.put(s.substring(2, eq), s.substring(eq + 1));
            }
        }
        return m;
    }

    static int intArg(Map<String, String> a, String k, int def) {
        return a.containsKey(k) ? Integer.parseInt(a.get(k)) : def;
    }

    /** 一行 JSON，字段顺序稳定，方便 run.sh 直接追加。 */
    static void print(String lab, String... kv) {
        StringBuilder sb = new StringBuilder("{\"lab\":\"").append(lab).append('"');
        for (String s : kv) {
            int eq = s.indexOf('=');
            String k = s.substring(0, eq);
            String v = s.substring(eq + 1);
            sb.append(",\"").append(k).append("\":");
            if (v.matches("-?\\d+") || v.matches("-?\\d+\\.\\d+")) {
                sb.append(v);
            } else {
                sb.append('"').append(v.replace("\"", "'")).append('"');
            }
        }
        sb.append('}');
        System.out.println(sb);
    }

    private LocalCacheLab() {
    }

    static {
        Locale.setDefault(Locale.ROOT);
    }
}
