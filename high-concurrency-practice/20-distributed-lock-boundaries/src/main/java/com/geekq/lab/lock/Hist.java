package com.geekq.lab.lock;

import java.util.Arrays;

/** 微秒直方图，p50/p99 取桶的上界，所以写成「不超过」。 */
public final class Hist {
    private final long[] buckets;
    private long count;
    private long max;

    public Hist() {
        buckets = new long[64];
    }

    public void add(long micros) {
        int b = 0;
        long v = Math.max(micros, 0);
        while (v > 0 && b < buckets.length - 1) {
            v >>= 1;
            b++;
        }
        buckets[b]++;
        count++;
        if (micros > max) max = micros;
    }

    public long count() { return count; }

    public long max() { return max; }

    public long pct(double p) {
        if (count == 0) return 0;
        long need = (long) Math.ceil(count * p);
        long seen = 0;
        for (int i = 0; i < buckets.length; i++) {
            seen += buckets[i];
            if (seen >= need) return i == 0 ? 0 : (1L << i);
        }
        return max;
    }

    @Override
    public String toString() {
        return "n=" + count + " p50<=" + pct(0.50) + " p99<=" + pct(0.99)
                + " p999<=" + pct(0.999) + " max=" + max;
    }

    public static long percentile(long[] sorted, double p) {
        if (sorted.length == 0) return 0;
        int i = (int) Math.min(sorted.length - 1, Math.ceil(sorted.length * p) - 1);
        return sorted[Math.max(i, 0)];
    }

    public static String summary(long[] values) {
        long[] c = values.clone();
        Arrays.sort(c);
        return "n=" + c.length + " p50=" + percentile(c, 0.50) + " p99=" + percentile(c, 0.99)
                + " max=" + (c.length == 0 ? 0 : c[c.length - 1]);
    }
}
