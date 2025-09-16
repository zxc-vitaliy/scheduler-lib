package ru.sberbank.dttk.scheduler.lib.util;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

public final class BackoffPolicy {
    private final long minMs, maxMs;
    private final double factor, jitter;

    public BackoffPolicy(Duration min, Duration max, double factor, double jitter) {
        if (min.isZero() || min.isNegative()) throw new IllegalArgumentException("min>0");
        if (max.compareTo(min) < 0) throw new IllegalArgumentException("max>=min");
        if (factor < 1.0) throw new IllegalArgumentException("factor>=1");
        if (jitter < 0 || jitter > 1) throw new IllegalArgumentException("jitter in [0,1]");
        this.minMs = min.toMillis();
        this.maxMs = max.toMillis();
        this.factor = factor;
        this.jitter = jitter;
    }

    public Duration compute(int attempts) {
        double base = Math.min(maxMs, minMs * Math.pow(factor, Math.max(0, attempts)));
        if (jitter == 0) return Duration.ofMillis((long) base);
        double sign = ThreadLocalRandom.current().nextBoolean() ? 1 : -1;
        double delta = base * jitter * sign * ThreadLocalRandom.current().nextDouble();
        return Duration.ofMillis(Math.max(0, Math.round(base + delta)));
    }

    public static BackoffPolicy defaultPoll() {
        return new BackoffPolicy(Duration.ofMillis(200), Duration.ofSeconds(5), 2.0, 0.2);
    }
}

