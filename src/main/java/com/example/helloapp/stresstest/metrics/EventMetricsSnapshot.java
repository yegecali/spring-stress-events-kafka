package com.example.helloapp.stresstest.metrics;

/**
 * Immutable point-in-time view of the counts and latency percentiles
 * recorded for a single event (or, for {@link TestPlanMetrics#summary},
 * for a whole test plan).
 */
public class EventMetricsSnapshot {

    private final long sent;
    private final long successful;
    private final long failed;
    private final long p50Millis;
    private final long p90Millis;
    private final long p95Millis;
    private final long p99Millis;
    private final long minMillis;
    private final long maxMillis;
    private final double eventsPerSecond;

    public EventMetricsSnapshot(long sent, long successful, long failed,
                                 long p50Millis, long p90Millis, long p95Millis, long p99Millis,
                                 long minMillis, long maxMillis, double eventsPerSecond) {
        this.sent = sent;
        this.successful = successful;
        this.failed = failed;
        this.p50Millis = p50Millis;
        this.p90Millis = p90Millis;
        this.p95Millis = p95Millis;
        this.p99Millis = p99Millis;
        this.minMillis = minMillis;
        this.maxMillis = maxMillis;
        this.eventsPerSecond = eventsPerSecond;
    }

    public long getSent() {
        return sent;
    }

    public long getSuccessful() {
        return successful;
    }

    public long getFailed() {
        return failed;
    }

    public long getP50Millis() {
        return p50Millis;
    }

    public long getP90Millis() {
        return p90Millis;
    }

    public long getP95Millis() {
        return p95Millis;
    }

    public long getP99Millis() {
        return p99Millis;
    }

    public long getMinMillis() {
        return minMillis;
    }

    public long getMaxMillis() {
        return maxMillis;
    }

    public double getEventsPerSecond() {
        return eventsPerSecond;
    }
}
