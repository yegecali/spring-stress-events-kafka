package com.example.helloapp.stresstest.metrics;

import org.HdrHistogram.Histogram;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks the counts and latency distribution for a single event name.
 *
 * <p>Instances are shared across many virtual-user worker threads (one
 * thread per simulated user), so {@link #recordSuccess(long)} and
 * {@link #recordFailure()} must be safe to call concurrently. The plain
 * counters use {@link AtomicLong}; the latency histogram is not
 * thread-safe on its own, so writes and reads of it are guarded by
 * synchronizing on this recorder.
 */
public class EventMetricsRecorder {

    private static final long HIGHEST_TRACKABLE_VALUE_MILLIS = 60_000L;
    private static final int NUMBER_OF_SIGNIFICANT_VALUE_DIGITS = 3;

    private final Histogram histogram = new Histogram(HIGHEST_TRACKABLE_VALUE_MILLIS, NUMBER_OF_SIGNIFICANT_VALUE_DIGITS);
    private final AtomicLong successful = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();

    public void recordSuccess(long latencyMillis) {
        successful.incrementAndGet();
        synchronized (histogram) {
            histogram.recordValue(latencyMillis);
        }
    }

    public void recordFailure() {
        failed.incrementAndGet();
    }

    public EventMetricsSnapshot snapshot(long elapsedSeconds) {
        long successfulCount = successful.get();
        long failedCount = failed.get();
        long sent = successfulCount + failedCount;

        long p50;
        long p90;
        long p95;
        long p99;
        long min;
        long max;
        synchronized (histogram) {
            p50 = histogram.getValueAtPercentile(50);
            p90 = histogram.getValueAtPercentile(90);
            p95 = histogram.getValueAtPercentile(95);
            p99 = histogram.getValueAtPercentile(99);
            min = histogram.getMinValue();
            max = histogram.getMaxValue();
        }

        double eventsPerSecond = elapsedSeconds > 0 ? sent / (double) elapsedSeconds : 0;

        return new EventMetricsSnapshot(sent, successfulCount, failedCount,
                p50, p90, p95, p99, min, max, eventsPerSecond);
    }

    /**
     * Package-visible accessor used by {@link TestPlanMetrics} to merge
     * this recorder's histogram into an aggregate summary histogram.
     */
    Histogram copyHistogram() {
        synchronized (histogram) {
            return histogram.copy();
        }
    }

    long getSuccessfulCount() {
        return successful.get();
    }

    long getFailedCount() {
        return failed.get();
    }
}
