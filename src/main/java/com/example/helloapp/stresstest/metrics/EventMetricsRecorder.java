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

    private static final long INITIAL_HIGHEST_TRACKABLE_VALUE_MILLIS = 60_000L;
    private static final int NUMBER_OF_SIGNIFICANT_VALUE_DIGITS = 3;

    private final Histogram histogram = newLatencyHistogram();
    private final AtomicLong successful = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();

    /**
     * Creates an empty latency histogram. It starts out sized for latencies
     * up to {@value #INITIAL_HIGHEST_TRACKABLE_VALUE_MILLIS}ms but
     * auto-resizes, so recording (or merging in) a larger value never
     * throws.
     */
    static Histogram newLatencyHistogram() {
        Histogram histogram = new Histogram(INITIAL_HIGHEST_TRACKABLE_VALUE_MILLIS, NUMBER_OF_SIGNIFICANT_VALUE_DIGITS);
        histogram.setAutoResize(true);
        return histogram;
    }

    public void recordSuccess(long latencyMillis) {
        // Histogram first, so a success is never counted without its latency.
        // Negative values (e.g. from a wall-clock adjustment) are clamped to 0.
        synchronized (histogram) {
            histogram.recordValue(Math.max(0, latencyMillis));
        }
        successful.incrementAndGet();
    }

    public void recordFailure() {
        failed.incrementAndGet();
    }

    public EventMetricsSnapshot snapshot(double elapsedSeconds) {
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

        double eventsPerSecond = elapsedSeconds > 0 ? sent / elapsedSeconds : 0;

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
