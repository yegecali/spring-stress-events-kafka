package com.example.helloapp.stresstest.metrics;

import lombok.Value;

/**
 * Immutable point-in-time view of the counts and latency percentiles
 * recorded for a single event (or, for {@link TestPlanMetrics#summary},
 * for a whole test plan).
 */
@Value
public class EventMetricsSnapshot {

    long sent;
    long successful;
    long failed;
    long p50Millis;
    long p90Millis;
    long p95Millis;
    long p99Millis;
    long minMillis;
    long maxMillis;
    double eventsPerSecond;
}
