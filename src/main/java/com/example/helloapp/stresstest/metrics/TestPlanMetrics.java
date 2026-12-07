package com.example.helloapp.stresstest.metrics;

import org.HdrHistogram.Histogram;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry of {@link EventMetricsRecorder}s for a single test plan, keyed
 * by event name. {@link #forEvent(String)} is the only way to obtain a
 * recorder: calling it repeatedly with the same event name - even from
 * different thread groups running concurrently - always returns the same
 * recorder instance, so metrics for a shared event name end up combined
 * into one entry.
 */
public class TestPlanMetrics {

    private final ConcurrentHashMap<String, EventMetricsRecorder> recordersByEvent = new ConcurrentHashMap<>();

    public EventMetricsRecorder forEvent(String eventName) {
        return recordersByEvent.computeIfAbsent(eventName, name -> new EventMetricsRecorder());
    }

    public Map<String, EventMetricsSnapshot> snapshotByEvent(double elapsedSeconds) {
        Map<String, EventMetricsSnapshot> result = new LinkedHashMap<>();
        for (Map.Entry<String, EventMetricsRecorder> entry : recordersByEvent.entrySet()) {
            result.put(entry.getKey(), entry.getValue().snapshot(elapsedSeconds));
        }
        return result;
    }

    public EventMetricsSnapshot summary(double elapsedSeconds) {
        Histogram merged = EventMetricsRecorder.newLatencyHistogram();
        long successful = 0;
        long failed = 0;

        for (EventMetricsRecorder recorder : recordersByEvent.values()) {
            merged.add(recorder.copyHistogram());
            successful += recorder.getSuccessfulCount();
            failed += recorder.getFailedCount();
        }

        long sent = successful + failed;
        double eventsPerSecond = elapsedSeconds > 0 ? sent / elapsedSeconds : 0;

        return new EventMetricsSnapshot(sent, successful, failed,
                merged.getValueAtPercentile(50), merged.getValueAtPercentile(90),
                merged.getValueAtPercentile(95), merged.getValueAtPercentile(99),
                merged.getMinValue(), merged.getMaxValue(), eventsPerSecond);
    }
}
