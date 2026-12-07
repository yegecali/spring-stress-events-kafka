package com.example.helloapp.stresstest.store;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.stresstest.metrics.EventMetricsSnapshot;

import java.time.Instant;
import java.util.Map;

/**
 * Immutable snapshot of a test plan's persisted state, as read back from
 * {@link TestPlanStore}: its original config, its lifecycle status, and
 * (once available) its per-event and summary metrics.
 *
 * <p>Uses only the internal {@link EventMetricsSnapshot} (Task 3's plain
 * class) — never the generated OpenAPI model of the same simple name.
 */
public class TestPlanRecord {

    private final String id;
    private final String status;
    private final String hostname;
    private final Instant startedAt;
    private final Instant finishedAt;
    private final TestPlanRequest plan;
    private final Map<String, EventMetricsSnapshot> metricsByEvent;
    private final EventMetricsSnapshot summary;

    public TestPlanRecord(String id,
                           String status,
                           String hostname,
                           Instant startedAt,
                           Instant finishedAt,
                           TestPlanRequest plan,
                           Map<String, EventMetricsSnapshot> metricsByEvent,
                           EventMetricsSnapshot summary) {
        this.id = id;
        this.status = status;
        this.hostname = hostname;
        this.startedAt = startedAt;
        this.finishedAt = finishedAt;
        this.plan = plan;
        this.metricsByEvent = metricsByEvent;
        this.summary = summary;
    }

    public String getId() {
        return id;
    }

    public String getStatus() {
        return status;
    }

    public String getHostname() {
        return hostname;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public TestPlanRequest getPlan() {
        return plan;
    }

    public Map<String, EventMetricsSnapshot> getMetricsByEvent() {
        return metricsByEvent;
    }

    public EventMetricsSnapshot getSummary() {
        return summary;
    }
}
