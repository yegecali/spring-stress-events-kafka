package com.example.helloapp.stresstest.store;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.stresstest.metrics.EventMetricsSnapshot;
import lombok.Value;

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
@Value
public class TestPlanRecord {

    String id;
    String status;
    String hostname;
    Instant startedAt;
    Instant finishedAt;
    TestPlanRequest plan;
    Map<String, EventMetricsSnapshot> metricsByEvent;
    EventMetricsSnapshot summary;
}
