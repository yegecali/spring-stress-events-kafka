package com.example.helloapp.stresstest.api;

import com.example.helloapp.generated.model.stresstest.TestPlanAccepted;
import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.TestPlanStatus;
import com.example.helloapp.stresstest.store.TestPlanRecord;
import com.example.helloapp.stresstest.store.TestPlanStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import javax.validation.Valid;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Hand-written REST controller exposing {@code stress-test-api.yaml}'s
 * {@code /test-plans} endpoints. Implements no generated interface and
 * only uses the generated models, matching {@code HelloController}'s
 * pattern.
 *
 * <p>This is the single place in the codebase that converts the internal
 * {@link com.example.helloapp.stresstest.metrics.EventMetricsSnapshot}
 * (used by {@link TestPlanStore}/{@link TestPlanRecord}) into the
 * generated OpenAPI model of the same simple name (used in HTTP
 * responses).
 */
@RestController
public class TestPlanController {

    private static final Logger log = LoggerFactory.getLogger(TestPlanController.class);

    private final TestPlanStore store;

    public TestPlanController(TestPlanStore store) {
        this.store = store;
    }

    @PostMapping("/test-plans")
    public ResponseEntity<TestPlanAccepted> createTestPlan(@Valid @RequestBody TestPlanRequest plan) {
        String id = store.create(plan);
        return ResponseEntity.accepted().body(new TestPlanAccepted().id(id).status("PENDING"));
    }

    @GetMapping("/test-plans/{id}")
    public ResponseEntity<TestPlanStatus> getTestPlan(@PathVariable String id) {
        Optional<TestPlanRecord> record = store.find(id);
        if (record.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(toStatus(record.get()));
    }

    private TestPlanStatus toStatus(TestPlanRecord record) {
        TestPlanStatus status = new TestPlanStatus()
                .id(record.getId())
                .status(toStatusEnum(record))
                .hostname(record.getHostname())
                .startedAt(toOffsetDateTime(record.getStartedAt()))
                .finishedAt(toOffsetDateTime(record.getFinishedAt()));

        Map<String, com.example.helloapp.generated.model.stresstest.EventMetricsSnapshot> metrics = new LinkedHashMap<>();
        for (Map.Entry<String, com.example.helloapp.stresstest.metrics.EventMetricsSnapshot> entry
                : record.getMetricsByEvent().entrySet()) {
            metrics.put(entry.getKey(), toGenerated(entry.getValue()));
        }
        status.setMetrics(metrics);

        if (record.getSummary() != null) {
            status.setSummary(toGenerated(record.getSummary()));
        }

        return status;
    }

    /**
     * Maps the stored status string to the API enum. A missing or unknown
     * value can only come from corrupt Redis state; rather than failing the
     * whole request with a 500, it is logged and the status is left out of
     * the response while everything else that was stored is still returned.
     */
    private static TestPlanStatus.StatusEnum toStatusEnum(TestPlanRecord record) {
        try {
            return TestPlanStatus.StatusEnum.fromValue(record.getStatus());
        } catch (IllegalArgumentException e) {
            log.warn("Test plan {} has an unrecognized stored status '{}'; returning it without a status",
                    record.getId(), record.getStatus());
            return null;
        }
    }

    private com.example.helloapp.generated.model.stresstest.EventMetricsSnapshot toGenerated(
            com.example.helloapp.stresstest.metrics.EventMetricsSnapshot internal) {
        return new com.example.helloapp.generated.model.stresstest.EventMetricsSnapshot()
                .sent(internal.getSent())
                .successful(internal.getSuccessful())
                .failed(internal.getFailed())
                .p50Millis(internal.getP50Millis())
                .p90Millis(internal.getP90Millis())
                .p95Millis(internal.getP95Millis())
                .p99Millis(internal.getP99Millis())
                .minMillis(internal.getMinMillis())
                .maxMillis(internal.getMaxMillis())
                .eventsPerSecond(internal.getEventsPerSecond());
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }
}
