package com.example.helloapp.stresstest.metrics;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TestPlanMetricsTest {

    @Test
    void combinesTwoEventsWithTheSameNameIntoOneEntry() {
        TestPlanMetrics metrics = new TestPlanMetrics();
        metrics.forEvent("orden-creada").recordSuccess(50);
        metrics.forEvent("orden-creada").recordSuccess(150); // simulating a 2nd thread group using the same eventName

        Map<String, EventMetricsSnapshot> byEvent = metrics.snapshotByEvent(1);

        assertThat(byEvent).hasSize(1);
        assertThat(byEvent.get("orden-creada").getSent()).isEqualTo(2);
    }

    @Test
    void summaryAggregatesAcrossAllEventNames() {
        TestPlanMetrics metrics = new TestPlanMetrics();
        metrics.forEvent("a").recordSuccess(10);
        metrics.forEvent("b").recordSuccess(20);
        metrics.forEvent("b").recordFailure();

        EventMetricsSnapshot summary = metrics.summary(1);

        assertThat(summary.getSent()).isEqualTo(3);
        assertThat(summary.getSuccessful()).isEqualTo(2);
        assertThat(summary.getFailed()).isEqualTo(1);
    }

    @Test
    void summaryMergesLatenciesAboveSixtySeconds() {
        TestPlanMetrics metrics = new TestPlanMetrics();
        metrics.forEvent("a").recordSuccess(10);
        metrics.forEvent("b").recordSuccess(90_000);

        EventMetricsSnapshot summary = metrics.summary(1);

        assertThat(summary.getSuccessful()).isEqualTo(2);
        assertThat(summary.getMaxMillis()).isBetween(89_900L, 90_100L);
    }
}
