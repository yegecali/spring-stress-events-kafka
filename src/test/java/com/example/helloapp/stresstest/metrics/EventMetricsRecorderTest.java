package com.example.helloapp.stresstest.metrics;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EventMetricsRecorderTest {

    @Test
    void snapshotReflectsCountsAndPercentiles() {
        EventMetricsRecorder recorder = new EventMetricsRecorder();
        recorder.recordSuccess(100);
        recorder.recordSuccess(200);
        recorder.recordFailure();

        EventMetricsSnapshot snap = recorder.snapshot(2);

        assertThat(snap.getSent()).isEqualTo(3);
        assertThat(snap.getSuccessful()).isEqualTo(2);
        assertThat(snap.getFailed()).isEqualTo(1);
        assertThat(snap.getMinMillis()).isEqualTo(100);
        assertThat(snap.getMaxMillis()).isEqualTo(200);
        assertThat(snap.getEventsPerSecond()).isEqualTo(1.5);
    }
}
