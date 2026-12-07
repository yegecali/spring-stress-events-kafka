package com.example.helloapp.stresstest.schedule;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.helloapp.generated.model.stresstest.RampStage;
import java.util.List;
import org.junit.jupiter.api.Test;

class RampStageSchedulerTest {

    @Test
    void spreadsStartAndStopEvenlyAcrossTheWindows() {
        RampStage stage = new RampStage(4, 10, 20, 30, 8); // startThreads, initialDelay, startup, hold, shutdown (seconds)
        List<WorkerWindow> windows = RampStageScheduler.computeWorkerWindows(stage);

        assertThat(windows).hasSize(4);
        assertThat(windows.get(0).getStartDelayMillis()).isEqualTo(10_000L);
        assertThat(windows.get(3).getStartDelayMillis()).isEqualTo(10_000L + 3 * (20_000L / 4));
        assertThat(windows.get(0).getStopDelayMillis()).isEqualTo(10_000L + 20_000L + 30_000L);
        assertThat(windows.get(3).getStopDelayMillis())
            .isEqualTo(10_000L + 20_000L + 30_000L + 3 * (8_000L / 4));
    }

    @Test
    void zeroShutdownTimeStopsEveryWorkerAtTheSameInstant() {
        RampStage stage = new RampStage(5, 0, 0, 60, 0);
        List<WorkerWindow> windows = RampStageScheduler.computeWorkerWindows(stage);

        assertThat(windows).allSatisfy(w -> assertThat(w.getStopDelayMillis()).isEqualTo(60_000L));
        assertThat(windows).allSatisfy(w -> assertThat(w.getStartDelayMillis()).isEqualTo(0L));
    }
}
