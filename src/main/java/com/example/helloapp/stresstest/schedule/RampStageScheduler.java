package com.example.helloapp.stresstest.schedule;

import com.example.helloapp.generated.model.stresstest.RampStage;
import java.util.ArrayList;
import java.util.List;

/**
 * Pure timing math: spreads the start and stop instants of a RampStage's worker threads
 * evenly across the startup and shutdown ramp windows.
 */
public final class RampStageScheduler {

    private RampStageScheduler() {
    }

    public static List<WorkerWindow> computeWorkerWindows(RampStage stage) {
        int startThreads = stage.getStartThreads();
        long initialDelayMillis = stage.getInitialDelaySeconds() * 1000L;
        long startupMillis = stage.getStartupTimeSeconds() * 1000L;
        long holdMillis = stage.getHoldTimeSeconds() * 1000L;
        long shutdownMillis = stage.getShutdownTimeSeconds() * 1000L;

        List<WorkerWindow> windows = new ArrayList<>(startThreads);
        for (int i = 0; i < startThreads; i++) {
            long startDelay = initialDelayMillis
                + Math.round(i * (double) startupMillis / startThreads);
            long stopDelay = initialDelayMillis + startupMillis + holdMillis
                + Math.round(i * (double) shutdownMillis / startThreads);
            windows.add(new WorkerWindow(startDelay, stopDelay));
        }
        return windows;
    }
}
