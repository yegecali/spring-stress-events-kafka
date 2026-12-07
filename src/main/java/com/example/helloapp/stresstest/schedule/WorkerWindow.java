package com.example.helloapp.stresstest.schedule;

/**
 * Start and stop instants for a single worker thread, both expressed as millisecond
 * offsets from the start of its ThreadGroup.
 */
public class WorkerWindow {

    private final long startDelayMillis;
    private final long stopDelayMillis;

    public WorkerWindow(long startDelayMillis, long stopDelayMillis) {
        this.startDelayMillis = startDelayMillis;
        this.stopDelayMillis = stopDelayMillis;
    }

    public long getStartDelayMillis() {
        return startDelayMillis;
    }

    public long getStopDelayMillis() {
        return stopDelayMillis;
    }
}
