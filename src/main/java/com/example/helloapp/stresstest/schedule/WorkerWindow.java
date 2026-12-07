package com.example.helloapp.stresstest.schedule;

import lombok.Value;

/**
 * Start and stop instants for a single worker thread, both expressed as millisecond
 * offsets from the start of its ThreadGroup.
 */
@Value
public class WorkerWindow {

    long startDelayMillis;
    long stopDelayMillis;
}
