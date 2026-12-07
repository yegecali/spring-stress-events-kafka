package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import com.example.helloapp.stresstest.schedule.RampStageScheduler;
import com.example.helloapp.stresstest.schedule.WorkerWindow;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs a single {@link ThreadGroup}: every {@link RampStage} of the group runs
 * independently and concurrently (stages never wait for each other), each with
 * its own thread pool. Every worker of a stage sleeps until its own start
 * offset, then sends the group's events in order, back-to-back, repeating the
 * sequence until its own stop offset is reached. All offsets are relative to
 * a single instant captured when {@link #run} is called.
 */
public class ThreadGroupRunner {

    private final KafkaEventSender sender;
    private final int maxThreadsPerThreadGroup;

    public ThreadGroupRunner(KafkaEventSender sender, int maxThreadsPerThreadGroup) {
        if (maxThreadsPerThreadGroup < 1) {
            throw new IllegalArgumentException("maxThreadsPerThreadGroup must be >= 1");
        }
        this.sender = sender;
        this.maxThreadsPerThreadGroup = maxThreadsPerThreadGroup;
    }

    /**
     * Starts the group's workers and returns immediately. The returned future
     * completes once every worker of every stage in the group has stopped.
     */
    public CompletableFuture<Void> run(ThreadGroup group, TestPlanMetrics metrics) {
        final long groupStartMillis = System.currentTimeMillis();
        final List<KafkaEvent> events = List.copyOf(group.getEvents());

        List<CompletableFuture<Void>> stageFutures = new ArrayList<>();
        int stageIndex = 0;
        for (RampStage stage : group.getStages()) {
            stageFutures.add(runStage(group.getName(), stageIndex++, stage, events, metrics, groupStartMillis));
        }
        return CompletableFuture.allOf(stageFutures.toArray(new CompletableFuture[0]));
    }

    private CompletableFuture<Void> runStage(String groupName, int stageIndex, RampStage stage,
                                             List<KafkaEvent> events, TestPlanMetrics metrics,
                                             long groupStartMillis) {
        List<WorkerWindow> windows = RampStageScheduler.computeWorkerWindows(stage);
        if (windows.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        int poolSize = Math.min(windows.size(), maxThreadsPerThreadGroup);
        ExecutorService pool = Executors.newFixedThreadPool(poolSize,
                namedDaemonThreads("stress-" + groupName + "-stage" + stageIndex + "-worker-"));

        List<CompletableFuture<Void>> workerFutures = new ArrayList<>(windows.size());
        for (WorkerWindow window : windows) {
            workerFutures.add(CompletableFuture.runAsync(
                    () -> runWorker(window, events, metrics, groupStartMillis), pool));
        }

        CompletableFuture<Void> all = CompletableFuture.allOf(workerFutures.toArray(new CompletableFuture[0]));
        all.whenComplete((ignored, error) -> pool.shutdown());
        return all;
    }

    private void runWorker(WorkerWindow window, List<KafkaEvent> events, TestPlanMetrics metrics,
                           long groupStartMillis) {
        long startAt = groupStartMillis + window.getStartDelayMillis();
        long stopAt = groupStartMillis + window.getStopDelayMillis();

        long sleepMillis = startAt - System.currentTimeMillis();
        if (sleepMillis > 0) {
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }

        if (events.isEmpty()) {
            return;
        }

        while (!Thread.currentThread().isInterrupted()) {
            for (KafkaEvent event : events) {
                if (System.currentTimeMillis() >= stopAt) {
                    return;
                }
                sender.send(event, metrics.forEvent(event.getEventName()));
            }
        }
    }

    private static ThreadFactory namedDaemonThreads(String prefix) {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}
