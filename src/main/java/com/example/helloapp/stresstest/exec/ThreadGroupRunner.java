package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import com.example.helloapp.stresstest.schedule.RampStageScheduler;
import com.example.helloapp.stresstest.schedule.WorkerWindow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs a single {@link ThreadGroup}: every {@link RampStage} of the group runs
 * independently and concurrently (stages never wait for each other), each with
 * its own thread pool. Every worker of a stage sleeps until its own start
 * offset, then sends the group's events in order, repeating the sequence until
 * its own stop offset is reached. All offsets are relative to a single instant
 * captured when {@link #run} is called.
 *
 * <p>Each worker has at most one outstanding (unacknowledged) send at a time:
 * after every send it waits for that send's outcome to be recorded before
 * issuing the next one, so the configured thread count genuinely bounds the
 * concurrency offered to Kafka. The wait never extends past the worker's stop
 * offset; a send still unacknowledged at that point is left in flight and
 * drained (see {@link #run}).
 */
public class ThreadGroupRunner {

    private static final Logger log = LoggerFactory.getLogger(ThreadGroupRunner.class);

    /**
     * Upper bound on how long {@link #run}'s future waits, after the last
     * worker stops, for still-in-flight sends to be acknowledged. Slightly
     * above Kafka's default {@code delivery.timeout.ms} (120s), by which time
     * the producer guarantees every send's callback has fired.
     */
    static final Duration DEFAULT_DRAIN_TIMEOUT = Duration.ofSeconds(130);

    private final KafkaEventSender sender;
    private final int maxThreadsPerThreadGroup;
    private final Duration drainTimeout;

    public ThreadGroupRunner(KafkaEventSender sender, int maxThreadsPerThreadGroup) {
        this(sender, maxThreadsPerThreadGroup, DEFAULT_DRAIN_TIMEOUT);
    }

    ThreadGroupRunner(KafkaEventSender sender, int maxThreadsPerThreadGroup, Duration drainTimeout) {
        if (maxThreadsPerThreadGroup < 1) {
            throw new IllegalArgumentException("maxThreadsPerThreadGroup must be >= 1");
        }
        this.sender = sender;
        this.maxThreadsPerThreadGroup = maxThreadsPerThreadGroup;
        this.drainTimeout = drainTimeout;
    }

    /**
     * Starts the group's workers and returns immediately. The returned future
     * completes once every worker of every stage in the group has stopped
     * <em>and</em> every send they issued has had its outcome recorded (or
     * the drain timeout has elapsed, in which case a warning is logged), so
     * metrics read after it completes are final.
     */
    public CompletableFuture<Void> run(ThreadGroup group, TestPlanMetrics metrics) {
        final long groupStartMillis = System.currentTimeMillis();
        final List<KafkaEvent> events = List.copyOf(group.getEvents());
        final Queue<CompletableFuture<Void>> inFlightAtStop = new ConcurrentLinkedQueue<>();

        List<CompletableFuture<Void>> stageFutures = new ArrayList<>();
        int stageIndex = 0;
        for (RampStage stage : group.getStages()) {
            stageFutures.add(runStage(group.getName(), stageIndex++, stage, events, metrics, groupStartMillis,
                    inFlightAtStop));
        }
        CompletableFuture<Void> workersStopped = CompletableFuture.allOf(stageFutures.toArray(new CompletableFuture[0]));

        CompletableFuture<Void> result = new CompletableFuture<>();
        workersStopped.whenComplete((ignored, workerError) ->
                drain(group.getName(), inFlightAtStop).whenComplete((ignored2, ignoredDrainError) -> {
                    if (workerError != null) {
                        result.completeExceptionally(workerError);
                    } else {
                        result.complete(null);
                    }
                }));
        return result;
    }

    private CompletableFuture<Void> drain(String groupName, Queue<CompletableFuture<Void>> inFlight) {
        if (inFlight.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        int count = inFlight.size();
        return CompletableFuture.allOf(inFlight.toArray(new CompletableFuture[0]))
                .orTimeout(drainTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .exceptionally(error -> {
                    log.warn("Thread group '{}': not all of its {} in-flight send(s) were acknowledged within {};"
                            + " proceeding anyway, so its final metrics may undercount", groupName, count,
                            drainTimeout);
                    return null;
                });
    }

    private CompletableFuture<Void> runStage(String groupName, int stageIndex, RampStage stage,
                                             List<KafkaEvent> events, TestPlanMetrics metrics,
                                             long groupStartMillis, Queue<CompletableFuture<Void>> inFlightAtStop) {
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
                    () -> runWorker(window, events, metrics, groupStartMillis, inFlightAtStop), pool));
        }

        CompletableFuture<Void> all = CompletableFuture.allOf(workerFutures.toArray(new CompletableFuture[0]));
        all.whenComplete((ignored, error) -> pool.shutdown());
        return all;
    }

    private void runWorker(WorkerWindow window, List<KafkaEvent> events, TestPlanMetrics metrics,
                           long groupStartMillis, Queue<CompletableFuture<Void>> inFlightAtStop) {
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
                CompletableFuture<Void> outcome = sender.send(event, metrics.forEvent(event.getEventName()));
                if (!awaitOutcome(outcome, stopAt)) {
                    inFlightAtStop.add(outcome);
                    return;
                }
            }
        }
    }

    /**
     * Waits for {@code outcome}, but no later than {@code stopAt}.
     *
     * @return {@code true} if the outcome was recorded and the worker may send
     * its next event; {@code false} if the worker must stop now (its stop
     * offset was reached, or it was interrupted) with the send still in flight.
     */
    private static boolean awaitOutcome(CompletableFuture<Void> outcome, long stopAt) {
        long remainingMillis = stopAt - System.currentTimeMillis();
        try {
            if (remainingMillis > 0) {
                outcome.get(remainingMillis, TimeUnit.MILLISECONDS);
            }
        } catch (TimeoutException e) {
            // Stop offset reached; the caller hands the send off to the drain.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return outcome.isDone();
        } catch (ExecutionException e) {
            // KafkaEventSender's futures always complete normally; if one ever
            // didn't, its outcome is still done, so the worker carries on.
            return true;
        }
        return outcome.isDone();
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
