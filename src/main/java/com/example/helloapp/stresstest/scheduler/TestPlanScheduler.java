package com.example.helloapp.stresstest.scheduler;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.stresstest.exec.TestPlanExecutor;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import com.example.helloapp.stresstest.store.TestPlanRecord;
import com.example.helloapp.stresstest.store.TestPlanStore;
import io.reactivex.Completable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Polls {@link TestPlanStore} for pending test plans, claims and starts
 * each of them via {@link TestPlanExecutor}, and keeps every currently
 * running plan's metrics persisted until it completes.
 *
 * <p>{@link #tick()} is the whole algorithm, exposed as a plain public
 * method so tests can invoke it directly rather than waiting for the
 * {@code @Scheduled} trigger. {@link #run()} is the real entry point the
 * scheduler infrastructure calls once a minute.
 *
 * <p>Each plan is processed in isolation: a failure while starting or
 * snapshotting one plan is logged and never prevents the other plans from
 * being processed in the same tick.
 */
@Component
public class TestPlanScheduler {

    private static final Logger log = LoggerFactory.getLogger(TestPlanScheduler.class);

    private final TestPlanStore store;
    private final TestPlanExecutor executor;
    private final ConcurrentHashMap<String, RunningPlan> runningPlans = new ConcurrentHashMap<>();

    public TestPlanScheduler(TestPlanStore store, TestPlanExecutor executor) {
        this.store = store;
        this.executor = executor;
    }

    @Scheduled(fixedRate = 60000)
    void run() {
        tick();
    }

    /**
     * Claims every currently pending plan and starts its execution, then
     * persists fresh metrics for every plan already running, completing and
     * forgetting any whose execution has finished.
     */
    public void tick() {
        claimAndStartPendingPlans();
        snapshotAndCompleteRunningPlans();
    }

    private void claimAndStartPendingPlans() {
        Set<String> pendingIds = store.findPendingIds();
        for (String id : pendingIds) {
            try {
                claimAndStart(id);
            } catch (RuntimeException e) {
                log.error("Test plan {} could not be started; marking it COMPLETED without running it", id, e);
                abandon(id);
            }
        }
    }

    private void claimAndStart(String id) {
        // Load and validate before claiming, so nothing is claimed that
        // cannot actually be run.
        Optional<TestPlanRecord> record = store.find(id);
        TestPlanRequest plan = record.map(TestPlanRecord::getPlan).orElse(null);
        if (plan == null || plan.getThreadGroups() == null) {
            log.error("Test plan {} has no usable config ({}); marking it COMPLETED without running it", id,
                    record.isEmpty() ? "no status record" : "config missing or incomplete");
            abandon(id);
            return;
        }

        Integer maxInstances = plan.getMaxInstances();
        if (maxInstances != null && !store.tryClaimSlot(id, maxInstances)) {
            // Another instance (or several) already took every one of this
            // plan's maxInstances slots; this one must not run it. The id
            // stays in the pending set for now, but whichever instance DID
            // get a slot calls store.claim(...) below and removes it, so it
            // will not be reconsidered on a later tick either.
            log.info("Test plan {} is already running on its maxInstances={} limit; not starting it here", id,
                    maxInstances);
            return;
        }

        store.claim(id, hostname());

        TestPlanMetrics metrics = new TestPlanMetrics();
        Instant startedAt = Instant.now();
        CompletableFuture<Void> future = toCompletableFuture(executor.execute(plan, metrics));
        runningPlans.put(id, new RunningPlan(id, metrics, future, startedAt));
    }

    /**
     * Subscribes to {@code completable} to start it, bridging it to a
     * {@link CompletableFuture} so the rest of this class - already built
     * and tested around the JDK's futures - doesn't need to change. The
     * engine's own concurrency (thread groups, ramp stages, Kafka sends) is
     * expressed with RxJava2 {@link Completable}s; this is the one seam
     * where it meets this scheduler's polling loop.
     */
    private static CompletableFuture<Void> toCompletableFuture(Completable completable) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        completable.subscribe(() -> future.complete(null), future::completeExceptionally);
        return future;
    }

    /**
     * Takes {@code id} out of the pending set and marks it {@code COMPLETED},
     * so a plan that cannot be executed is never retried every tick nor left
     * stuck {@code IN_PROGRESS}. There is no dedicated failure status in the
     * API's status model; the error log is the record of why it did not run.
     */
    private void abandon(String id) {
        try {
            store.claim(id, hostname());
            store.complete(id);
        } catch (RuntimeException e) {
            log.error("Failed to mark unrunnable test plan {} as COMPLETED", id, e);
        }
    }

    private void snapshotAndCompleteRunningPlans() {
        for (Map.Entry<String, RunningPlan> entry : runningPlans.entrySet()) {
            String id = entry.getKey();
            try {
                snapshotAndCompleteIfFinished(id, entry.getValue());
            } catch (RuntimeException e) {
                log.error("Failed to persist metrics for running test plan {}; will retry next tick", id, e);
            }
        }
    }

    private void snapshotAndCompleteIfFinished(String id, RunningPlan runningPlan) {
        // Check completion BEFORE snapshotting: once the execution future is
        // done, every send's outcome has been recorded (the executor drains
        // in-flight sends before completing), so a snapshot taken after this
        // check is final.
        boolean finished = runningPlan.finishedAt.isDone();
        Instant asOf = finished ? runningPlan.finishedAt.join() : Instant.now();

        double elapsedSeconds = Duration.between(runningPlan.startedAt, asOf).toMillis() / 1000.0;
        store.updateMetrics(id, runningPlan.metrics.snapshotByEvent(elapsedSeconds),
                runningPlan.metrics.summary(elapsedSeconds));

        if (finished) {
            store.complete(id, asOf);
            runningPlans.remove(id);
        }
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            throw new IllegalStateException("Failed to resolve local hostname", e);
        }
    }

    /**
     * Holder for a single plan's in-flight execution state: its metrics
     * collector, when it started (for computing elapsed seconds on each
     * tick), and a future holding the instant its execution actually
     * finished.
     */
    private static class RunningPlan {
        private final TestPlanMetrics metrics;
        private final Instant startedAt;

        /**
         * Completes with the instant the execution future completed,
         * captured at that moment rather than on the (up to a minute later)
         * tick that notices it. Only reads the clock - no I/O - since it may
         * run on a Kafka client callback thread.
         */
        private final CompletableFuture<Instant> finishedAt;

        RunningPlan(String id, TestPlanMetrics metrics, CompletableFuture<Void> execution, Instant startedAt) {
            this.metrics = metrics;
            this.startedAt = startedAt;
            this.finishedAt = execution.handle((ignored, error) -> {
                Instant now = Instant.now();
                if (error != null) {
                    log.error("Execution of test plan {} ended with an error", id, error);
                }
                return now;
            });
        }
    }
}
