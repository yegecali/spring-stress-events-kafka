package com.example.helloapp.stresstest.scheduler;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.stresstest.exec.TestPlanExecutor;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import com.example.helloapp.stresstest.store.TestPlanRecord;
import com.example.helloapp.stresstest.store.TestPlanStore;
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
 */
@Component
public class TestPlanScheduler {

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
            store.claim(id, hostname());

            Optional<TestPlanRecord> record = store.find(id);
            if (record.isEmpty()) {
                continue;
            }
            TestPlanRequest plan = record.get().getPlan();

            TestPlanMetrics metrics = new TestPlanMetrics();
            CompletableFuture<Void> future = executor.execute(plan, metrics);
            runningPlans.put(id, new RunningPlan(metrics, future, Instant.now()));
        }
    }

    private void snapshotAndCompleteRunningPlans() {
        for (Map.Entry<String, RunningPlan> entry : runningPlans.entrySet()) {
            String id = entry.getKey();
            RunningPlan runningPlan = entry.getValue();

            long elapsedSeconds = Duration.between(runningPlan.startedAt, Instant.now()).getSeconds();
            store.updateMetrics(id, runningPlan.metrics.snapshotByEvent(elapsedSeconds),
                    runningPlan.metrics.summary(elapsedSeconds));

            if (runningPlan.future.isDone()) {
                store.complete(id);
                runningPlans.remove(id);
            }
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
     * collector, the future that completes when its execution finishes, and
     * when it started (for computing elapsed seconds on each tick).
     */
    private static class RunningPlan {
        private final TestPlanMetrics metrics;
        private final CompletableFuture<Void> future;
        private final Instant startedAt;

        RunningPlan(TestPlanMetrics metrics, CompletableFuture<Void> future, Instant startedAt) {
            this.metrics = metrics;
            this.future = future;
            this.startedAt = startedAt;
        }
    }
}
