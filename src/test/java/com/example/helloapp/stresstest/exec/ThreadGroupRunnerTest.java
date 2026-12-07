package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.EventMetricsRecorder;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import io.reactivex.Completable;
import io.reactivex.subjects.CompletableSubject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Exercises {@link ThreadGroupRunner}'s per-worker backpressure and its
 * drain of in-flight sends, against a fake sender whose acknowledgements
 * arrive after a controlled delay (or never).
 */
class ThreadGroupRunnerTest {

    private final ScheduledExecutorService ackScheduler = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    void shutdown() {
        ackScheduler.shutdownNow();
    }

    @Test
    void eachWorkerWaitsForTheAckBeforeSendingItsNextEvent() {
        SlowAckSender sender = new SlowAckSender(ackScheduler, 100);
        TestPlanMetrics metrics = new TestPlanMetrics();
        // 2 workers, both start immediately, 1s hold, instant shutdown.
        ThreadGroup group = new ThreadGroup("g",
                List.of(new KafkaEvent("e1", "t", "{}"), new KafkaEvent("e2", "t", "{}")),
                List.of(new RampStage(2, 0, 0, 1, 0)));

        assertThat(new ThreadGroupRunner(sender, 200).run(group, metrics).blockingAwait(10, TimeUnit.SECONDS))
                .isTrue();

        // Never more unacknowledged sends than workers...
        assertThat(sender.maxOutstanding.get()).isLessThanOrEqualTo(2);
        // ...so with 100ms acks, 2 workers for ~1s issue roughly 20 sends,
        // not the thousands a fire-and-forget loop would.
        assertThat(sender.issued.get()).isBetween(2, 30);
    }

    @Test
    void runCompletesOnlyAfterEverySendHasItsOutcomeRecorded() {
        // 700ms acks with a 1s hold: the worker's 2nd send is still in flight
        // when it reaches its stop time.
        SlowAckSender sender = new SlowAckSender(ackScheduler, 700);
        TestPlanMetrics metrics = new TestPlanMetrics();
        ThreadGroup group = new ThreadGroup("g",
                List.of(new KafkaEvent("e", "t", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));

        assertThat(new ThreadGroupRunner(sender, 200).run(group, metrics).blockingAwait(10, TimeUnit.SECONDS))
                .isTrue();

        // No waiting/awaitility: once run()'s Completable is done, metrics are final.
        assertThat(sender.issued.get()).isGreaterThanOrEqualTo(2);
        assertThat(sender.acked.get()).isEqualTo(sender.issued.get());
        assertThat(metrics.forEvent("e").snapshot(1).getSent()).isEqualTo(sender.issued.get());
    }

    @Test
    void targetEventsPerSecondPacesWorkersInsteadOfSendingAsFastAsPossible() {
        SlowAckSender sender = new SlowAckSender(ackScheduler, 0); // instant acks: pacing alone governs the rate
        TestPlanMetrics metrics = new TestPlanMetrics();
        // 2 workers, 2s hold, targeting 10 events/sec in total -> each worker
        // paces itself to 1 send every (2 * 1000 / 10) = 200ms, so ~10/worker
        // over 2s, ~20 total - far below what instant acks would otherwise
        // allow (the unpaced tests above see dozens per second per worker).
        RampStage stage = new RampStage(2, 0, 0, 2, 0).targetEventsPerSecond(10.0);
        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", "{}")), List.of(stage));

        assertThat(new ThreadGroupRunner(sender, 200).run(group, metrics).blockingAwait(10, TimeUnit.SECONDS))
                .isTrue();

        assertThat(sender.issued.get()).isBetween(15, 25);
    }

    @Test
    void drainGivesUpAfterItsTimeoutWhenAnAckNeverArrives() {
        SlowAckSender sender = new SlowAckSender(ackScheduler, -1); // never acks
        ThreadGroup group = new ThreadGroup("g",
                List.of(new KafkaEvent("e", "t", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));

        long start = System.nanoTime();
        assertThat(new ThreadGroupRunner(sender, 200, Duration.ofMillis(500))
                .run(group, new TestPlanMetrics()).blockingAwait(10, TimeUnit.SECONDS))
                .isTrue();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        // 1s hold + 0.5s drain cap, with slack - but nowhere near the 10s limit.
        assertThat(elapsedMillis).isBetween(1_000L, 5_000L);
        assertThat(sender.issued.get()).isEqualTo(1);
    }

    /**
     * Fake sender: records a success and completes the returned Completable
     * {@code ackDelayMillis} after each send (or never, if negative), and
     * tracks how many sends are outstanding at once.
     */
    private static class SlowAckSender extends KafkaEventSender {
        private final ScheduledExecutorService ackScheduler;
        private final long ackDelayMillis;
        final AtomicInteger issued = new AtomicInteger();
        final AtomicInteger acked = new AtomicInteger();
        final AtomicInteger outstanding = new AtomicInteger();
        final AtomicInteger maxOutstanding = new AtomicInteger();

        SlowAckSender(ScheduledExecutorService ackScheduler, long ackDelayMillis) {
            super(null);
            this.ackScheduler = ackScheduler;
            this.ackDelayMillis = ackDelayMillis;
        }

        @Override
        public Completable send(KafkaEvent event, EventMetricsRecorder recorder) {
            issued.incrementAndGet();
            int now = outstanding.incrementAndGet();
            maxOutstanding.accumulateAndGet(now, Math::max);

            CompletableSubject outcome = CompletableSubject.create();
            if (ackDelayMillis >= 0) {
                ackScheduler.schedule(() -> {
                    recorder.recordSuccess(ackDelayMillis);
                    outstanding.decrementAndGet();
                    acked.incrementAndGet();
                    outcome.onComplete();
                }, ackDelayMillis, TimeUnit.MILLISECONDS);
            }
            return outcome;
        }
    }
}
