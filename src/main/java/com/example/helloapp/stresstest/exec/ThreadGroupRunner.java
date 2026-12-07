package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import com.example.helloapp.stresstest.schedule.RampStageScheduler;
import com.example.helloapp.stresstest.schedule.WorkerWindow;
import io.reactivex.Completable;
import io.reactivex.Scheduler;
import io.reactivex.schedulers.Schedulers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs a single {@link ThreadGroup}: every {@link RampStage} of the group runs
 * independently and concurrently (stages never wait for each other), each with
 * its own thread pool. Every worker of a stage sleeps until its own start
 * offset, then sends the group's events in order, repeating the sequence until
 * its own stop offset is reached. All offsets are relative to a single instant
 * captured when the Completable returned by {@link #run} is subscribed to
 * (every caller in this codebase does so immediately).
 *
 * <p>Each worker has at most one outstanding (unacknowledged) send at a time:
 * after every send it waits for that send's outcome to be recorded before
 * issuing the next one, so the configured thread count genuinely bounds the
 * concurrency offered to Kafka. The wait never extends past the worker's stop
 * offset; a send still unacknowledged at that point is left in flight and
 * drained (see {@link #run}).
 *
 * <p>If a stage sets {@link RampStage#getTargetEventsPerSecond()}, each of
 * its workers additionally sleeps a fixed delay
 * ({@code startThreads * 1000 / targetEventsPerSecond} ms) after each send
 * completes, so the stage's {@code startThreads} workers together approach
 * that target rate instead of sending as fast as possible (the default when
 * the field is absent) - the same role JMeter's Constant Throughput Timer
 * plays, scoped to one stage instead of a whole test plan.
 *
 * <p>Concurrency is expressed with RxJava2 {@link Completable}s: each worker
 * is one {@code Completable} subscribed on a dedicated per-stage thread pool
 * (wrapped as a {@link Scheduler} via {@link Schedulers#from}), stages and
 * workers are combined with {@link Completable#mergeArrayDelayError}, and the
 * per-worker backpressure wait uses {@link Completable#blockingAwait(long,
 * TimeUnit)}. The underlying thread pools are plain {@link ExecutorService}s
 * (platform threads, per the project's Java 11 constraint - no virtual
 * threads) - RxJava2 schedules work on them, it doesn't replace them.
 */
public class ThreadGroupRunner {

    private static final Logger log = LoggerFactory.getLogger(ThreadGroupRunner.class);

    /**
     * Upper bound on how long {@link #run}'s Completable waits, after the
     * last worker stops, for still-in-flight sends to be acknowledged.
     * Slightly above Kafka's default {@code delivery.timeout.ms} (120s), by
     * which time the producer guarantees every send's callback has fired.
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
     * Returns a {@link Completable} that, once subscribed, starts the
     * group's workers. It completes once every worker of every stage in the
     * group has stopped <em>and</em> every send they issued has had its
     * outcome recorded (or the drain timeout has elapsed, in which case a
     * warning is logged), so metrics read after it completes are final.
     *
     * <p>The whole setup (capturing the group's start instant, creating each
     * stage's thread pool, computing worker windows) is wrapped in
     * {@link Completable#defer}, so it only happens - fresh, every time -
     * once something actually subscribes, rather than when this method is
     * called. Every caller in this codebase subscribes immediately (there is
     * no gap where "should be running" and "is running" diverge), and this
     * also makes the returned Completable safe to subscribe to more than
     * once: each subscription gets its own start instant, pools and worker
     * windows, instead of a second subscriber racing or hanging against
     * state a first subscription already consumed (e.g. already-shut-down
     * stage pools).
     */
    public Completable run(ThreadGroup group, TestPlanMetrics metrics) {
        return Completable.defer(() -> {
            final long groupStartMillis = System.currentTimeMillis();
            final List<KafkaEvent> events = List.copyOf(group.getEvents());
            final Queue<Completable> inFlightAtStop = new ConcurrentLinkedQueue<>();

            List<Completable> stageCompletables = new ArrayList<>();
            int stageIndex = 0;
            for (RampStage stage : group.getStages()) {
                stageCompletables.add(runStage(group.getName(), stageIndex++, stage, events, metrics,
                        groupStartMillis, inFlightAtStop));
            }

            Completable workersStopped = stageCompletables.isEmpty()
                    ? Completable.complete()
                    : Completable.mergeArrayDelayError(stageCompletables.toArray(new Completable[0]));

            return workersStopped
                    .onErrorResumeNext(error ->
                            drain(group.getName(), inFlightAtStop).andThen(Completable.error(error)))
                    .andThen(Completable.defer(() -> drain(group.getName(), inFlightAtStop)));
        });
    }

    private Completable drain(String groupName, Queue<Completable> inFlight) {
        if (inFlight.isEmpty()) {
            return Completable.complete();
        }
        int count = inFlight.size();
        return Completable.mergeArrayDelayError(inFlight.toArray(new Completable[0]))
                .timeout(drainTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .doOnError(error -> log.warn("Thread group '{}': not all of its {} in-flight send(s) were "
                        + "acknowledged within {}; proceeding anyway, so its final metrics may undercount",
                        groupName, count, drainTimeout))
                .onErrorComplete();
    }

    private Completable runStage(String groupName, int stageIndex, RampStage stage,
                                  List<KafkaEvent> events, TestPlanMetrics metrics,
                                  long groupStartMillis, Queue<Completable> inFlightAtStop) {
        List<WorkerWindow> windows = RampStageScheduler.computeWorkerWindows(stage);
        if (windows.isEmpty()) {
            return Completable.complete();
        }

        int poolSize = Math.min(windows.size(), maxThreadsPerThreadGroup);
        ExecutorService pool = Executors.newFixedThreadPool(poolSize,
                namedDaemonThreads("stress-" + groupName + "-stage" + stageIndex + "-worker-"));
        Scheduler scheduler = Schedulers.from(pool);
        Long paceDelayMillis = computePaceDelayMillis(stage);

        List<Completable> workers = new ArrayList<>(windows.size());
        for (WorkerWindow window : windows) {
            workers.add(Completable
                    .fromAction(() -> runWorker(window, events, metrics, groupStartMillis, inFlightAtStop,
                            paceDelayMillis))
                    .subscribeOn(scheduler));
        }

        return Completable.mergeArrayDelayError(workers.toArray(new Completable[0]))
                .doFinally(pool::shutdown);
    }

    private void runWorker(WorkerWindow window, List<KafkaEvent> events, TestPlanMetrics metrics,
                           long groupStartMillis, Queue<Completable> inFlightAtStop, Long paceDelayMillis) {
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
                Completable outcome = sender.send(event, metrics.forEvent(event.getEventName()));
                if (!awaitOutcome(outcome, stopAt)) {
                    inFlightAtStop.add(outcome);
                    return;
                }
                if (paceDelayMillis != null && !pace(paceDelayMillis, stopAt)) {
                    return;
                }
            }
        }
    }

    /**
     * Sleeps up to {@code delayMillis} to pace this worker toward its
     * stage's target rate, but never past {@code stopAt}.
     *
     * @return {@code true} if the worker should send its next event;
     * {@code false} if its stop offset has been reached (or it was
     * interrupted) and it must stop now instead.
     */
    private static boolean pace(long delayMillis, long stopAt) {
        long remainingMillis = Math.min(delayMillis, Math.max(stopAt - System.currentTimeMillis(), 0));
        if (remainingMillis > 0) {
            try {
                Thread.sleep(remainingMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return System.currentTimeMillis() < stopAt;
    }

    /**
     * @return the delay, in milliseconds, a worker of this stage should
     * sleep after each send so that its {@code startThreads} workers
     * together approach {@code targetEventsPerSecond}; {@code null} if the
     * stage has no target rate (send as fast as possible, the default).
     */
    private static Long computePaceDelayMillis(RampStage stage) {
        Double target = stage.getTargetEventsPerSecond();
        if (target == null || target <= 0) {
            return null;
        }
        return Math.round(stage.getStartThreads() * 1000.0 / target);
    }

    /**
     * Waits for {@code outcome}, but no later than {@code stopAt}.
     *
     * @return {@code true} if the outcome was recorded and the worker may send
     * its next event; {@code false} if the worker must stop now (its stop
     * offset was reached, or it was interrupted) with the send still in flight.
     */
    private static boolean awaitOutcome(Completable outcome, long stopAt) {
        long remainingMillis = Math.max(stopAt - System.currentTimeMillis(), 0);
        try {
            return outcome.blockingAwait(remainingMillis, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            if (e.getCause() instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // KafkaEventSender's Completables always complete normally; if
            // one ever errors, there is nothing more this worker can do with
            // it, so it stops, same as a timeout.
            return false;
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
