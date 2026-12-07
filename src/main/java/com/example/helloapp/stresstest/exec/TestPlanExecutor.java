package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import io.reactivex.Completable;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Executes a whole test plan: every {@link ThreadGroup} is started at once
 * and runs concurrently with the others. Metrics for events sharing a name
 * are combined via {@link TestPlanMetrics#forEvent(String)}.
 */
@Component
public class TestPlanExecutor {

    static final int MAX_THREADS_PER_THREAD_GROUP = 200;

    private final KafkaEventSender sender;

    public TestPlanExecutor(KafkaEventSender sender) {
        this.sender = sender;
    }

    /**
     * Returns a {@link Completable} that, once subscribed, starts every
     * thread group. It completes once every thread group's runner has
     * completed - i.e. once every worker has stopped and every send has had
     * its outcome recorded (subject to {@link ThreadGroupRunner}'s drain
     * timeout), so metrics read after it completes are final.
     */
    public Completable execute(TestPlanRequest plan, TestPlanMetrics metrics) {
        List<Completable> groupCompletables = new ArrayList<>();
        for (ThreadGroup group : plan.getThreadGroups()) {
            groupCompletables.add(new ThreadGroupRunner(sender, MAX_THREADS_PER_THREAD_GROUP).run(group, metrics));
        }
        return groupCompletables.isEmpty()
                ? Completable.complete()
                : Completable.mergeArrayDelayError(groupCompletables.toArray(new Completable[0]));
    }
}
