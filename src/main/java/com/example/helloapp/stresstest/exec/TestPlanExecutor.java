package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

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
     * Starts every thread group and returns immediately. The returned future
     * completes once every thread group's runner has completed - i.e. once
     * every worker has stopped and every send has had its outcome recorded
     * (subject to {@link ThreadGroupRunner}'s drain timeout), so metrics read
     * after it completes are final.
     */
    public CompletableFuture<Void> execute(TestPlanRequest plan, TestPlanMetrics metrics) {
        List<CompletableFuture<Void>> groupFutures = new ArrayList<>();
        for (ThreadGroup group : plan.getThreadGroups()) {
            groupFutures.add(new ThreadGroupRunner(sender, MAX_THREADS_PER_THREAD_GROUP).run(group, metrics));
        }
        return CompletableFuture.allOf(groupFutures.toArray(new CompletableFuture[0]));
    }
}
