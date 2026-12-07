package com.example.helloapp.stresstest.store;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class TestPlanStoreTest {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private static TestPlanStore buildStore() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(
                redis.getHost(), redis.getMappedPort(6379));
        LettuceConnectionFactory connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        StringRedisTemplate redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        return new TestPlanStore(redisTemplate);
    }

    private static ThreadGroup minimalThreadGroup() {
        return new ThreadGroup("tg1",
                List.of(new KafkaEvent("test", "topic-a", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));
    }

    @Test
    void createThenClaimThenCompleteTransitionsStatus() {
        TestPlanStore store = buildStore();
        TestPlanRequest plan = new TestPlanRequest().name("t").threadGroups(List.of(minimalThreadGroup()));

        String id = store.create(plan);
        assertThat(store.findPendingIds()).contains(id);
        assertThat(store.find(id).get().getStatus()).isEqualTo("PENDING");

        store.claim(id, "pod-1");
        assertThat(store.findPendingIds()).doesNotContain(id);
        assertThat(store.find(id).get().getStatus()).isEqualTo("IN_PROGRESS");
        assertThat(store.find(id).get().getHostname()).isEqualTo("pod-1");

        store.complete(id);
        assertThat(store.find(id).get().getStatus()).isEqualTo("COMPLETED");
    }

    @Test
    void findUnknownIdReturnsEmpty() {
        TestPlanStore store = buildStore();
        assertThat(store.find("does-not-exist")).isEmpty();
    }

    @Test
    void incrementClaimCountCountsUpOneByOne() {
        TestPlanStore store = buildStore();
        String id = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));

        assertThat(store.incrementClaimCount(id)).isEqualTo(1L);
        assertThat(store.incrementClaimCount(id)).isEqualTo(2L);
        assertThat(store.incrementClaimCount(id)).isEqualTo(3L);
    }

    @Test
    void incrementClaimCountsAreIndependentPerPlan() {
        TestPlanStore store = buildStore();
        String idA = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));
        String idB = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));

        assertThat(store.incrementClaimCount(idA)).isEqualTo(1L);
        assertThat(store.incrementClaimCount(idA)).isEqualTo(2L);
        // idB's own counter starts fresh, unaffected by idA's.
        assertThat(store.incrementClaimCount(idB)).isEqualTo(1L);
    }

    @Test
    void incrementClaimCountIsAtomicUnderConcurrentCallersInThisProcess() throws Exception {
        // This proves no two callers ever observe/return the same count (the
        // values 1..callers each appear exactly once) when racing within
        // this one JVM. It does NOT by itself prove cross-process safety -
        // that guarantee comes from Redis's INCR being a single atomic
        // command on the server, executed one at a time for any number of
        // clients, local or remote, which is what every caller of
        // incrementClaimCount actually relies on.
        TestPlanStore store = buildStore();
        String id = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));
        int callers = 10;

        ExecutorService pool = Executors.newFixedThreadPool(callers);
        try {
            List<Callable<Long>> tasks = IntStream.range(0, callers)
                    .<Callable<Long>>mapToObj(i -> () -> store.incrementClaimCount(id))
                    .collect(java.util.stream.Collectors.toList());
            List<Future<Long>> futures = pool.invokeAll(tasks);

            List<Long> counts = new java.util.ArrayList<>();
            for (Future<Long> future : futures) {
                counts.add(future.get());
            }
            assertThat(counts).containsExactlyInAnyOrderElementsOf(
                    LongStream.rangeClosed(1, callers).boxed().collect(java.util.stream.Collectors.toList()));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void markClaimedSetsStatusWithoutTouchingThePendingSet() {
        TestPlanStore store = buildStore();
        String id = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));

        store.markClaimed(id, "pod-1");

        assertThat(store.find(id).get().getStatus()).isEqualTo("IN_PROGRESS");
        assertThat(store.find(id).get().getHostname()).isEqualTo("pod-1");
        assertThat(store.findPendingIds()).contains(id); // still pending - unlike claim()
    }

    @Test
    void removeFromPendingIsIdempotent() {
        TestPlanStore store = buildStore();
        String id = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));

        store.removeFromPending(id);
        assertThat(store.findPendingIds()).doesNotContain(id);

        store.removeFromPending(id); // calling it again must not throw
        assertThat(store.findPendingIds()).doesNotContain(id);
    }
}
