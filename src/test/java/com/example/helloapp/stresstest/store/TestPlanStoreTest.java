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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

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
    void tryClaimSlotAllowsOnlyTheFirstMaxInstancesCallers() {
        TestPlanStore store = buildStore();
        String id = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));

        assertThat(store.tryClaimSlot(id, 2)).isTrue();  // 1st caller
        assertThat(store.tryClaimSlot(id, 2)).isTrue();  // 2nd caller
        assertThat(store.tryClaimSlot(id, 2)).isFalse(); // 3rd caller: over the cap
        assertThat(store.tryClaimSlot(id, 2)).isFalse(); // 4th caller: still over
    }

    @Test
    void tryClaimSlotCountsAreIndependentPerPlan() {
        TestPlanStore store = buildStore();
        String idA = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));
        String idB = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));

        assertThat(store.tryClaimSlot(idA, 1)).isTrue();
        assertThat(store.tryClaimSlot(idA, 1)).isFalse();
        // idB's own counter starts fresh, unaffected by idA's.
        assertThat(store.tryClaimSlot(idB, 1)).isTrue();
    }

    @Test
    void tryClaimSlotIsSafeUnderRealConcurrentCallers() throws Exception {
        TestPlanStore store = buildStore();
        String id = store.create(new TestPlanRequest().threadGroups(List.of(minimalThreadGroup())));
        int maxInstances = 3;
        int callers = 10;

        ExecutorService pool = Executors.newFixedThreadPool(callers);
        try {
            List<Callable<Boolean>> tasks = IntStream.range(0, callers)
                    .<Callable<Boolean>>mapToObj(i -> () -> store.tryClaimSlot(id, maxInstances))
                    .collect(java.util.stream.Collectors.toList());
            List<Future<Boolean>> futures = pool.invokeAll(tasks);

            AtomicInteger grantedCount = new AtomicInteger();
            for (Future<Boolean> future : futures) {
                if (future.get()) {
                    grantedCount.incrementAndGet();
                }
            }
            // Exactly maxInstances callers get a slot, no matter how their
            // calls interleave - the cap is enforced by Redis's atomic INCR,
            // not by any ordering this test controls.
            assertThat(grantedCount.get()).isEqualTo(maxInstances);
        } finally {
            pool.shutdownNow();
        }
    }
}
