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
}
