package com.example.helloapp.stresstest.scheduler;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.exec.TestPlanExecutor;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.EventMetricsSnapshot;
import com.example.helloapp.stresstest.store.TestPlanRecord;
import com.example.helloapp.stresstest.store.TestPlanStore;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class TestPlanSchedulerTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @Test
    void tickClaimsPendingPlanRunsItAndMarksCompleted() throws Exception {
        TestPlanStore store = buildStore();
        TestPlanExecutor executor = new TestPlanExecutor(buildSender());
        TestPlanScheduler scheduler = new TestPlanScheduler(store, executor);

        RampStage stage = new RampStage(1, 0, 0, 1, 0);
        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", "{}")), List.of(stage));
        String id = store.create(new TestPlanRequest().threadGroups(List.of(group)));

        scheduler.tick(); // claims + starts

        assertThat(store.find(id).get().getStatus()).isEqualTo("IN_PROGRESS");
        assertThat(store.find(id).get().getHostname()).isNotBlank();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            scheduler.tick(); // subsequent ticks snapshot metrics / notice completion
            assertThat(store.find(id).get().getStatus()).isEqualTo("COMPLETED");
        });
        assertThat(store.find(id).get().getSummary().getSent()).isGreaterThan(0);
    }

    @Test
    void finishedAtAndRateReflectWhenExecutionEndedNotWhenTheTickNoticedIt() throws Exception {
        TestPlanStore store = buildStore();
        TestPlanScheduler scheduler = new TestPlanScheduler(store, new TestPlanExecutor(buildSender()));

        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0))); // ~1s of traffic
        String id = store.create(new TestPlanRequest().threadGroups(List.of(group)));

        scheduler.tick(); // claims + starts
        Thread.sleep(4_000); // execution ends long before the next tick
        Instant noticedAt = Instant.now();
        scheduler.tick(); // notices completion

        TestPlanRecord record = store.find(id).get();
        assertThat(record.getStatus()).isEqualTo("COMPLETED");
        assertThat(Duration.between(record.getStartedAt(), record.getFinishedAt()))
                .isLessThan(Duration.ofSeconds(3));
        assertThat(record.getFinishedAt()).isBefore(noticedAt.minusSeconds(1));
        // Rate is computed over the ~1-2s the plan actually ran, not the ~4s
        // until the tick noticed it.
        EventMetricsSnapshot summary = record.getSummary();
        assertThat(summary.getSent()).isGreaterThan(0);
        assertThat(summary.getEventsPerSecond()).isGreaterThanOrEqualTo(summary.getSent() / 2.0);
    }

    @Test
    void unrunnablePlansAreCompletedWithoutBlockingOtherPlansInTheSameTick() throws Exception {
        StringRedisTemplate redisTemplate = buildRedisTemplate();
        TestPlanStore store = new TestPlanStore(redisTemplate);
        TestPlanScheduler scheduler = new TestPlanScheduler(store, new TestPlanExecutor(buildSender()));

        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));
        String healthyId = store.create(new TestPlanRequest().threadGroups(List.of(group)));
        // Config that no longer deserializes: store.find() throws.
        String corruptId = store.create(new TestPlanRequest().threadGroups(List.of(group)));
        redisTemplate.opsForValue().set("testplan:" + corruptId + ":config", "{not json");
        // Config that is gone: store.find() returns a record with a null plan.
        String missingConfigId = store.create(new TestPlanRequest().threadGroups(List.of(group)));
        redisTemplate.delete("testplan:" + missingConfigId + ":config");

        scheduler.tick(); // must not throw, whatever order the pending ids come in

        assertThat(store.findPendingIds()).doesNotContain(healthyId, corruptId, missingConfigId);
        assertThat(store.find(missingConfigId).get().getStatus()).isEqualTo("COMPLETED");
        assertThat(redisTemplate.opsForHash().get("testplan:" + corruptId + ":status", "status"))
                .isEqualTo("COMPLETED");
        assertThat(store.find(healthyId).get().getStatus()).isEqualTo("IN_PROGRESS");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            scheduler.tick();
            assertThat(store.find(healthyId).get().getStatus()).isEqualTo("COMPLETED");
        });
        assertThat(store.find(healthyId).get().getSummary().getSent()).isGreaterThan(0);
    }

    @Test
    void planUnderItsMaxInstancesCapIsClaimedAndExecutedNormally() throws Exception {
        TestPlanStore store = buildStore();
        TestPlanScheduler scheduler = new TestPlanScheduler(store, new TestPlanExecutor(buildSender()));

        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));
        String id = store.create(new TestPlanRequest().name("t").threadGroups(List.of(group)).maxInstances(2));

        scheduler.tick(); // only the 1st of up to 2 allowed slots is taken here

        assertThat(store.find(id).get().getStatus()).isEqualTo("IN_PROGRESS");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            scheduler.tick();
            assertThat(store.find(id).get().getStatus()).isEqualTo("COMPLETED");
        });
        assertThat(store.find(id).get().getSummary().getSent()).isGreaterThan(0);
    }

    @Test
    void planWithExhaustedMaxInstancesCapIsNotClaimedOrExecuted() {
        TestPlanStore store = buildStore();
        TestPlanScheduler scheduler = new TestPlanScheduler(store, new TestPlanExecutor(buildSender()));

        ThreadGroup group = new ThreadGroup("g", List.of(new KafkaEvent("e", "t", "{}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));
        String id = store.create(new TestPlanRequest().name("t").threadGroups(List.of(group)).maxInstances(1));
        // Simulate another instance already having taken the plan's one slot.
        assertThat(store.tryClaimSlot(id, 1)).isTrue();

        scheduler.tick();

        // This scheduler's own attempt (the 2nd caller) must not run it: the
        // plan is untouched - still PENDING, no hostname, nothing executing.
        TestPlanRecord record = store.find(id).get();
        assertThat(record.getStatus()).isEqualTo("PENDING");
        assertThat(record.getHostname()).isNull();
    }

    private static TestPlanStore buildStore() {
        return new TestPlanStore(buildRedisTemplate());
    }

    private static StringRedisTemplate buildRedisTemplate() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(
                redis.getHost(), redis.getMappedPort(6379));
        LettuceConnectionFactory connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        StringRedisTemplate redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        return redisTemplate;
    }

    private static KafkaEventSender buildSender() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
        return new KafkaEventSender(template);
    }
}
