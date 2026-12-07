package com.example.helloapp.stresstest.scheduler;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.exec.TestPlanExecutor;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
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

    private static TestPlanStore buildStore() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(
                redis.getHost(), redis.getMappedPort(6379));
        LettuceConnectionFactory connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        StringRedisTemplate redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        return new TestPlanStore(redisTemplate);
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
