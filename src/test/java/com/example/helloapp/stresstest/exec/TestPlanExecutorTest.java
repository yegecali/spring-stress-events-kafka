package com.example.helloapp.stresstest.exec;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.generated.model.stresstest.RampStage;
import com.example.helloapp.generated.model.stresstest.TestPlanRequest;
import com.example.helloapp.generated.model.stresstest.ThreadGroup;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.metrics.EventMetricsSnapshot;
import com.example.helloapp.stresstest.metrics.TestPlanMetrics;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class TestPlanExecutorTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Test
    void runningATinyPlanSendsEventsAndRecordsMetrics() throws Exception {
        KafkaEventSender sender = new KafkaEventSender(buildTemplate(kafka.getBootstrapServers()));
        TestPlanExecutor executor = new TestPlanExecutor(sender);
        TestPlanMetrics metrics = new TestPlanMetrics();

        RampStage stage = new RampStage(2, 0, 0, 1, 0); // 2 threads, instant up, 1s hold, instant down
        KafkaEvent event = new KafkaEvent("smoke", "smoke-topic", "{}");
        ThreadGroup group = new ThreadGroup("g1", List.of(event), List.of(stage));
        TestPlanRequest plan = new TestPlanRequest().threadGroups(List.of(group));

        executor.execute(plan, metrics).get(10, TimeUnit.SECONDS);

        // Sends are async: the executor completes once workers stop issuing sends,
        // but acks can still be in flight, so wait for at least one to land.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            EventMetricsSnapshot snap = metrics.forEvent("smoke").snapshot(1);
            assertThat(snap.getSent()).isGreaterThan(0);
            assertThat(snap.getSuccessful()).isGreaterThan(0);
        });
    }

    @Test
    void sameEventNameAcrossTwoThreadGroupsIsCombined() throws Exception {
        KafkaEventSender sender = new KafkaEventSender(buildTemplate(kafka.getBootstrapServers()));
        TestPlanExecutor executor = new TestPlanExecutor(sender);
        TestPlanMetrics metrics = new TestPlanMetrics();

        // 1 thread, no initial delay, instant up/down, 1s hold (hold is whole seconds)
        ThreadGroup groupA = new ThreadGroup("gA",
                List.of(new KafkaEvent("shared", "shared-topic-a", "{\"from\":\"a\"}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));
        ThreadGroup groupB = new ThreadGroup("gB",
                List.of(new KafkaEvent("shared", "shared-topic-b", "{\"from\":\"b\"}")),
                List.of(new RampStage(1, 0, 0, 1, 0)));
        TestPlanRequest plan = new TestPlanRequest().threadGroups(List.of(groupA, groupB));

        executor.execute(plan, metrics).get(10, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            EventMetricsSnapshot snap = metrics.forEvent("shared").snapshot(1);
            assertThat(snap.getSent()).isGreaterThanOrEqualTo(2);
            assertThat(snap.getSuccessful()).isGreaterThan(0);
        });
        // Both groups' traffic lands in the single "shared" entry; no other entries exist.
        assertThat(metrics.snapshotByEvent(1)).containsOnlyKeys("shared");
    }

    private static KafkaTemplate<String, String> buildTemplate(String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }
}
