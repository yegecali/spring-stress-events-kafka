package com.example.helloapp.stresstest.kafka;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.stresstest.metrics.EventMetricsRecorder;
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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class KafkaEventSenderTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Test
    void successfulSendRecordsSuccessWithLatency() throws Exception {
        KafkaTemplate<String, String> template = buildHealthyTemplate(kafka.getBootstrapServers());
        KafkaEventSender sender = new KafkaEventSender(template);
        EventMetricsRecorder recorder = new EventMetricsRecorder();
        KafkaEvent event = new KafkaEvent("test", "topic-a", "{}");

        sender.send(event, recorder);

        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(recorder.snapshot(1).getSuccessful()).isEqualTo(1));
    }

    @Test
    void sendToUnreachableBrokerRecordsFailureWithoutThrowing() {
        KafkaTemplate<String, String> brokenTemplate = buildUnreachableTemplate("localhost:1");
        KafkaEventSender sender = new KafkaEventSender(brokenTemplate);
        EventMetricsRecorder recorder = new EventMetricsRecorder();
        KafkaEvent event = new KafkaEvent("test", "topic-a", "{}");

        assertThatCode(() -> sender.send(event, recorder)).doesNotThrowAnyException();
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(recorder.snapshot(1).getFailed()).isEqualTo(1));
    }

    private static KafkaTemplate<String, String> buildHealthyTemplate(String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    /**
     * Builds a template pointed at a closed/unreachable port, with short
     * request/delivery timeouts and no retries, so a send fails quickly
     * instead of blocking for the default multi-minute delivery timeout.
     */
    private static KafkaTemplate<String, String> buildUnreachableTemplate(String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 3000);
        props.put(ProducerConfig.RETRIES_CONFIG, 0);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }
}
