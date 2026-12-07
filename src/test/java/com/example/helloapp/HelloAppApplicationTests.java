package com.example.helloapp;

import com.example.helloapp.stresstest.api.TestPlanController;
import com.example.helloapp.stresstest.exec.TestPlanExecutor;
import com.example.helloapp.stresstest.kafka.KafkaEventSender;
import com.example.helloapp.stresstest.scheduler.TestPlanScheduler;
import com.example.helloapp.stresstest.store.TestPlanStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Boots the full application context (no mocked beans) to prove the whole
 * bean graph wires up - e.g. that {@link TestPlanScheduler}'s collaborators
 * are all real Spring beans. A real Redis is provided so the scheduler's
 * first {@code @Scheduled} tick at startup runs against a live store instead
 * of logging connection errors; Kafka is never contacted because no plan is
 * submitted.
 */
@SpringBootTest
@Testcontainers
class HelloAppApplicationTests {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.redis.host", redis::getHost);
        registry.add("spring.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired
    ApplicationContext context;

    @Test
    void contextLoadsWithAllStressTestBeansWired() {
        assertThat(context.getBean(TestPlanController.class)).isNotNull();
        assertThat(context.getBean(TestPlanStore.class)).isNotNull();
        assertThat(context.getBean(KafkaEventSender.class)).isNotNull();
        assertThat(context.getBean(TestPlanExecutor.class)).isNotNull();
        assertThat(context.getBean(TestPlanScheduler.class)).isNotNull();
    }
}
