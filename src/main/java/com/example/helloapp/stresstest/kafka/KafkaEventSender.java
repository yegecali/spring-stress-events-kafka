package com.example.helloapp.stresstest.kafka;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.stresstest.metrics.EventMetricsRecorder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFutureCallback;

/**
 * Sends a single {@link KafkaEvent} through a {@link KafkaTemplate} and
 * records the outcome (success with latency, or failure) on an
 * {@link EventMetricsRecorder}.
 *
 * <p>{@link #send(KafkaEvent, EventMetricsRecorder)} fires the send
 * asynchronously and returns immediately; the recorder is updated from the
 * Kafka client's callback thread once the ack or failure arrives, so this
 * method never throws on a send failure.
 */
@Component
public class KafkaEventSender {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaEventSender(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(KafkaEvent event, EventMetricsRecorder recorder) {
        long startMillis = System.currentTimeMillis();
        try {
            kafkaTemplate.send(event.getTopic(), event.getKey(), event.getPayload())
                    .addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
                        @Override
                        public void onFailure(Throwable ex) {
                            recorder.recordFailure();
                        }

                        @Override
                        public void onSuccess(SendResult<String, String> result) {
                            recorder.recordSuccess(System.currentTimeMillis() - startMillis);
                        }
                    });
        } catch (RuntimeException ex) {
            // KafkaProducer.send() can throw synchronously (e.g. metadata
            // fetch timing out) rather than failing the returned future, so
            // this catch covers that path too. Either way, send() never
            // propagates the exception to the caller.
            recorder.recordFailure();
        }
    }
}
