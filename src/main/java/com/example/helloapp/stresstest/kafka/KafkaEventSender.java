package com.example.helloapp.stresstest.kafka;

import com.example.helloapp.generated.model.stresstest.KafkaEvent;
import com.example.helloapp.stresstest.metrics.EventMetricsRecorder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Sends a single {@link KafkaEvent} through a {@link KafkaTemplate} and
 * records the outcome (success with latency, or failure) on an
 * {@link EventMetricsRecorder}.
 *
 * <p>{@link #send(KafkaEvent, EventMetricsRecorder)} fires the send
 * asynchronously; the recorder is updated from the Kafka client's callback
 * thread once the ack or failure arrives. The returned future completes
 * <em>after</em> that outcome has been recorded, so a caller can wait on it
 * to apply backpressure (at most one outstanding send per worker) and to
 * know that the send's metrics are final.
 *
 * <p>This method never throws on a send failure, and the returned future
 * always completes <em>normally</em> - for successes and failures alike -
 * since failures are already accounted for via
 * {@link EventMetricsRecorder#recordFailure()}.
 */
@Component
public class KafkaEventSender {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaEventSender(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<Void> send(KafkaEvent event, EventMetricsRecorder recorder) {
        CompletableFuture<Void> outcomeRecorded = new CompletableFuture<>();
        long startNanos = System.nanoTime();
        try {
            kafkaTemplate.send(event.getTopic(), event.getKey(), event.getPayload())
                    .addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
                        @Override
                        public void onFailure(Throwable ex) {
                            try {
                                recorder.recordFailure();
                            } finally {
                                outcomeRecorded.complete(null);
                            }
                        }

                        @Override
                        public void onSuccess(SendResult<String, String> result) {
                            try {
                                recorder.recordSuccess(
                                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
                            } finally {
                                outcomeRecorded.complete(null);
                            }
                        }
                    });
        } catch (RuntimeException ex) {
            // KafkaProducer.send() can throw synchronously (e.g. metadata
            // fetch timing out) rather than failing the returned future, so
            // this catch covers that path too. Either way, send() never
            // propagates the exception to the caller.
            recorder.recordFailure();
            outcomeRecorded.complete(null);
        }
        return outcomeRecorded;
    }
}
