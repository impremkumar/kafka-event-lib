package com.prem.kafka.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.prem.kafka.event.autoconfigure.KafkaEventProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Async;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Asynchronous Kafka event publisher with Micrometer metrics.
 *
 * <p>All publishing operations run on the dedicated {@code kafkaEventExecutor} thread pool
 * (configured via {@code kafka-event.async.*}) so they never block the HTTP request thread.
 * This is a pure fire-and-forget publisher: the caller does not need to handle the returned
 * {@link CompletableFuture} — it is used internally for metrics and logging callbacks.
 *
 * <p>Metrics recorded per publish attempt:
 * <ul>
 *   <li>{@code kafka.event.latency} — Timer with tags: event_name, topic, status, application</li>
 *   <li>{@code kafka.event.count} — Counter with tags: event_name, topic, status, application</li>
 * </ul>
 * Additional low-level producer metrics (send rate, byte rate, batch size, error rate)
 * are automatically provided by {@code MicrometerProducerListener} registered on the
 * {@code KafkaTemplate} in {@link com.prem.kafka.event.autoconfigure.KafkaEventAutoConfiguration}.
 *
 * <p>This bean is only created when {@code kafka-event.enabled=true}.
 * It is managed by {@link com.prem.kafka.event.autoconfigure.KafkaEventAutoConfiguration}
 * and must NOT be annotated with {@code @Service} or {@code @Component}.
 */
@Slf4j
@RequiredArgsConstructor
public class KafkaEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaEventProperties properties;
    private final MeterRegistry meterRegistry;
    @Qualifier("kafkaEventObjectMapper")
    private final ObjectMapper objectMapper;

    /**
     * Asynchronously publishes an event to Kafka.
     *
     * <p>This method runs on the {@code kafkaEventExecutor} thread pool.
     * Failures are logged and recorded in metrics but never propagated to the caller.
     *
     * @param eventName the logical name of the event (e.g., "ProfileFetched")
     * @param payload the event data as a key-value map
     * @param schemaVersion the schema version for this event payload
     * @return a CompletableFuture that completes when Kafka acknowledges or fails;
     *         the caller does not need to await this
     */
    @Async("kafkaEventExecutor")
    public CompletableFuture<SendResult<String, String>> publishAsync(
            String eventName,
            Map<String, Object> payload,
            String schemaVersion) {

        Timer.Sample sample = Timer.start(meterRegistry);
        String topic = properties.getTopic();
        String appTag = properties.getApplicationTag();

        try {
            KafkaEventMetadata metadata = KafkaEventMetadata.of(eventName, topic, schemaVersion);
            KafkaEventEnvelope envelope = new KafkaEventEnvelope(metadata, payload);
            String json = objectMapper.writeValueAsString(envelope);

            log.debug("Publishing Kafka event: eventName={}, topic={}, correlationId={}",
                eventName, topic, metadata.correlationId());

            CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(topic, metadata.correlationId(), json).toCompletableFuture();

            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    recordMetrics(sample, eventName, topic, appTag, "FAILURE");
                    log.error("Kafka send failed: eventName={}, topic={}, error={}",
                        eventName, topic, ex.getMessage(), ex);
                } else {
                    recordMetrics(sample, eventName, topic, appTag, "SUCCESS");
                    log.info("Kafka event published: eventName={}, topic={}, partition={}, offset={}",
                        eventName, topic,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                }
            });

            return future;

        } catch (JsonProcessingException e) {
            recordMetrics(sample, eventName, topic, appTag, "SERIALIZATION_ERROR");
            log.error("Failed to serialize Kafka event payload: eventName={}, error={}", eventName, e.getMessage(), e);
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Records Timer and Counter metrics for a single publish attempt.
     * Metrics include the {@code applicationTag} so consuming applications can
     * filter their own events in Prometheus/Grafana dashboards.
     */
    private void recordMetrics(Timer.Sample sample, String eventName, String topic,
                                String appTag, String status) {
        if (!properties.isMetricsEnabled()) {
            return;
        }

        Timer timer = Timer.builder(properties.getLatencyMetricName())
            .tag("event_name", eventName)
            .tag("topic", topic)
            .tag("status", status)
            .tag("application", appTag)
            .register(meterRegistry);
        sample.stop(timer);

        Counter.builder(properties.getCountMetricName())
            .tag("event_name", eventName)
            .tag("topic", topic)
            .tag("status", status)
            .tag("application", appTag)
            .register(meterRegistry)
            .increment();
    }
}
