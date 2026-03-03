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
import java.util.concurrent.TimeUnit;

/**
 * Asynchronous Kafka event publisher with Micrometer metrics and structured Splunk-ready logging.
 *
 * <p>All publishing operations run on the dedicated {@code kafkaEventExecutor} thread pool
 * (configured via {@code kafka-event.async.*}) so they never block the HTTP request thread.
 * This is a pure fire-and-forget publisher: the caller does not need to handle the returned
 * {@link CompletableFuture} — it is used internally for metrics and logging callbacks.
 *
 * <p><b>Structured log events emitted (Splunk-indexed fields):</b>
 * <ul>
 *   <li>{@code KAFKA_EVENT_SUBMIT}  — event accepted, about to call kafkaTemplate.send()</li>
 *   <li>{@code KAFKA_EVENT_SUCCESS} — Kafka broker acknowledged; includes latency_ms, partition, offset</li>
 *   <li>{@code KAFKA_EVENT_FAILURE} — Kafka send failed; includes latency_ms and error message</li>
 *   <li>{@code KAFKA_SERIALIZATION_FAILURE} — JSON serialization failed before any network call</li>
 * </ul>
 *
 * <p><b>Failure file logging:</b> When a send or serialization failure occurs, the full event
 * payload is written to a dedicated failure log file via {@link KafkaFailureFileLogger}.
 * This ensures no payload is silently lost even if Kafka is unavailable.
 *
 * <p><b>Metrics recorded per publish attempt:</b>
 * <ul>
 *   <li>{@code kafka.event.latency} — Timer with tags: event_name, topic, status, application</li>
 *   <li>{@code kafka.event.count}   — Counter with tags: event_name, topic, status, application</li>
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
    private final KafkaFailureFileLogger failureFileLogger;

    /**
     * Asynchronously publishes an event to Kafka.
     *
     * <p>This method runs on the {@code kafkaEventExecutor} thread pool.
     * Failures are logged (main log + failure file), recorded in metrics, but never
     * propagated to the caller. The fire-and-forget contract is always honoured.
     *
     * @param eventName     the logical name of the event (e.g., "ProfileFetched")
     * @param payload       the event data as a key-value map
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

        KafkaEventMetadata metadata = KafkaEventMetadata.of(eventName, topic, schemaVersion);
        String correlationId = metadata.correlationId();

        try {
            KafkaEventEnvelope envelope = new KafkaEventEnvelope(metadata, payload);
            String json = objectMapper.writeValueAsString(envelope);

            log.info("KAFKA_EVENT_SUBMIT eventName={} topic={} correlationId={} application={} thread={}",
                eventName, topic, correlationId, appTag, Thread.currentThread().getName());

            // Capture nanos after serialization — measures only the network/broker round-trip
            long sendStartNanos = System.nanoTime();

            CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(topic, correlationId, json).toCompletableFuture();

            future.whenComplete((result, ex) -> {
                long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sendStartNanos);
                if (ex != null) {
                    recordMetrics(sample, eventName, topic, appTag, "FAILURE");
                    log.error("KAFKA_EVENT_FAILURE eventName={} topic={} correlationId={} latency_ms={} application={} error={}",
                        eventName, topic, correlationId, latencyMs, appTag, ex.getMessage(), ex);
                    // Write full payload to failure file for recovery
                    failureFileLogger.logSendFailure(eventName, topic, correlationId, json, ex);
                } else {
                    recordMetrics(sample, eventName, topic, appTag, "SUCCESS");
                    log.info("KAFKA_EVENT_SUCCESS eventName={} topic={} correlationId={} latency_ms={} partition={} offset={} application={}",
                        eventName, topic, correlationId, latencyMs,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        appTag);
                }
            });

            return future;

        } catch (JsonProcessingException e) {
            recordMetrics(sample, eventName, topic, appTag, "SERIALIZATION_ERROR");
            log.error("KAFKA_SERIALIZATION_FAILURE eventName={} topic={} correlationId={} application={} error={}",
                eventName, topic, correlationId, appTag, e.getMessage(), e);
            // Write raw payload map to failure file (JSON not available since serialization failed)
            failureFileLogger.logSerializationFailure(eventName, topic, correlationId, payload, e);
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
