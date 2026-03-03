package com.prem.kafka.event;

import com.prem.kafka.event.autoconfigure.KafkaEventProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.Map;

/**
 * Always-present facade for Kafka event publishing.
 *
 * <p>This bean is created unconditionally by
 * {@link com.prem.kafka.event.autoconfigure.KafkaEventAutoConfiguration},
 * making it safe to inject into any component regardless of whether Kafka is enabled.
 * When Kafka is disabled ({@code kafka-event.enabled=false}) or the publisher is
 * unavailable, all publish calls are <b>silent no-ops</b>.
 *
 * <p>Exceptions are caught and logged — they are never propagated to the caller.
 * This guarantees that Kafka failures have zero impact on HTTP response latency
 * or correctness (fire-and-forget semantics).
 *
 * <p>Typical usage via {@code WorkflowResult.andPublishEvent()}:
 * <pre>
 * workflowPipeline.mapToUI(...)
 *     .andPublishEvent("OrderPlaced", ReflectionEventMapper.INSTANCE);
 * </pre>
 */
@Slf4j
public class KafkaEventPublishingService {

    /**
     * Injected when {@code kafka-event.enabled=true} and the {@link KafkaEventPublisher}
     * bean is present in the Spring context. Remains {@code null} when Kafka is disabled.
     */
    @Autowired(required = false)
    private KafkaEventPublisher publisher;

    private final KafkaEventProperties properties;

    public KafkaEventPublishingService(KafkaEventProperties properties) {
        this.properties = properties;
    }

    /**
     * Maps {@code data} via the provided {@link EventMapper} and publishes the event
     * to Kafka if publishing is enabled and the publisher is available.
     *
     * <p>This is a fire-and-forget call — it returns immediately without waiting for
     * Kafka acknowledgment. All exceptions are swallowed to protect the caller.
     *
     * @param eventName the logical event name (e.g., "ProfileFetched", "OrderPlaced")
     * @param data the source domain object to map into the event payload
     * @param mapper the mapping strategy to apply to {@code data}
     * @param <T> the type of the source data object
     */
    public <T> void publishIfEnabled(String eventName, T data, EventMapper<T> mapper) {
        if (!properties.isEnabled() || publisher == null) {
            log.info("KAFKA_EVENT_SKIPPED eventName={} reason={}",
                eventName, !properties.isEnabled() ? "kafka-disabled" : "publisher-unavailable");
            return;
        }

        try {
            Map<String, Object> payload = mapper.map(data);
            String schemaVersion = mapper.schemaVersion();

            // Fire-and-forget: the returned CompletableFuture is not awaited here.
            // Metrics and logging happen inside KafkaEventPublisher.publishAsync() callbacks.
            publisher.publishAsync(eventName, payload, schemaVersion);

            log.info("KAFKA_EVENT_ENQUEUED eventName={} dataType={} schemaVersion={}",
                eventName, data != null ? data.getClass().getSimpleName() : "null", schemaVersion);

        } catch (Exception e) {
            // Never propagate — Kafka publishing must never impact the calling workflow
            log.error("KAFKA_EVENT_ENQUEUE_ERROR eventName={} error={}",
                eventName, e.getMessage(), e);
        }
    }
}
