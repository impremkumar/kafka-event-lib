package com.prem.kafka.event;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Dedicated logger for Kafka publish failures.
 *
 * <p>When a Kafka event cannot be delivered (send failure, broker unavailable, timeout),
 * or when the event payload cannot be serialized, this logger writes the full event
 * payload to a dedicated failure log file ({@code kafka-event-failures.log}).
 *
 * <p>This provides a last-resort data capture mechanism so that no event payload
 * is silently lost. Operations and support teams can read the failure log to recover
 * payloads and replay them manually if needed.
 *
 * <p>The underlying SLF4J logger is named {@code "com.prem.kafka.event.failure"} and
 * must be routed to a dedicated file appender in the consuming application's
 * {@code logback-spring.xml} (see the reference configuration in
 * {@code src/main/resources/logback-spring.xml} of kafka-event-lib).
 *
 * <p>This bean is only created when {@code kafka-event.enabled=true}.
 */
public class KafkaFailureFileLogger {

    /**
     * Named logger routed to {@code kafka-event-failures.log} via logback configuration.
     * Using a dedicated logger name allows the failure file to be independent of the
     * main application log (separate file, separate retention policy).
     */
    private static final Logger FAILURE_LOG =
        LoggerFactory.getLogger("com.prem.kafka.event.failure");

    /**
     * Logs a Kafka send failure with the full serialized JSON payload.
     *
     * <p>Called when {@code KafkaTemplate.send()} completes with an exception.
     * The {@code payloadJson} parameter is the serialized event envelope, allowing
     * the full event to be recovered from the log file.
     *
     * @param eventName     the logical event name (e.g., "OrderPlaced")
     * @param topic         the target Kafka topic
     * @param correlationId the event correlation ID (used as Kafka message key)
     * @param payloadJson   the serialized JSON envelope that failed to be delivered
     * @param cause         the exception thrown by the Kafka producer
     */
    public void logSendFailure(String eventName, String topic,
                               String correlationId, String payloadJson, Throwable cause) {
        FAILURE_LOG.error(
            "KAFKA_SEND_FAILURE eventName={} topic={} correlationId={} payload={}",
            eventName, topic, correlationId, payloadJson, cause);
    }

    /**
     * Logs a JSON serialization failure with the raw payload map.
     *
     * <p>Called when {@code ObjectMapper.writeValueAsString()} throws a
     * {@link com.fasterxml.jackson.core.JsonProcessingException}. Since serialization
     * failed, the payload is logged as its raw {@code Map.toString()} representation
     * rather than JSON.
     *
     * @param eventName     the logical event name
     * @param topic         the target Kafka topic
     * @param correlationId the event correlation ID
     * @param payload       the raw payload map that could not be serialized
     * @param cause         the serialization exception
     */
    public void logSerializationFailure(String eventName, String topic,
                                        String correlationId, Map<String, Object> payload,
                                        Throwable cause) {
        FAILURE_LOG.error(
            "KAFKA_SERIALIZATION_FAILURE eventName={} topic={} correlationId={} payload={}",
            eventName, topic, correlationId, payload, cause);
    }
}
