package com.prem.kafka.event;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.util.Map;

// Static singleton avoids creating a new ObjectMapper + JavaTimeModule on every toJson() call.
// ObjectMapper is thread-safe after configuration; reuse is safe at any volume.

/**
 * Immutable record representing the complete Kafka event structure.
 * Contains both metadata (event context) and payload (event data).
 *
 * <p>JSON structure:
 * <pre>
 * {
 *   "metadata": {
 *     "eventName": "ProfileFetched",
 *     "topic": "workflow-events",
 *     "schemaVersion": "1.0",
 *     "timestamp": "2024-01-15T10:30:00Z",
 *     "correlationId": "550e8400-e29b-41d4-a716-446655440000"
 *   },
 *   "payload": {
 *     "clientId": "C123",
 *     "amount": 1500.00
 *   }
 * }
 * </pre>
 */
public record KafkaEventEnvelope(
    @JsonProperty("metadata") KafkaEventMetadata metadata,
    @JsonProperty("payload") Map<String, Object> payload
) {
    private static final ObjectMapper MAPPER = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    /**
     * Serializes this event envelope to a JSON string.
     * Note: the primary serialization path uses the {@code kafkaEventObjectMapper} bean
     * configured in {@code KafkaEventAutoConfiguration} for performance. This method
     * is provided as a convenience for testing and debugging.
     *
     * @return JSON string representation of the event
     * @throws JsonProcessingException if serialization fails
     */
    public String toJson() throws JsonProcessingException {
        return MAPPER.writeValueAsString(this);
    }
}
