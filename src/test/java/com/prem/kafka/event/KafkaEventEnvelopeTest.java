package com.prem.kafka.event;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaEventEnvelopeTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private KafkaEventMetadata sampleMetadata() {
        return new KafkaEventMetadata("TestEvent", "test-topic", "1.0",
            Instant.parse("2024-06-01T10:00:00Z"), "corr-id-123");
    }

    @Test
    void accessors_returnConstructorValues() {
        Map<String, Object> payload = Map.of("key1", "val1", "count", 42);
        KafkaEventMetadata meta = sampleMetadata();
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(meta, payload);

        assertThat(envelope.metadata()).isSameAs(meta);
        assertThat(envelope.payload()).isEqualTo(payload);
    }

    @Test
    void toJson_containsMetadataKey() throws Exception {
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(sampleMetadata(), Map.of("x", 1));
        JsonNode root = objectMapper.readTree(envelope.toJson());
        assertThat(root.has("metadata")).isTrue();
    }

    @Test
    void toJson_containsPayloadKey() throws Exception {
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(sampleMetadata(), Map.of("x", 1));
        JsonNode root = objectMapper.readTree(envelope.toJson());
        assertThat(root.has("payload")).isTrue();
    }

    @Test
    void toJson_serializesTimestampAsIso8601String() throws Exception {
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(sampleMetadata(), Map.of());
        JsonNode root = objectMapper.readTree(envelope.toJson());
        JsonNode timestamp = root.get("metadata").get("timestamp");
        assertThat(timestamp.isTextual()).isTrue();
        assertThat(timestamp.asText()).isEqualTo("2024-06-01T10:00:00Z");
    }

    @Test
    void toJson_includesPayloadFields() throws Exception {
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(sampleMetadata(),
            Map.of("clientId", "C999", "amount", 1500));
        JsonNode root = objectMapper.readTree(envelope.toJson());
        JsonNode payload = root.get("payload");
        assertThat(payload.get("clientId").asText()).isEqualTo("C999");
        assertThat(payload.get("amount").asInt()).isEqualTo(1500);
    }

    @Test
    void toJson_emptyPayload_serializesAsEmptyObject() throws Exception {
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(sampleMetadata(), Map.of());
        JsonNode root = objectMapper.readTree(envelope.toJson());
        assertThat(root.get("payload").isEmpty()).isTrue();
    }

    @Test
    void toJson_metadataContainsExpectedFields() throws Exception {
        KafkaEventEnvelope envelope = new KafkaEventEnvelope(sampleMetadata(), Map.of());
        JsonNode meta = objectMapper.readTree(envelope.toJson()).get("metadata");
        assertThat(meta.get("eventName").asText()).isEqualTo("TestEvent");
        assertThat(meta.get("topic").asText()).isEqualTo("test-topic");
        assertThat(meta.get("schemaVersion").asText()).isEqualTo("1.0");
        assertThat(meta.get("correlationId").asText()).isEqualTo("corr-id-123");
    }
}
