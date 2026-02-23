package com.prem.kafka.event;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import java.time.temporal.ChronoUnit;

class KafkaEventMetadataTest {

    @Test
    void of_populatesEventName() {
        KafkaEventMetadata metadata = KafkaEventMetadata.of("ProfileFetched", "my-topic", "1.0");
        assertThat(metadata.eventName()).isEqualTo("ProfileFetched");
    }

    @Test
    void of_populatesTopic() {
        KafkaEventMetadata metadata = KafkaEventMetadata.of("OrderPlaced", "order-events", "2.0");
        assertThat(metadata.topic()).isEqualTo("order-events");
    }

    @Test
    void of_populatesSchemaVersion() {
        KafkaEventMetadata metadata = KafkaEventMetadata.of("ProfileFetched", "my-topic", "1.5");
        assertThat(metadata.schemaVersion()).isEqualTo("1.5");
    }

    @Test
    void of_generatesTimestampCloseToNow() {
        Instant before = Instant.now();
        KafkaEventMetadata metadata = KafkaEventMetadata.of("E", "T", "1.0");
        Instant after = Instant.now();

        assertThat(metadata.timestamp()).isNotNull();
        assertThat(metadata.timestamp()).isBetween(before, after);
    }

    @Test
    void of_generatesNonNullCorrelationId() {
        KafkaEventMetadata metadata = KafkaEventMetadata.of("E", "T", "1.0");
        assertThat(metadata.correlationId()).isNotNull().isNotBlank();
    }

    @Test
    void of_generatesUuidFormatCorrelationId() {
        KafkaEventMetadata metadata = KafkaEventMetadata.of("E", "T", "1.0");
        // UUID format: 8-4-4-4-12 hex chars
        assertThat(metadata.correlationId())
            .matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    }

    @Test
    void of_generatesDifferentCorrelationIdsEachCall() {
        KafkaEventMetadata m1 = KafkaEventMetadata.of("E", "T", "1.0");
        KafkaEventMetadata m2 = KafkaEventMetadata.of("E", "T", "1.0");
        assertThat(m1.correlationId()).isNotEqualTo(m2.correlationId());
    }

    @Test
    void directConstructor_setsAllFields() {
        Instant ts = Instant.parse("2024-06-01T12:00:00Z");
        KafkaEventMetadata metadata = new KafkaEventMetadata("evt", "topic", "1.0", ts, "corr-id");

        assertThat(metadata.eventName()).isEqualTo("evt");
        assertThat(metadata.topic()).isEqualTo("topic");
        assertThat(metadata.schemaVersion()).isEqualTo("1.0");
        assertThat(metadata.timestamp()).isEqualTo(ts);
        assertThat(metadata.correlationId()).isEqualTo("corr-id");
    }
}
