package com.prem.kafka.event.integration;

import com.prem.kafka.event.annotation.KafkaField;

/**
 * Top-level test record used in integration tests.
 * Defined at package level (not as an inner record) to ensure @KafkaField annotations
 * are reliably accessible via RecordComponent reflection in all JVM configurations.
 */
public record TestProfileData(
    @KafkaField String clientId,
    @KafkaField String city,
    String email    // NOT annotated — excluded from event payload
) {}
