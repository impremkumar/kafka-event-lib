package com.prem.kafka.event.autoconfigure;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaEventPropertiesTest {

    private final KafkaEventProperties properties = new KafkaEventProperties();

    // ── Top-level defaults ─────────────────────────────────────────────────────

    @Test
    void defaultEnabled_isFalse() {
        assertThat(properties.isEnabled()).isFalse();
    }

    @Test
    void defaultApplicationTag_isUnknownApp() {
        assertThat(properties.getApplicationTag()).isEqualTo("unknown-app");
    }

    @Test
    void defaultLatencyMetricName() {
        assertThat(properties.getLatencyMetricName()).isEqualTo("kafka.event.latency");
    }

    @Test
    void defaultCountMetricName() {
        assertThat(properties.getCountMetricName()).isEqualTo("kafka.event.count");
    }

    @Test
    void defaultMetricsEnabled_isTrue() {
        assertThat(properties.isMetricsEnabled()).isTrue();
    }

    @Test
    void defaultBootstrapServers() {
        assertThat(properties.getBootstrapServers()).isEqualTo("localhost:9092");
    }

    @Test
    void defaultTopic() {
        assertThat(properties.getTopic()).isEqualTo("kafka-events");
    }

    @Test
    void defaultRetryAttempts() {
        assertThat(properties.getRetryAttempts()).isEqualTo(3);
    }

    @Test
    void defaultTimeoutSeconds() {
        assertThat(properties.getTimeoutSeconds()).isEqualTo(30);
    }

    // ── AsyncConfig defaults ───────────────────────────────────────────────────

    @Test
    void asyncConfig_isNotNull() {
        assertThat(properties.getAsync()).isNotNull();
    }

    @Test
    void asyncConfig_defaultCorePoolSize() {
        assertThat(properties.getAsync().getCorePoolSize()).isEqualTo(2);
    }

    @Test
    void asyncConfig_defaultMaxPoolSize() {
        assertThat(properties.getAsync().getMaxPoolSize()).isEqualTo(10);
    }

    @Test
    void asyncConfig_defaultQueueCapacity() {
        assertThat(properties.getAsync().getQueueCapacity()).isEqualTo(500);
    }

    @Test
    void asyncConfig_defaultThreadNamePrefix() {
        assertThat(properties.getAsync().getThreadNamePrefix()).isEqualTo("kafka-event-async-");
    }

    // ── ProducerConfig defaults ────────────────────────────────────────────────

    @Test
    void producerConfig_isNotNull() {
        assertThat(properties.getProducer()).isNotNull();
    }

    @Test
    void producerConfig_defaultAcks() {
        assertThat(properties.getProducer().getAcks()).isEqualTo("1");
    }

    @Test
    void producerConfig_defaultBatchSize() {
        assertThat(properties.getProducer().getBatchSize()).isEqualTo(65536);
    }

    @Test
    void producerConfig_defaultLingerMs() {
        assertThat(properties.getProducer().getLingerMs()).isEqualTo(5);
    }

    @Test
    void producerConfig_defaultBufferMemory() {
        assertThat(properties.getProducer().getBufferMemory()).isEqualTo(67108864L);
    }

    @Test
    void producerConfig_defaultCompressionType() {
        assertThat(properties.getProducer().getCompressionType()).isEqualTo("lz4");
    }

    // ── Setter tests (@Data) ───────────────────────────────────────────────────

    @Test
    void setEnabled_updatesValue() {
        properties.setEnabled(true);
        assertThat(properties.isEnabled()).isTrue();
    }

    @Test
    void setApplicationTag_updatesValue() {
        properties.setApplicationTag("my-service");
        assertThat(properties.getApplicationTag()).isEqualTo("my-service");
    }

    @Test
    void setTopic_updatesValue() {
        properties.setTopic("custom-topic");
        assertThat(properties.getTopic()).isEqualTo("custom-topic");
    }

    @Test
    void setBootstrapServers_updatesValue() {
        properties.setBootstrapServers("kafka-host:9092");
        assertThat(properties.getBootstrapServers()).isEqualTo("kafka-host:9092");
    }
}
