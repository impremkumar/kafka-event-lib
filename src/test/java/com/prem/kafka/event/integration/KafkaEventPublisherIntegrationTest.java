package com.prem.kafka.event.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.prem.kafka.event.EventMapper;
import com.prem.kafka.event.KafkaEventPublishingService;
import com.prem.kafka.event.mapper.ReflectionEventMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration tests for kafka-event-lib using an embedded Kafka broker.
 *
 * @TestInstance(PER_CLASS): single consumer shared across all tests to avoid re-reading
 * messages from offset 0 on each test, which would cause "more than one record" errors.
 *
 * Most tests use a simple lambda EventMapper to avoid dependency on @KafkaField
 * reflection in the integration layer — annotation-based mapping is covered by
 * ReflectionEventMapperTest (unit) and one dedicated integration test below.
 */
@SpringBootTest(classes = KafkaEventTestApplication.class)
@EmbeddedKafka(
    partitions = 1,
    topics = {"test-events"},
    bootstrapServersProperty = "spring.embedded.kafka.brokers"
)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaEventPublisherIntegrationTest {

    private static final EventMapper<TestProfileData> SIMPLE_MAPPER =
        p -> Map.of("clientId", p.clientId(), "city", p.city());

    @Autowired
    private KafkaEventPublishingService publishingService;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private MeterRegistry meterRegistry;

    private Consumer<String, String> consumer;

    private final ObjectMapper objectMapper = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @BeforeAll
    void setupConsumer() {
        Map<String, Object> consumerProps =
            KafkaTestUtils.consumerProps("it-test-group", "true", embeddedKafkaBroker);
        consumer = new DefaultKafkaConsumerFactory<>(consumerProps,
            new StringDeserializer(), new StringDeserializer()).createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "test-events");
    }

    @AfterAll
    void teardownConsumer() {
        consumer.close();
    }

    /** Publishes one event synchronously (waits for Kafka ack via the consumer). */
    private ConsumerRecord<String, String> publishAndReceive(String eventName,
                                                              TestProfileData profile,
                                                              EventMapper<TestProfileData> mapper) {
        publishingService.publishIfEnabled(eventName, profile, mapper);
        return KafkaTestUtils.getSingleRecord(consumer, "test-events", Duration.ofSeconds(10));
    }

    @Test
    void publishIfEnabled_messageArrivesOnKafkaTopic() {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched", new TestProfileData("C999", "London", "hidden@x.com"), SIMPLE_MAPPER);
        assertThat(record).isNotNull();
        assertThat(record.value()).isNotBlank();
    }

    @Test
    void publishIfEnabled_messageContainsMetadataKey() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched", new TestProfileData("C001", "Paris", "hidden@x.com"), SIMPLE_MAPPER);
        JsonNode root = objectMapper.readTree(record.value());
        assertThat(root.has("metadata")).isTrue();
    }

    @Test
    void publishIfEnabled_messageContainsPayloadKey() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched", new TestProfileData("C002", "Berlin", "hidden@x.com"), SIMPLE_MAPPER);
        JsonNode root = objectMapper.readTree(record.value());
        assertThat(root.has("payload")).isTrue();
    }

    @Test
    void publishIfEnabled_metadataEventNameIsCorrect() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "OrderPlaced", new TestProfileData("C003", "Tokyo", "hidden@x.com"), SIMPLE_MAPPER);
        JsonNode metadata = objectMapper.readTree(record.value()).get("metadata");
        assertThat(metadata.get("eventName").asText()).isEqualTo("OrderPlaced");
    }

    @Test
    void publishIfEnabled_correlationIdIsRecordKey() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched", new TestProfileData("C004", "Sydney", "hidden@x.com"), SIMPLE_MAPPER);
        JsonNode metadata = objectMapper.readTree(record.value()).get("metadata");
        String correlationId = metadata.get("correlationId").asText();
        assertThat(record.key()).isEqualTo(correlationId);
    }

    @Test
    void publishIfEnabled_timestampIsIso8601String() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched", new TestProfileData("C005", "NYC", "hidden@x.com"), SIMPLE_MAPPER);
        JsonNode metadata = objectMapper.readTree(record.value()).get("metadata");
        JsonNode timestamp = metadata.get("timestamp");
        assertThat(timestamp.isTextual()).isTrue();
        assertThat(timestamp.asText()).contains("T");
    }

    @Test
    void publishIfEnabled_payloadContainsExpectedFields() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched", new TestProfileData("C006", "Dubai", "private@x.com"), SIMPLE_MAPPER);
        JsonNode payload = objectMapper.readTree(record.value()).get("payload");
        assertThat(payload.get("clientId").asText()).isEqualTo("C006");
        assertThat(payload.get("city").asText()).isEqualTo("Dubai");
    }

    @Test
    void publishIfEnabled_reflectionMapper_annotatedFieldsAppearInPayload() throws Exception {
        // Uses top-level TestProfileData record (not inner class) so @KafkaField
        // annotations are reliably detected by RecordComponent reflection.
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched",
            new TestProfileData("C007", "Rome", "secret@x.com"),
            ReflectionEventMapper.forClass(TestProfileData.class));
        JsonNode payload = objectMapper.readTree(record.value()).get("payload");
        assertThat(payload.get("clientId").asText()).isEqualTo("C007");
        assertThat(payload.get("city").asText()).isEqualTo("Rome");
    }

    @Test
    void publishIfEnabled_reflectionMapper_unannotatedEmailExcluded() throws Exception {
        ConsumerRecord<String, String> record = publishAndReceive(
            "ProfileFetched",
            new TestProfileData("C008", "Madrid", "secret@x.com"),
            ReflectionEventMapper.forClass(TestProfileData.class));
        JsonNode payload = objectMapper.readTree(record.value()).get("payload");
        assertThat(payload.has("email")).isFalse();
    }

    @Test
    void publishIfEnabled_successMetricIsIncremented() throws Exception {
        publishingService.publishIfEnabled("MetricTest",
            new TestProfileData("C009", "Oslo", "hidden@x.com"), SIMPLE_MAPPER);

        // Wait for delivery then give async whenComplete callback time to record metrics
        KafkaTestUtils.getSingleRecord(consumer, "test-events", Duration.ofSeconds(10));
        Thread.sleep(200);

        double successCount = meterRegistry.find("kafka.event.count")
            .tag("status", "SUCCESS")
            .counters().stream()
            .mapToDouble(c -> c.count())
            .sum();
        assertThat(successCount).isGreaterThanOrEqualTo(1.0);
    }
}
