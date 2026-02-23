package com.prem.kafka.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.prem.kafka.event.autoconfigure.KafkaEventProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaEventPublisherTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Mock
    private SendResult<String, String> sendResult;

    private SimpleMeterRegistry registry;
    private KafkaEventProperties properties;
    private KafkaEventPublisher publisher;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        properties = new KafkaEventProperties();
        properties.setEnabled(true);
        properties.setTopic("test-topic");
        properties.setApplicationTag("test-app");
        properties.setMetricsEnabled(true);

        objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        publisher = new KafkaEventPublisher(kafkaTemplate, properties, registry, objectMapper);

        // Set up sendResult in @BeforeEach to avoid nested when() inside thenReturn().
        // lenient() because failure-path tests don't use sendResult at all.
        RecordMetadata recordMetadata = new RecordMetadata(
            new TopicPartition("test-topic", 0), 0L, 0, System.currentTimeMillis(), 10, 100);
        org.mockito.Mockito.lenient().when(sendResult.getRecordMetadata()).thenReturn(recordMetadata);
    }

    private CompletableFuture<SendResult<String, String>> successFuture() {
        return CompletableFuture.completedFuture(sendResult);
    }

    @Test
    void publishAsync_callsKafkaTemplateSend() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("ProfileFetched", Map.of("id", "C123"), "1.0");

        verify(kafkaTemplate).send(anyString(), anyString(), anyString());
    }

    @Test
    void publishAsync_sendsToCorrectTopic() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("E", Map.of("k", "v"), "1.0");

        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(topicCaptor.capture(), anyString(), anyString());
        assertThat(topicCaptor.getValue()).isEqualTo("test-topic");
    }

    @Test
    void publishAsync_usesCorrelationIdAsKey() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("E", Map.of("k", "v"), "1.0");

        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(anyString(), keyCaptor.capture(), anyString());
        assertThat(keyCaptor.getValue())
            .matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    }

    @Test
    void publishAsync_returnsNonNullFuture() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        CompletableFuture<?> future = publisher.publishAsync("E", Map.of(), "1.0");

        assertThat(future).isNotNull();
    }

    @Test
    void onSuccess_recordsSuccessTimer() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("ProfileFetched", Map.of("id", "C1"), "1.0");

        Timer timer = registry.find("kafka.event.latency")
            .tag("status", "SUCCESS")
            .tag("application", "test-app")
            .tag("event_name", "ProfileFetched")
            .timer();
        assertThat(timer).isNotNull();
        assertThat(timer.count()).isEqualTo(1);
    }

    @Test
    void onSuccess_recordsSuccessCounter() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("ProfileFetched", Map.of("id", "C1"), "1.0");

        double count = registry.find("kafka.event.count")
            .tag("status", "SUCCESS")
            .tag("application", "test-app")
            .counters().stream()
            .mapToDouble(Counter::count)
            .sum();
        assertThat(count).isEqualTo(1.0);
    }

    @Test
    void onFailure_recordsFailureStatus() {
        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("broker down"));
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(failedFuture);

        publisher.publishAsync("E", Map.of("k", "v"), "1.0");

        Counter counter = registry.find("kafka.event.count")
            .tag("status", "FAILURE")
            .counters().stream()
            .findFirst().orElse(null);
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    void onFailure_returnedFutureIsCompletedExceptionally() {
        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("broker down"));
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(failedFuture);

        CompletableFuture<?> result = publisher.publishAsync("E", Map.of(), "1.0");

        assertThat(result.isCompletedExceptionally()).isTrue();
    }

    @Test
    void metricsDisabled_noTimerRegistered() {
        properties.setMetricsEnabled(false);
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("E", Map.of("k", "v"), "1.0");

        assertThat(registry.find("kafka.event.latency").timers()).isEmpty();
    }

    @Test
    void metricsDisabled_noCounterRegistered() {
        properties.setMetricsEnabled(false);
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("E", Map.of("k", "v"), "1.0");

        assertThat(registry.find("kafka.event.count").counters()).isEmpty();
    }

    @Test
    void publishAsync_jsonSentContainsEventName() throws Exception {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("OrderPlaced", Map.of("orderId", "O1"), "1.0");

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(anyString(), anyString(), jsonCaptor.capture());

        KafkaEventEnvelope envelope = objectMapper.readValue(jsonCaptor.getValue(), KafkaEventEnvelope.class);
        assertThat(envelope.metadata().eventName()).isEqualTo("OrderPlaced");
    }

    @Test
    void publishAsync_jsonSentContainsPayload() throws Exception {
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("E", Map.of("itemId", "I42"), "1.0");

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(anyString(), anyString(), jsonCaptor.capture());

        KafkaEventEnvelope envelope = objectMapper.readValue(jsonCaptor.getValue(), KafkaEventEnvelope.class);
        assertThat(envelope.payload()).containsEntry("itemId", "I42");
    }

    @Test
    void applicationTag_appearsInMetricsTags() {
        properties.setApplicationTag("my-special-service");
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(successFuture());

        publisher.publishAsync("E", Map.of(), "1.0");

        Timer timer = registry.find("kafka.event.latency")
            .tag("application", "my-special-service")
            .timer();
        assertThat(timer).isNotNull();
    }
}
