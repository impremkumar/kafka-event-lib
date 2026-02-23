package com.prem.kafka.event;

import com.prem.kafka.event.autoconfigure.KafkaEventProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaEventPublishingServiceTest {

    @Mock
    private KafkaEventPublisher mockPublisher;

    @Mock
    private EventMapper<String> mockMapper;

    private KafkaEventProperties properties;
    private KafkaEventPublishingService service;

    @BeforeEach
    void setUp() {
        properties = new KafkaEventProperties();
        service = new KafkaEventPublishingService(properties);
    }

    private void injectPublisher(KafkaEventPublisher publisher) {
        ReflectionTestUtils.setField(service, "publisher", publisher);
    }

    @Test
    void whenDisabled_publishIsNoOp() {
        properties.setEnabled(false);
        injectPublisher(mockPublisher);

        service.publishIfEnabled("TestEvent", "data", mockMapper);

        verify(mockPublisher, never()).publishAsync(anyString(), anyMap(), anyString());
    }

    @Test
    void whenEnabledButPublisherNull_isNoOp() {
        properties.setEnabled(true);
        // publisher field stays null (not injected) — simulates kafka-event.enabled=false scenario

        assertThatCode(() -> service.publishIfEnabled("TestEvent", "data", mockMapper))
            .doesNotThrowAnyException();
    }

    @Test
    void whenEnabledAndPublisherPresent_callsMapperAndPublisher() {
        properties.setEnabled(true);
        injectPublisher(mockPublisher);
        Map<String, Object> payload = Map.of("field", "value");
        when(mockMapper.map("data")).thenReturn(payload);
        when(mockMapper.schemaVersion()).thenReturn("1.0");
        when(mockPublisher.publishAsync(anyString(), anyMap(), anyString()))
            .thenReturn(CompletableFuture.completedFuture(null));

        service.publishIfEnabled("OrderPlaced", "data", mockMapper);

        verify(mockMapper).map("data");
        verify(mockPublisher).publishAsync(eq("OrderPlaced"), eq(payload), eq("1.0"));
    }

    @Test
    void whenEnabledAndPublisherPresent_schemaVersionPassedToPublisher() {
        properties.setEnabled(true);
        injectPublisher(mockPublisher);
        when(mockMapper.map(any())).thenReturn(Map.of("k", "v"));
        when(mockMapper.schemaVersion()).thenReturn("2.5");
        when(mockPublisher.publishAsync(anyString(), anyMap(), anyString()))
            .thenReturn(CompletableFuture.completedFuture(null));

        service.publishIfEnabled("Event", "data", mockMapper);

        verify(mockPublisher).publishAsync(anyString(), anyMap(), eq("2.5"));
    }

    @Test
    void mapperException_isSwallowedWithoutPropagation() {
        properties.setEnabled(true);
        injectPublisher(mockPublisher);
        when(mockMapper.map(any())).thenThrow(new RuntimeException("mapper blew up"));

        assertThatCode(() -> service.publishIfEnabled("Event", "data", mockMapper))
            .doesNotThrowAnyException();

        verify(mockPublisher, never()).publishAsync(anyString(), anyMap(), anyString());
    }

    @Test
    void publisherException_isSwallowedWithoutPropagation() {
        properties.setEnabled(true);
        injectPublisher(mockPublisher);
        when(mockMapper.map(any())).thenReturn(Map.of("k", "v"));
        when(mockMapper.schemaVersion()).thenReturn("1.0");
        when(mockPublisher.publishAsync(anyString(), anyMap(), anyString()))
            .thenThrow(new RuntimeException("publisher blew up"));

        assertThatCode(() -> service.publishIfEnabled("Event", "data", mockMapper))
            .doesNotThrowAnyException();
    }

    @Test
    void whenDisabled_mapperIsNeverCalled() {
        properties.setEnabled(false);
        injectPublisher(mockPublisher);

        service.publishIfEnabled("Event", "data", mockMapper);

        verify(mockMapper, never()).map(any());
    }
}
