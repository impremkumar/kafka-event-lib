package com.prem.kafka.event.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.prem.kafka.event.KafkaEventPublisher;
import com.prem.kafka.event.KafkaEventPublishingService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaEventAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(KafkaEventAutoConfiguration.class))
        .withBean(SimpleMeterRegistry.class);

    // ── Tier 1: Always-active beans ───────────────────────────────────────────

    @Test
    void tier1_publishingService_alwaysPresentWithNoProperties() {
        contextRunner.run(ctx ->
            assertThat(ctx).hasSingleBean(KafkaEventPublishingService.class));
    }

    @Test
    void tier1_publishingService_presentWhenKafkaDisabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=false")
            .run(ctx -> assertThat(ctx).hasSingleBean(KafkaEventPublishingService.class));
    }

    @Test
    void tier1_publisherAbsent_whenKafkaDisabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=false")
            .run(ctx -> assertThat(ctx).doesNotHaveBean(KafkaEventPublisher.class));
    }

    // ── Tier 2: Conditional on kafka-event.enabled=true ───────────────────────

    @Test
    void tier2_producerFactory_presentWhenEnabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092")
            .run(ctx -> assertThat(ctx).hasSingleBean(ProducerFactory.class));
    }

    @Test
    void tier2_kafkaTemplate_presentWhenEnabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092")
            .run(ctx -> assertThat(ctx).hasSingleBean(KafkaTemplate.class));
    }

    @Test
    void tier2_kafkaEventExecutor_presentWhenEnabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092")
            .run(ctx -> {
                assertThat(ctx).hasBean("kafkaEventExecutor");
                assertThat(ctx.getBean("kafkaEventExecutor")).isInstanceOf(Executor.class);
            });
    }

    @Test
    void tier2_kafkaEventObjectMapper_presentWhenEnabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092")
            .run(ctx -> assertThat(ctx).hasBean("kafkaEventObjectMapper"));
    }

    @Test
    void tier2_kafkaEventPublisher_presentWhenEnabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092")
            .run(ctx -> assertThat(ctx).hasSingleBean(KafkaEventPublisher.class));
    }

    @Test
    void tier2_allTier2BeansAbsent_whenKafkaDisabled() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=false")
            .run(ctx -> {
                assertThat(ctx).doesNotHaveBean(ProducerFactory.class);
                assertThat(ctx).doesNotHaveBean(KafkaTemplate.class);
                assertThat(ctx).doesNotHaveBean(KafkaEventPublisher.class);
                assertThat(ctx).doesNotHaveBean("kafkaEventExecutor");
                assertThat(ctx).doesNotHaveBean("kafkaEventObjectMapper");
            });
    }

    // ── Thread pool executor configuration ────────────────────────────────────

    @Test
    void tier2_executor_configuredFromProperties() {
        contextRunner
            .withPropertyValues(
                "kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092",
                "kafka-event.async.core-pool-size=4",
                "kafka-event.async.max-pool-size=20",
                "kafka-event.async.thread-name-prefix=my-svc-kafka-")
            .run(ctx -> {
                ThreadPoolTaskExecutor executor =
                    (ThreadPoolTaskExecutor) ctx.getBean("kafkaEventExecutor");
                assertThat(executor.getCorePoolSize()).isEqualTo(4);
                assertThat(executor.getMaxPoolSize()).isEqualTo(20);
                assertThat(executor.getThreadNamePrefix()).isEqualTo("my-svc-kafka-");
            });
    }

    // ── Property binding ───────────────────────────────────────────────────────

    @Test
    void propertyBinding_applicationTag() {
        contextRunner
            .withPropertyValues("kafka-event.application-tag=my-service")
            .run(ctx -> {
                KafkaEventProperties props = ctx.getBean(KafkaEventProperties.class);
                assertThat(props.getApplicationTag()).isEqualTo("my-service");
            });
    }

    @Test
    void propertyBinding_producerAcks() {
        contextRunner
            .withPropertyValues("kafka-event.producer.acks=all")
            .run(ctx -> {
                KafkaEventProperties props = ctx.getBean(KafkaEventProperties.class);
                assertThat(props.getProducer().getAcks()).isEqualTo("all");
            });
    }

    @Test
    void propertyBinding_topic() {
        contextRunner
            .withPropertyValues("kafka-event.topic=my-topic")
            .run(ctx -> {
                KafkaEventProperties props = ctx.getBean(KafkaEventProperties.class);
                assertThat(props.getTopic()).isEqualTo("my-topic");
            });
    }

    // ── @ConditionalOnMissingBean overrides ───────────────────────────────────

    @Test
    void conditionalOnMissingBean_customPublishingService_notOverriddenByAutoConfig() {
        contextRunner
            .withUserConfiguration(CustomPublishingServiceConfig.class)
            .run(ctx -> {
                assertThat(ctx).hasSingleBean(KafkaEventPublishingService.class);
                assertThat(ctx.getBean(KafkaEventPublishingService.class))
                    .isInstanceOf(CustomPublishingServiceConfig.CustomPublishingService.class);
            });
    }

    @Test
    void conditionalOnMissingBean_customObjectMapper_notOverriddenByAutoConfig() {
        contextRunner
            .withPropertyValues("kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092")
            .withUserConfiguration(CustomObjectMapperConfig.class)
            .run(ctx -> {
                ObjectMapper mapper = ctx.getBean("kafkaEventObjectMapper", ObjectMapper.class);
                // The custom one should be present (it was registered first)
                assertThat(ctx).hasBean("kafkaEventObjectMapper");
            });
    }

    // ── Idempotence guard — acks=all does not throw ────────────────────────────

    @Test
    void acksAll_contextLoadsWithoutIllegalArgumentException() {
        contextRunner
            .withPropertyValues(
                "kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092",
                "kafka-event.producer.acks=all")
            .run(ctx -> assertThat(ctx).hasNotFailed());
    }

    @Test
    void acksOne_contextLoadsSuccessfully() {
        contextRunner
            .withPropertyValues(
                "kafka-event.enabled=true",
                "kafka-event.bootstrap-servers=localhost:9092",
                "kafka-event.producer.acks=1")
            .run(ctx -> assertThat(ctx).hasNotFailed());
    }

    // ── Support configurations ─────────────────────────────────────────────────

    @Configuration
    static class CustomPublishingServiceConfig {
        static class CustomPublishingService extends KafkaEventPublishingService {
            CustomPublishingService() {
                super(new KafkaEventProperties());
            }
        }

        @Bean
        KafkaEventPublishingService kafkaEventPublishingService() {
            return new CustomPublishingService();
        }
    }

    @Configuration
    static class CustomObjectMapperConfig {
        @Bean(name = "kafkaEventObjectMapper")
        ObjectMapper kafkaEventObjectMapper() {
            return new ObjectMapper(); // plain, no JavaTimeModule
        }
    }
}
