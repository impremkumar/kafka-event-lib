package com.prem.kafka.event.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.prem.kafka.event.KafkaEventPublisher;
import com.prem.kafka.event.KafkaEventPublishingService;
import com.prem.kafka.event.KafkaFailureFileLogger;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.core.MicrometerProducerListener;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Auto-configuration for kafka-event-lib.
 *
 * <p><b>Two-tier design:</b>
 *
 * <p><b>Tier 1 — Always active:</b>
 * <ul>
 *   <li>{@link KafkaEventProperties} — bound from {@code kafka-event.*} in application.yml</li>
 *   <li>{@link KafkaEventPublishingService} — always created; safe no-op when Kafka disabled</li>
 * </ul>
 *
 * <p><b>Tier 2 — Conditional on {@code kafka-event.enabled=true}:</b>
 * <ul>
 *   <li>{@link ProducerFactory} — {@code DefaultKafkaProducerFactory} configured from properties</li>
 *   <li>{@link KafkaTemplate} — with {@code MicrometerProducerListener} for free producer metrics</li>
 *   <li>{@code kafkaEventExecutor} — dedicated async thread pool for fire-and-forget publishing</li>
 *   <li>{@code kafkaEventObjectMapper} — Jackson mapper configured for Java 8 time types</li>
 *   <li>{@link KafkaEventPublisher} — the actual async publisher</li>
 * </ul>
 *
 * <p>All Tier-2 beans are annotated with {@code @ConditionalOnMissingBean}, allowing
 * consuming applications to override any bean with their own implementation.
 *
 * <p>{@code @EnableAsync} is declared here so that consuming applications that include
 * this library automatically get async support for the {@code kafkaEventExecutor}.
 * The executor is named explicitly ("kafkaEventExecutor") to isolate it from any
 * default async executor the application may configure.
 */
@Slf4j
@AutoConfiguration
@EnableAsync
@EnableConfigurationProperties(KafkaEventProperties.class)
public class KafkaEventAutoConfiguration {

    // ── Tier 1: Always created ────────────────────────────────────────────────

    /**
     * Always-present publishing facade.
     * When Kafka is disabled ({@code kafka-event.enabled=false}), this bean acts as a
     * no-op: it checks the {@code enabled} flag and skips publishing silently.
     * This guarantees that components depending on {@link KafkaEventPublishingService}
     * via optional injection always have a non-null bean available.
     */
    @Bean
    @ConditionalOnMissingBean
    public KafkaEventPublishingService kafkaEventPublishingService(KafkaEventProperties properties) {
        log.info("KafkaEventPublishingService registered (kafka-event.enabled={})", properties.isEnabled());
        return new KafkaEventPublishingService(properties);
    }

    // ── Tier 2: Conditional on kafka-event.enabled=true ──────────────────────

    /**
     * Kafka producer factory configured from {@link KafkaEventProperties}.
     *
     * <p>Uses {@link DefaultKafkaProducerFactory} which:
     * <ul>
     *   <li>Creates a single shared {@code KafkaProducer} instance (thread-safe by design)</li>
     *   <li>Handles producer lifecycle including graceful close on Spring context shutdown</li>
     *   <li>Supports optional transactional producer mode if {@code acks=all} is configured</li>
     * </ul>
     *
     * <p>Registers {@link MicrometerProducerListener} as a {@code ProducerFactory.Listener}
     * to automatically collect low-level producer JMX metrics via Micrometer:
     * record send rate, byte rate, batch size, request latency, error counts, and retry counts.
     * All metrics carry the {@code application} tag for per-service filtering.
     *
     * <p>Idempotent production ({@code enable.idempotence=true}) is only enabled when
     * {@code acks=all} to avoid an {@code IllegalArgumentException} at startup.
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kafka-event", name = "enabled", havingValue = "true")
    public ProducerFactory<String, String> kafkaEventProducerFactory(
            KafkaEventProperties properties,
            MeterRegistry meterRegistry) {
        KafkaEventProperties.ProducerConfig pc = properties.getProducer();

        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getBootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Retry and timeout
        config.put(ProducerConfig.RETRIES_CONFIG, properties.getRetryAttempts());
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, properties.getTimeoutSeconds() * 1000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (properties.getTimeoutSeconds() + 10) * 1000);

        // Throughput and latency tuning
        config.put(ProducerConfig.ACKS_CONFIG, pc.getAcks());
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, pc.getBatchSize());
        config.put(ProducerConfig.LINGER_MS_CONFIG, pc.getLingerMs());
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, pc.getBufferMemory());
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, pc.getCompressionType());

        // Idempotence requires acks=all; guard to prevent IllegalArgumentException
        if ("all".equals(pc.getAcks())) {
            config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        }

        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(config);

        // MicrometerProducerListener implements ProducerFactory.Listener — registered here,
        // not on the KafkaTemplate. Automatically collects low-level producer JMX metrics.
        factory.addListener(new MicrometerProducerListener<>(
            meterRegistry,
            List.of(Tag.of("application", properties.getApplicationTag()))
        ));

        log.info("Kafka producer factory configured: servers={}, topic={}, compression={}, acks={}",
            properties.getBootstrapServers(), properties.getTopic(),
            pc.getCompressionType(), pc.getAcks());

        return factory;
    }

    /**
     * Kafka template for sending messages.
     * The {@code MicrometerProducerListener} is registered on the producer factory (not here),
     * so all metrics are automatically collected without additional configuration.
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kafka-event", name = "enabled", havingValue = "true")
    public KafkaTemplate<String, String> kafkaEventTemplate(
            ProducerFactory<String, String> kafkaEventProducerFactory,
            KafkaEventProperties properties) {

        KafkaTemplate<String, String> template = new KafkaTemplate<>(kafkaEventProducerFactory);

        log.info("KafkaTemplate created: applicationTag={}", properties.getApplicationTag());
        return template;
    }

    /**
     * Dedicated async executor for Kafka event publishing.
     *
     * <p>This executor is isolated from the application's default async executor.
     * {@link KafkaEventPublisher#publishAsync} uses {@code @Async("kafkaEventExecutor")}
     * explicitly to route all Kafka publishing through this pool.
     *
     * <p>On queue overflow, {@link ThreadPoolExecutor.CallerRunsPolicy} is applied:
     * the submitting thread runs the task inline, providing natural backpressure
     * without dropping events.
     *
     * <p>On Spring context shutdown, the executor waits up to 30 seconds for
     * in-flight publish tasks to complete before terminating.
     */
    @Bean(name = "kafkaEventExecutor")
    @ConditionalOnProperty(prefix = "kafka-event", name = "enabled", havingValue = "true")
    public Executor kafkaEventExecutor(KafkaEventProperties properties) {
        KafkaEventProperties.AsyncConfig async = properties.getAsync();

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(async.getCorePoolSize());
        executor.setMaxPoolSize(async.getMaxPoolSize());
        executor.setQueueCapacity(async.getQueueCapacity());
        executor.setThreadNamePrefix(async.getThreadNamePrefix());
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(async.getAwaitTerminationSeconds());
        executor.initialize();

        log.info("kafkaEventExecutor configured: corePoolSize={}, maxPoolSize={}, queueCapacity={}, prefix={}, awaitTerminationSeconds={}",
            async.getCorePoolSize(), async.getMaxPoolSize(),
            async.getQueueCapacity(), async.getThreadNamePrefix(),
            async.getAwaitTerminationSeconds());
        return executor;
    }

    /**
     * Jackson {@link ObjectMapper} for Kafka event envelope serialization.
     * Named {@code kafkaEventObjectMapper} to avoid conflicts with any application-level
     * {@code ObjectMapper} bean.
     *
     * <p>Configured with:
     * <ul>
     *   <li>{@link JavaTimeModule} — serializes {@code Instant}, {@code LocalDate}, etc. as ISO-8601 strings</li>
     *   <li>{@code WRITE_DATES_AS_TIMESTAMPS=false} — human-readable date format in event payloads</li>
     * </ul>
     */
    @Bean(name = "kafkaEventObjectMapper")
    @ConditionalOnMissingBean(name = "kafkaEventObjectMapper")
    @ConditionalOnProperty(prefix = "kafka-event", name = "enabled", havingValue = "true")
    public ObjectMapper kafkaEventObjectMapper() {
        return new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    /**
     * Dedicated failure file logger for Kafka send and serialization failures.
     *
     * <p>Routes to {@code kafka-event-failures.log} via the named SLF4J logger
     * {@code "com.prem.kafka.event.failure"} configured in {@code logback-spring.xml}.
     * Ensures that every failed event payload is written to a separate recovery file
     * so that no data is silently lost when the Kafka broker is unavailable.
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kafka-event", name = "enabled", havingValue = "true")
    public KafkaFailureFileLogger kafkaFailureFileLogger() {
        log.info("KafkaFailureFileLogger registered — Kafka failures will be written to kafka-event-failures.log");
        return new KafkaFailureFileLogger();
    }

    /**
     * The actual async publisher bean.
     * Only created when {@code kafka-event.enabled=true}.
     * Injected into {@link KafkaEventPublishingService} via {@code @Autowired(required=false)}.
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "kafka-event", name = "enabled", havingValue = "true")
    public KafkaEventPublisher kafkaEventPublisher(
            KafkaTemplate<String, String> kafkaEventTemplate,
            KafkaEventProperties properties,
            MeterRegistry meterRegistry,
            ObjectMapper kafkaEventObjectMapper,
            KafkaFailureFileLogger kafkaFailureFileLogger) {

        log.info("KafkaEventPublisher created: topic={}, applicationTag={}",
            properties.getTopic(), properties.getApplicationTag());
        return new KafkaEventPublisher(kafkaEventTemplate, properties, meterRegistry,
            kafkaEventObjectMapper, kafkaFailureFileLogger);
    }
}
