package com.prem.kafka.event.integration;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Minimal Spring Boot application used exclusively for integration tests.
 * Auto-configuration is loaded from META-INF/spring/AutoConfiguration.imports,
 * which registers KafkaEventAutoConfiguration automatically.
 * @EnableAsync is provided by KafkaEventAutoConfiguration itself.
 * SimpleMeterRegistry is registered here since no Actuator is on the test classpath.
 */
@SpringBootApplication
public class KafkaEventTestApplication {

    @Bean
    MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }
}
