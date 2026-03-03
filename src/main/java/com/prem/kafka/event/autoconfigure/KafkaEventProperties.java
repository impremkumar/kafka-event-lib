package com.prem.kafka.event.autoconfigure;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the kafka-event-lib library.
 *
 * <p>All Kafka and metrics settings are driven entirely from the consuming
 * application's {@code application.yml} under the prefix {@code kafka-event}.
 * No values are hardcoded that cannot be overridden.
 *
 * <p>Example {@code application.yml}:
 * <pre>
 * kafka-event:
 *   enabled: true
 *   application-tag: "my-service"
 *   bootstrap-servers: "kafka-broker:9092"
 *   topic: "my-service-events"
 *   retry-attempts: 3
 *   timeout-seconds: 30
 *   async:
 *     core-pool-size: 2
 *     max-pool-size: 10
 *     queue-capacity: 500
 *     thread-name-prefix: "my-svc-kafka-"
 *   producer:
 *     acks: "1"
 *     batch-size: 65536
 *     linger-ms: 5
 *     buffer-memory: 67108864
 *     compression-type: "lz4"
 * </pre>
 */
@Data
@ConfigurationProperties(prefix = "kafka-event")
public class KafkaEventProperties {

    /** Enable or disable Kafka event publishing. Default: {@code false} (safe off by default). */
    private boolean enabled = false;

    /**
     * Application identifier stamped on ALL Micrometer metrics as {@code tag("application", value)}.
     * Allows each consuming application to filter its own Kafka metrics in Prometheus or Grafana.
     * <p>Example values: "service-flow-engine", "payment-service", "account-service"
     */
    private String applicationTag = "unknown-app";

    /**
     * Metric name for the per-event publish latency timer.
     * Tags: event_name, topic, status, application.
     */
    private String latencyMetricName = "kafka.event.latency";

    /**
     * Metric name for the per-event publish counter.
     * Tags: event_name, topic, status, application.
     */
    private String countMetricName = "kafka.event.count";

    /** Enable or disable Micrometer metric recording. Default: {@code true}. */
    private boolean metricsEnabled = true;

    /** Kafka broker bootstrap servers. Required when {@code enabled=true}. */
    private String bootstrapServers = "localhost:9092";

    /** Kafka topic for publishing events. Required when {@code enabled=true}. */
    private String topic = "kafka-events";

    /** Number of producer-level retry attempts on transient send failures. Default: {@code 3}. */
    private int retryAttempts = 3;

    /** Producer request timeout in seconds. Default: {@code 30}. */
    private int timeoutSeconds = 30;

    /** Async thread pool configuration for fire-and-forget publishing. */
    private AsyncConfig async = new AsyncConfig();

    /** Kafka producer tuning parameters for high throughput + low latency. */
    private ProducerConfig producer = new ProducerConfig();

    /**
     * Async thread pool configuration.
     * The pool is dedicated to Kafka publishing — it does not share threads with
     * the application's other async operations.
     */
    @Data
    public static class AsyncConfig {

        /** Core threads always kept alive. Default: {@code 2}. */
        private int corePoolSize = 2;

        /** Maximum threads (used under burst load). Default: {@code 10}. */
        private int maxPoolSize = 10;

        /**
         * Bounded queue capacity for pending publish tasks.
         * When full, the submitting thread executes the task inline (CallerRunsPolicy),
         * providing natural backpressure without dropping events. Default: {@code 500}.
         */
        private int queueCapacity = 500;

        /** Thread name prefix for operational identification in thread dumps. */
        private String threadNamePrefix = "kafka-event-async-";

        /**
         * Seconds to wait for in-flight publishing tasks to complete during graceful shutdown.
         * Increase this value for high-TPS deployments where the queue may hold many pending events.
         * Default: {@code 30}.
         */
        private int awaitTerminationSeconds = 30;
    }

    /**
     * Kafka producer configuration.
     * Defaults are tuned for high throughput with low latency suitable for async event publishing.
     * Consumers should tune these values based on their throughput and latency requirements.
     */
    @Data
    public static class ProducerConfig {

        /**
         * Number of acknowledgments required from the broker.
         * {@code "1"} = leader acknowledges (fast, some durability).
         * {@code "all"} = all replicas acknowledge (slower, maximum durability).
         * Default: {@code "1"}.
         */
        private String acks = "1";

        /**
         * Batch size in bytes. Larger batches improve throughput at the cost of slight latency.
         * Default: {@code 65536} (64KB).
         */
        private int batchSize = 65536;

        /**
         * Time the producer will wait for additional records before sending a batch.
         * {@code 0} = send immediately (lowest latency, lower throughput).
         * {@code 5} = wait 5ms to accumulate a batch (balanced).
         * Default: {@code 5}.
         */
        private int lingerMs = 5;

        /**
         * Total memory available for record buffering.
         * Default: {@code 67108864} (64MB).
         */
        private long bufferMemory = 67108864L;

        /**
         * Compression algorithm for record batches.
         * {@code "lz4"} offers the lowest CPU overhead and fastest speed — recommended for
         * latency-sensitive async publishing.
         * Options: none, gzip, snappy, lz4, zstd.
         * Default: {@code "lz4"}.
         */
        private String compressionType = "lz4";
    }
}
