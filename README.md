# kafka-event-lib

> A production-grade, fire-and-forget Kafka event publishing library with built-in resilience,
> structured Splunk-ready logging, failure recovery, and zero impact on the calling service.

![Java](https://img.shields.io/badge/Java-17-blue)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.0.2-brightgreen)
![Kafka](https://img.shields.io/badge/Kafka-Event%20Publishing-black)
![Build](https://img.shields.io/badge/build-Maven-red)

---

## Table of Contents

1. [Overview](#overview)
2. [Goals Achieved](#goals-achieved)
3. [Architecture Overview](#architecture-overview)
4. [Design Patterns](#design-patterns)
5. [Project Structure](#project-structure)
6. [Core Components](#core-components)
7. [Event Mapping](#event-mapping)
8. [Error Handling & Resilience](#error-handling--resilience)
9. [Observability & Metrics](#observability--metrics)
10. [Getting Started](#getting-started)
11. [Failure Recovery](#failure-recovery)
12. [Configuration Reference](#configuration-reference)
13. [Thread Pool Sizing](#thread-pool-sizing)
14. [Monitoring](#monitoring)
15. [Best Practices](#best-practices)
16. [Dependencies](#dependencies)

---

## Overview

`kafka-event-lib` is a reusable **Spring Boot auto-configuration library** that provides
fire-and-forget Kafka event publishing with:

- **Zero impact on the calling service** — all publishing runs on a dedicated isolated thread pool
- **Kafka failure fallback logging** — full event payloads written to a recovery file when Kafka is unavailable
- **Structured Splunk-ready logging** — standardized log events with latency, partition, offset, and correlation IDs
- **Micrometer metrics** — per-event latency timers and counters for Prometheus/Grafana
- **High-volume ready** — tuned defaults handle 50M+ events/day; configurations provided for 100–1000 TPS
- **No boilerplate** — Spring Boot auto-configuration activates automatically when added as a Maven dependency

This library is packaged as a **reusable JAR** (not a fat executable). Consumer applications
add it as a Maven dependency and configure it via `application.yml`.

---

## Goals Achieved

| Goal | How |
|------|-----|
| Zero impact on HTTP latency | All publishing is async on `kafkaEventExecutor` thread pool — never blocks the HTTP thread |
| Fire-and-forget | `publishIfEnabled()` returns immediately; `CompletableFuture` managed internally |
| No data loss | Kafka failure fallback: full JSON payload written to `kafka-event-failures.log` |
| Natural backpressure | `CallerRunsPolicy` — when queue is full, HTTP thread absorbs the task (no drops, no data loss) |
| Resilience | `KafkaEventPublishingService` swallows all exceptions — Kafka failures never propagate |
| Always injectable | `KafkaEventPublishingService` bean always present, even when `kafka-event.enabled=false` |
| Structured observability | 7 standardized log event types with fixed field names for Splunk dashboards |
| Per-event latency | `latency_ms` logged on every `KAFKA_EVENT_SUCCESS` / `KAFKA_EVENT_FAILURE` |
| Micrometer metrics | `kafka.event.latency` timer + `kafka.event.count` counter per event, tagged by event/topic/status/app |
| High-volume ready | Pre-validated configurations for 100–1000 TPS; 50M events/day deployment guide included |
| Reflection-based mapping | `@KafkaField` annotation — zero-boilerplate field extraction with reflection caching |
| Graceful shutdown | Thread pool waits for in-flight tasks (configurable `awaitTerminationSeconds`) |
| Configurable | All parameters driven from `application.yml` — no hardcoded values |
| Testable | `@ConditionalOnMissingBean` allows mocking any component; `SimpleMeterRegistry` in tests |

---

## Architecture Overview

```
Caller (REST Controller / Service)
        │
        │  inject KafkaEventPublishingService
        ▼
KafkaEventPublishingService.publishIfEnabled(eventName, data, mapper)
        │
        ├── kafka-event.enabled=false  ──→ KAFKA_EVENT_SKIPPED (log) → return immediately
        │
        ├── publisher unavailable      ──→ KAFKA_EVENT_SKIPPED (log) → return immediately
        │
        └── enabled + publisher ready
                │
                ├── mapper.map(data)   ──→ Map<String, Object> payload
                │
                ├── KAFKA_EVENT_ENQUEUED (log)
                │
                └── publisher.publishAsync(eventName, payload, schemaVersion)
                        │    [runs on kafkaEventExecutor thread pool]
                        │
                        ├── KafkaEventMetadata.of(...)   ──→ timestamp + correlationId (UUID)
                        ├── KafkaEventEnvelope(metadata, payload)
                        ├── objectMapper.writeValueAsString(envelope)
                        │       └── on failure ──→ KAFKA_SERIALIZATION_FAILURE (log + failure file)
                        │
                        ├── KAFKA_EVENT_SUBMIT (log)
                        │
                        └── kafkaTemplate.send(topic, correlationId, json)
                                │
                                ├── on SUCCESS ──→ KAFKA_EVENT_SUCCESS (log: latency_ms, partition, offset)
                                │                ──→ metrics: kafka.event.latency + kafka.event.count (status=SUCCESS)
                                │
                                └── on FAILURE ──→ KAFKA_EVENT_FAILURE (log: latency_ms, error)
                                                 ──→ metrics: kafka.event.count (status=FAILURE)
                                                 ──→ KafkaFailureFileLogger.logSendFailure(...)
                                                 ──→ kafka-event-failures.log (full JSON payload)
```

---

## Design Patterns

### 1. Fire-and-Forget (Async Isolation)
`KafkaEventPublisher.publishAsync()` is annotated with `@Async("kafkaEventExecutor")`.
The dedicated `kafkaEventExecutor` thread pool is completely isolated from the application's
default async executor. HTTP request threads never wait for Kafka acknowledgment.

### 2. CallerRunsPolicy Backpressure
When the `kafkaEventExecutor` queue is full, `ThreadPoolExecutor.CallerRunsPolicy` runs
the task inline on the submitting thread (typically the HTTP thread). This provides natural
backpressure without dropping events — the caller slows down rather than losing data.

### 3. Two-Tier Autoconfiguration
- **Tier 1 (always active):** `KafkaEventPublishingService` and `KafkaEventProperties`
- **Tier 2 (conditional on `kafka-event.enabled=true`):** producer factory, template, thread pool, publisher

This guarantees the service is always safely injectable regardless of whether Kafka is configured.

### 4. Reflection Caching
`ReflectionEventMapper` caches field metadata in a `ConcurrentHashMap` per class.
After the first invocation, field lookup is O(1). The JVM compiles hot paths after a few
hundred calls, making reflection overhead negligible at production volume.

### 5. Failure Payload Capture
`KafkaFailureFileLogger` uses a dedicated SLF4J logger (`com.prem.kafka.event.failure`)
that logback routes to a separate file (`kafka-event-failures.log`). This file serves as
a last-resort payload store for recovery and auditing.

---

## Project Structure

```
kafka-event-lib/
├── src/
│   ├── main/
│   │   ├── java/com/prem/kafka/event/
│   │   │   ├── KafkaEventEnvelope.java          # Immutable record: metadata + payload
│   │   │   ├── KafkaEventMetadata.java          # Immutable record: eventName, topic, correlationId, timestamp
│   │   │   ├── EventMapper.java                 # Functional interface for custom mapping
│   │   │   ├── KafkaEventPublisher.java         # Async publisher with structured logging + metrics
│   │   │   ├── KafkaEventPublishingService.java # Always-present facade (safe no-op when disabled)
│   │   │   ├── KafkaFailureFileLogger.java      # Failure payload file logger
│   │   │   ├── annotation/
│   │   │   │   └── KafkaField.java              # Annotation for reflection-based field extraction
│   │   │   ├── mapper/
│   │   │   │   └── ReflectionEventMapper.java   # Annotation-driven mapper with reflection caching
│   │   │   └── autoconfigure/
│   │   │       ├── KafkaEventAutoConfiguration.java  # Spring Boot auto-configuration
│   │   │       └── KafkaEventProperties.java         # Bound from kafka-event.* in application.yml
│   │   └── resources/
│   │       ├── logback-spring.xml               # Reference logging config (dual-file appenders)
│   │       └── META-INF/spring/
│   │           └── org.springframework.boot.autoconfigure.AutoConfiguration.imports
│   └── test/
│       └── java/com/prem/kafka/event/           # 114 unit + integration tests
├── SPLUNK_MONITORING.md                         # ASG monitoring guide + Splunk queries + runbook
├── THREAD_POOL_CONFIGURATIONS.md                # TPS-based YAML configs (100–1000 TPS)
└── README.md                                    # This file
```

---

## Core Components

### `KafkaEventPublishingService`

The **always-present facade**. Safe to inject in any Spring component.
When `kafka-event.enabled=false`, all calls are silent no-ops. Exceptions are always swallowed.

```java
@Autowired
private KafkaEventPublishingService kafkaEventPublishingService;

// Using annotation-based reflection mapping:
kafkaEventPublishingService.publishIfEnabled(
    "OrderPlaced",
    orderResponse,
    ReflectionEventMapper.INSTANCE
);

// Using a custom mapper:
kafkaEventPublishingService.publishIfEnabled(
    "OrderPlaced",
    orderResponse,
    order -> Map.of(
        "orderId", order.getId(),
        "amount", order.getAmount()
    )
);
```

---

### `KafkaEventPublisher`

The actual async publisher. Only created when `kafka-event.enabled=true`.
Runs entirely on `kafkaEventExecutor`. Emits structured log events and records metrics.

**Emitted log events:**
| Event | Level | When |
|-------|-------|------|
| `KAFKA_EVENT_SUBMIT` | INFO | Before calling `kafkaTemplate.send()` |
| `KAFKA_EVENT_SUCCESS` | INFO | Kafka broker acknowledged |
| `KAFKA_EVENT_FAILURE` | ERROR | Kafka send failed or timed out |
| `KAFKA_SERIALIZATION_FAILURE` | ERROR | JSON serialization failed |

---

### `KafkaFailureFileLogger`

Captures full event JSON payloads to `kafka-event-failures.log` when publishing fails.
Uses a dedicated SLF4J logger (`com.prem.kafka.event.failure`) routed by logback.

**Emitted log events (to failure file only):**
| Event | Level | When |
|-------|-------|------|
| `KAFKA_SEND_FAILURE` | ERROR | Kafka send failed — includes full JSON envelope |
| `KAFKA_SERIALIZATION_FAILURE` | ERROR | Serialization failed — includes raw payload map |

---

### `ReflectionEventMapper`

Annotation-driven mapper that extracts `@KafkaField`-annotated fields via reflection.
Field metadata is cached in a `ConcurrentHashMap` after first invocation.

```java
// Mark fields for inclusion in the Kafka payload:
public record OrderResponse(
    @KafkaField String orderId,
    @KafkaField BigDecimal amount,
    @KafkaField(name = "customerId") String clientId,
    @KafkaField(nested = true) CustomerInfo customer,
    String internalNotes  // NOT annotated — excluded from event
) {}

// Use the singleton instance:
ReflectionEventMapper.INSTANCE
// Or a type-safe instance:
ReflectionEventMapper.forClass(OrderResponse.class)
```

---

### `KafkaEventEnvelope` / `KafkaEventMetadata`

Immutable records representing the published Kafka message structure.

```json
{
  "metadata": {
    "eventName": "OrderPlaced",
    "topic": "kafka-events",
    "schemaVersion": "1.0",
    "timestamp": "2026-02-26T10:30:00Z",
    "correlationId": "550e8400-e29b-41d4-a716-446655440000"
  },
  "payload": {
    "orderId": "ORD-123",
    "amount": 150.00,
    "customerId": "CUST-456"
  }
}
```

The `correlationId` is a UUID generated per event and used as the Kafka message key,
ensuring ordered delivery within a partition for events with the same key.

---

### `KafkaEventAutoConfiguration`

Spring Boot auto-configuration. Registers all beans in two tiers:

**Tier 1 (always):** `KafkaEventProperties`, `KafkaEventPublishingService`

**Tier 2 (when `kafka-event.enabled=true`):**
- `kafkaEventProducerFactory` — `DefaultKafkaProducerFactory` with `MicrometerProducerListener`
- `kafkaEventTemplate` — `KafkaTemplate<String, String>`
- `kafkaEventExecutor` — dedicated `ThreadPoolTaskExecutor`
- `kafkaEventObjectMapper` — `ObjectMapper` with `JavaTimeModule`
- `kafkaFailureFileLogger` — `KafkaFailureFileLogger`
- `kafkaEventPublisher` — `KafkaEventPublisher`

All Tier-2 beans are `@ConditionalOnMissingBean` — override any with your own bean.

---

## Event Mapping

Two approaches are supported:

### Approach 1: `@KafkaField` Annotation (Recommended)

Annotate the fields of your domain object. `ReflectionEventMapper.INSTANCE` handles extraction.

```java
public record ProfileResponse(
    @KafkaField String clientId,
    @KafkaField String email,
    @KafkaField(name = "profileVersion") int version,
    @KafkaField(nested = true) AddressInfo address,
    String internalToken   // excluded — no @KafkaField
) {}

// Publish:
publishingService.publishIfEnabled("ProfileFetched", profile, ReflectionEventMapper.INSTANCE);
```

### Approach 2: Custom `EventMapper<T>` Lambda

Full control over which fields and how they're named:

```java
EventMapper<ProfileResponse> mapper = profile -> Map.of(
    "clientId", profile.clientId(),
    "email", profile.email(),
    "fetchedAt", Instant.now().toString()
);

publishingService.publishIfEnabled("ProfileFetched", profile, mapper);
```

Custom mappers can also override the schema version:
```java
EventMapper<ProfileResponse> mapper = new EventMapper<>() {
    public Map<String, Object> map(ProfileResponse p) { ... }
    public String schemaVersion() { return "2.0"; }
};
```

---

## Error Handling & Resilience

### Data Loss Prevention

| Scenario | Library Behavior | Data Lost? |
|----------|-----------------|------------|
| Kafka broker down | Producer retries `retry-attempts` times; full payload written to failure file | No |
| Serialization failure | JSON error logged; raw payload written to failure file | No |
| Thread pool queue full | `CallerRunsPolicy` — HTTP thread handles publish inline | No |
| Application crash during async publish | In-flight tasks given `awaitTerminationSeconds` to complete | Possible for in-flight only |
| `kafka-event.enabled=false` | Event silently skipped (logged as `KAFKA_EVENT_SKIPPED`) | By design |
| `acks=1` + leader failure | Message may not replicate before leader dies | Possible — use `acks=all` for critical data |

### Caller Protection

`KafkaEventPublishingService` wraps ALL operations in `try/catch(Exception)`.
**No exception can ever propagate to the calling REST controller or service method.**
This is the primary resilience guarantee of the library.

### Graceful Shutdown

When the Spring context closes (e.g., during a rolling deploy):
1. `kafkaEventExecutor` stops accepting new tasks
2. Waits up to `awaitTerminationSeconds` (configurable) for in-flight tasks to complete
3. Remaining queued tasks are handed off to the CallerRunsPolicy before shutdown
4. `DefaultKafkaProducerFactory` flushes and closes the underlying Kafka producer

For high-TPS deployments (>500 TPS), increase `await-termination-seconds` to allow the
full queue to drain during shutdown (see `THREAD_POOL_CONFIGURATIONS.md`).

---

## Observability & Metrics

### Micrometer Metrics

| Metric | Type | Tags | Description |
|--------|------|------|-------------|
| `kafka.event.latency` | Timer | `event_name`, `topic`, `status`, `application` | End-to-end publish latency |
| `kafka.event.count` | Counter | `event_name`, `topic`, `status`, `application` | Total events published |
| `kafka.producer.record-send-rate` | Gauge | `application` | Records sent per second (from `MicrometerProducerListener`) |
| `kafka.producer.record-error-rate` | Gauge | `application` | Error rate per second |
| `kafka.producer.request-latency-avg` | Timer | `application` | Average producer request latency |
| `kafka.producer.batch-size-avg` | Gauge | `application` | Average batch size in bytes |

Metrics are automatically exposed via Spring Boot Actuator at `/actuator/prometheus`.

### Status Tag Values

| Status | When |
|--------|------|
| `SUCCESS` | Kafka broker acknowledged |
| `FAILURE` | Send failed (network, timeout, broker error) |
| `SERIALIZATION_ERROR` | Jackson could not serialize the payload |

### Structured Log Events (Splunk)

All log lines use fixed prefix markers and consistent field names. See `SPLUNK_MONITORING.md`
for full documentation, Splunk search queries, and alert configurations.

| Log Event | Logger Level | Key Fields |
|-----------|-------------|------------|
| `KAFKA_EVENT_ENQUEUED` | INFO | `eventName`, `dataType`, `schemaVersion` |
| `KAFKA_EVENT_SUBMIT` | INFO | `eventName`, `topic`, `correlationId`, `application`, `thread` |
| `KAFKA_EVENT_SUCCESS` | INFO | `eventName`, `topic`, `correlationId`, `latency_ms`, `partition`, `offset`, `application` |
| `KAFKA_EVENT_FAILURE` | ERROR | `eventName`, `topic`, `correlationId`, `latency_ms`, `application`, `error` |
| `KAFKA_SERIALIZATION_FAILURE` | ERROR | `eventName`, `topic`, `correlationId`, `application`, `error` |
| `KAFKA_EVENT_SKIPPED` | INFO | `eventName`, `reason` |
| `KAFKA_EVENT_ENQUEUE_ERROR` | ERROR | `eventName`, `error` |
| `KAFKA_SEND_FAILURE` *(failure file)* | ERROR | `eventName`, `topic`, `correlationId`, `payload` |

---

## Getting Started

### 1. Add Maven Dependency

```xml
<dependency>
    <groupId>com.prem</groupId>
    <artifactId>kafka-event-lib</artifactId>
    <version>1.0.0</version>
</dependency>
```

### 2. Configure `application.yml`

```yaml
kafka-event:
  enabled: true
  application-tag: "my-service"
  bootstrap-servers: "kafka-broker:9092"
  topic: "my-service-events"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 8
    max-pool-size: 16
    queue-capacity: 5000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 45
  producer:
    acks: "1"
    batch-size: 131072
    linger-ms: 5
    buffer-memory: 67108864
    compression-type: "lz4"
```

### 3. Configure Logging (`logback-spring.xml`)

Copy or merge the reference logging configuration from
`src/main/resources/logback-spring.xml` in this library into your application's
`logback-spring.xml`. The key section is:

```xml
<!-- Failure payload logger — routes to dedicated file for recovery -->
<logger name="com.prem.kafka.event.failure" level="ERROR" additivity="false">
    <appender-ref ref="CONSOLE"/>
    <appender-ref ref="ASYNC_FAILURE_FILE"/>
</logger>

<!-- Main library logger -->
<logger name="com.prem.kafka.event" level="INFO" additivity="false">
    <appender-ref ref="CONSOLE"/>
    <appender-ref ref="ASYNC_FILE"/>
</logger>
```

### 4. Annotate Your Domain Object

```java
public record OrderResponse(
    @KafkaField String orderId,
    @KafkaField BigDecimal amount,
    @KafkaField String status,
    String internalAuditId     // not annotated — excluded from event
) {}
```

### 5. Inject and Publish

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final KafkaEventPublishingService kafkaEventPublishingService;

    public OrderResponse placeOrder(OrderRequest request) {
        OrderResponse response = processOrder(request);

        // Fire-and-forget — returns immediately, never throws
        kafkaEventPublishingService.publishIfEnabled(
            "OrderPlaced",
            response,
            ReflectionEventMapper.INSTANCE
        );

        return response;  // HTTP response is not delayed by Kafka
    }
}
```

---

## Failure Recovery

When Kafka is unavailable, event payloads are written to `kafka-event-failures.log`.

### Check for Failures
```bash
# Check if any failures occurred:
tail -50 logs/kafka-event-failures.log

# Count failures in the last hour:
grep "$(date +%Y-%m-%d)" logs/kafka-event-failures.log | wc -l
```

### Extract and Replay Payloads
```bash
# Extract all failure payloads:
grep "KAFKA_SEND_FAILURE" logs/kafka-event-failures.log \
  | sed 's/.*payload=\(.*\)/\1/' \
  > /tmp/failed-payloads.json

# Replay to Kafka (once broker is healthy):
kafka-console-producer.sh \
  --bootstrap-server kafka-broker:9092 \
  --topic your-topic \
  < /tmp/failed-payloads.json
```

See `SPLUNK_MONITORING.md` → *Failure File Recovery Procedure* for detailed steps.

---

## Configuration Reference

### Full `kafka-event.*` Property Reference

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `kafka-event.enabled` | boolean | `false` | Enable Kafka event publishing |
| `kafka-event.application-tag` | string | `unknown-app` | Application tag on all metrics |
| `kafka-event.bootstrap-servers` | string | `localhost:9092` | Kafka broker addresses |
| `kafka-event.topic` | string | `kafka-events` | Default Kafka topic |
| `kafka-event.retry-attempts` | int | `3` | Producer-level retry count |
| `kafka-event.timeout-seconds` | int | `30` | Producer request timeout |
| `kafka-event.metrics-enabled` | boolean | `true` | Enable Micrometer metric recording |
| `kafka-event.latency-metric-name` | string | `kafka.event.latency` | Timer metric name |
| `kafka-event.count-metric-name` | string | `kafka.event.count` | Counter metric name |
| **Async Thread Pool** | | | |
| `kafka-event.async.core-pool-size` | int | `2` | Core threads always alive |
| `kafka-event.async.max-pool-size` | int | `10` | Max threads under burst load |
| `kafka-event.async.queue-capacity` | int | `500` | Pending task queue size |
| `kafka-event.async.thread-name-prefix` | string | `kafka-event-async-` | Thread name prefix |
| `kafka-event.async.await-termination-seconds` | int | `30` | Graceful shutdown wait time |
| **Producer** | | | |
| `kafka-event.producer.acks` | string | `"1"` | Broker acknowledgment mode (`"1"` or `"all"`) |
| `kafka-event.producer.batch-size` | int | `65536` | Batch size in bytes |
| `kafka-event.producer.linger-ms` | int | `5` | Batch accumulation wait time |
| `kafka-event.producer.buffer-memory` | long | `67108864` | Producer buffer memory in bytes |
| `kafka-event.producer.compression-type` | string | `lz4` | Compression (`none`, `gzip`, `snappy`, `lz4`, `zstd`) |

---

## Thread Pool Sizing

Pre-validated configurations for every TPS tier from 100 to 1000 TPS are documented in:

**[THREAD_POOL_CONFIGURATIONS.md](./THREAD_POOL_CONFIGURATIONS.md)**

This document includes:
- Ready-to-use YAML blocks for each TPS tier
- 50M events/day production configuration and JVM recommendations
- Producer configuration guidance (`acks`, `linger-ms`, `compression-type`)
- How to detect and respond to thread pool queue overflow

---

## Monitoring

Full Splunk monitoring guide for the Application Support Group (ASG):

**[SPLUNK_MONITORING.md](./SPLUNK_MONITORING.md)**

Includes:
- All log event types with field descriptions and example log lines
- 10 ready-to-use Splunk search queries
- Recommended dashboard panels
- Alert thresholds (P1/P2/P3) with notification channels
- Runbook for common failure scenarios
- Failure file recovery procedure

---

## Best Practices

1. **Always set `application-tag`** — enables per-service filtering in metrics and Splunk
2. **Use `acks=all` for financial or compliance events** — enables idempotence; prevents duplicates
3. **Size thread pool before go-live** — use `THREAD_POOL_CONFIGURATIONS.md` based on expected TPS
4. **Monitor the failure log** — set up Splunk alerts on `kafka-event-failures.log` growth
5. **Use `@KafkaField` selectively** — only annotate fields that should be in the event; exclude PII/internal fields
6. **Set `await-termination-seconds` appropriately** — for high-TPS, set to `queue_capacity / TPS` to drain the full queue on shutdown
7. **Do not await the CompletableFuture** — `publishIfEnabled()` is fire-and-forget; the future is internal
8. **Configure the failure logger in logback** — without the `com.prem.kafka.event.failure` logger in `logback-spring.xml`, failure payloads go to the default appender only

---

## Dependencies

| Dependency | Version | Purpose |
|-----------|---------|---------|
| `spring-kafka` | 4.0.x | Kafka producer with `KafkaTemplate` |
| `spring-boot-autoconfigure` | 4.0.2 | `@AutoConfiguration`, `@ConditionalOn*` |
| `jackson-databind` | 2.x | JSON serialization of event envelopes |
| `jackson-datatype-jsr310` | 2.x | ISO-8601 serialization of `Instant`, `LocalDate` |
| `micrometer-core` | 1.x | Timer, Counter, `MicrometerProducerListener` |
| `slf4j-api` | 2.x | Logging facade |
| `lombok` | 1.18.x | `@Slf4j`, `@RequiredArgsConstructor`, `@Data` |
| `spring-boot-starter-test` | 4.0.2 | Unit tests |
| `spring-kafka-test` | 4.0.x | Embedded Kafka for integration tests |
