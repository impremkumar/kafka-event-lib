# Thread Pool Configurations — kafka-event-lib

> **Purpose:** Ready-to-use YAML configuration blocks for each TPS tier.
> Copy the block that matches your expected throughput into your `application.yml`.

---

## Table of Contents

1. [How to Choose Your Configuration](#how-to-choose-your-configuration)
2. [Sizing Methodology](#sizing-methodology)
3. [Configuration Table Summary](#configuration-table-summary)
4. [YAML Configuration Blocks (100–1000 TPS)](#yaml-configuration-blocks)
5. [50M Events Per Day Recommendation](#50m-events-per-day-recommendation)
6. [Producer Configuration Guidance](#producer-configuration-guidance)
7. [Monitoring Thread Pool Health](#monitoring-thread-pool-health)

---

## How to Choose Your Configuration

1. **Measure your current peak TPS** using Splunk (see `SPLUNK_MONITORING.md`, Query #10)
2. **Select the config block** for the next tier above your peak (e.g., if peak is 380 TPS, use 400 TPS config)
3. **Paste the block** into your `application.yml`
4. **Restart** the application and monitor CallerRunsPolicy activations
5. **Scale up further** if CallerRunsPolicy fires frequently (see `SPLUNK_MONITORING.md` RUN-004)

> **CallerRunsPolicy indicator:** When the async thread pool queue is full, the HTTP request thread
> executes the Kafka publish inline. This protects against data loss but increases HTTP latency.
> If you see this frequently, move to the next TPS tier.

---

## Sizing Methodology

### Core Formula
```
core_threads  = ceil(TPS × avg_kafka_latency_seconds × safety_factor)
max_threads   = core_threads × 2
queue_capacity = TPS × buffer_seconds
```

### Assumptions
| Parameter | Value | Notes |
|-----------|-------|-------|
| Average Kafka send latency | 10ms | Includes linger_ms=5 + broker RTT on LAN |
| Safety factor | 1.5 | Headroom for latency spikes |
| Queue buffer duration | 10 seconds | Time to absorb bursts before CallerRunsPolicy fires |
| Kafka `linger-ms` | 5ms (≤500 TPS), 10ms (>500 TPS) | Higher linger improves batching at high TPS |

### Example (500 TPS)
```
core_threads   = ceil(500 × 0.010 × 1.5) = ceil(7.5) = 8
max_threads    = 8 × 2 = 16
queue_capacity = 500 × 10 = 5,000
```

---

## Configuration Table Summary

| TPS | core-pool-size | max-pool-size | queue-capacity | buffer-memory | batch-size | linger-ms | acks |
|-----|----------------|---------------|----------------|---------------|------------|-----------|------|
| 100 | 2 | 4 | 1,000 | 32MB | 32KB | 5 | 1 |
| 200 | 4 | 8 | 2,000 | 32MB | 64KB | 5 | 1 |
| 300 | 4 | 8 | 3,000 | 64MB | 64KB | 5 | 1 |
| 400 | 6 | 12 | 4,000 | 64MB | 64KB | 5 | 1 |
| 500 | 8 | 16 | 5,000 | 64MB | 128KB | 5 | 1 |
| 600 | 10 | 20 | 6,000 | 128MB | 128KB | 5 | 1 |
| 700 | 12 | 24 | 7,000 | 128MB | 256KB | 10 | 1 |
| 800 | 14 | 28 | 8,000 | 128MB | 256KB | 10 | 1 |
| 900 | 16 | 32 | 9,000 | 256MB | 256KB | 10 | 1 |
| 1000 | 20 | 40 | 10,000 | 256MB | 256KB | 10 | 1 |

> **For maximum durability (no data loss on broker failure):** Change `acks: "1"` → `acks: "all"`.
> This enables idempotent production automatically. Expect 15-30% higher latency.

---

## YAML Configuration Blocks

### 100 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 2
    max-pool-size: 4
    queue-capacity: 1000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 30
  producer:
    acks: "1"
    batch-size: 32768        # 32 KB
    linger-ms: 5
    buffer-memory: 33554432  # 32 MB
    compression-type: "lz4"
```

---

### 200 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 4
    max-pool-size: 8
    queue-capacity: 2000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 30
  producer:
    acks: "1"
    batch-size: 65536        # 64 KB
    linger-ms: 5
    buffer-memory: 33554432  # 32 MB
    compression-type: "lz4"
```

---

### 300 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 4
    max-pool-size: 8
    queue-capacity: 3000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 30
  producer:
    acks: "1"
    batch-size: 65536        # 64 KB
    linger-ms: 5
    buffer-memory: 67108864  # 64 MB
    compression-type: "lz4"
```

---

### 400 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 6
    max-pool-size: 12
    queue-capacity: 4000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 30
  producer:
    acks: "1"
    batch-size: 65536        # 64 KB
    linger-ms: 5
    buffer-memory: 67108864  # 64 MB
    compression-type: "lz4"
```

---

### 500 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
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
    batch-size: 131072       # 128 KB
    linger-ms: 5
    buffer-memory: 67108864  # 64 MB
    compression-type: "lz4"
```

---

### 600 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 10
    max-pool-size: 20
    queue-capacity: 6000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 45
  producer:
    acks: "1"
    batch-size: 131072        # 128 KB
    linger-ms: 5
    buffer-memory: 134217728  # 128 MB
    compression-type: "lz4"
```

---

### 700 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 12
    max-pool-size: 24
    queue-capacity: 7000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 60
  producer:
    acks: "1"
    batch-size: 262144        # 256 KB
    linger-ms: 10             # Higher linger improves batching at this volume
    buffer-memory: 134217728  # 128 MB
    compression-type: "lz4"
```

---

### 800 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 14
    max-pool-size: 28
    queue-capacity: 8000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 60
  producer:
    acks: "1"
    batch-size: 262144        # 256 KB
    linger-ms: 10
    buffer-memory: 134217728  # 128 MB
    compression-type: "lz4"
```

---

### 900 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 16
    max-pool-size: 32
    queue-capacity: 9000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 60
  producer:
    acks: "1"
    batch-size: 262144        # 256 KB
    linger-ms: 10
    buffer-memory: 268435456  # 256 MB
    compression-type: "lz4"
```

---

### 1000 TPS

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker:9092"
  topic: "your-topic"
  retry-attempts: 3
  timeout-seconds: 30
  async:
    core-pool-size: 20
    max-pool-size: 40
    queue-capacity: 10000
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 90  # Allow large queue to drain on shutdown
  producer:
    acks: "1"
    batch-size: 262144        # 256 KB
    linger-ms: 10
    buffer-memory: 268435456  # 256 MB
    compression-type: "lz4"
```

---

## 50M Events Per Day Recommendation

**50 million events/day** works out to:

```
50,000,000 / 86,400 seconds = ~578 events/second average
Peak load (2× average)      = ~1,156 TPS
Peak load (3× average)      = ~1,734 TPS
```

### Recommended Production Configuration for 50M Events/Day

Use the **1000 TPS config** as the baseline and scale as needed:

```yaml
kafka-event:
  enabled: true
  application-tag: "your-service-name"
  bootstrap-servers: "kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092"
  topic: "your-topic"
  retry-attempts: 5            # Higher retries for production resilience
  timeout-seconds: 60          # Allow more time for broker recovery
  async:
    core-pool-size: 20
    max-pool-size: 50          # Extra headroom for 3× peak spikes
    queue-capacity: 15000      # 15-second buffer at 1000 TPS
    thread-name-prefix: "kafka-event-async-"
    await-termination-seconds: 120  # Allow full queue drain during rolling deploys
  producer:
    acks: "all"                # Maximum durability at this scale — enables idempotence
    batch-size: 524288         # 512 KB — maximize throughput at high volume
    linger-ms: 10              # Batch aggressively
    buffer-memory: 536870912   # 512 MB — large buffer for traffic spikes
    compression-type: "lz4"   # Fastest compression — reduces broker I/O by 60-70%
```

### JVM Recommendations for 50M Events/Day

```bash
# Recommended JVM flags for high-throughput event publishing
JAVA_OPTS="-Xms2g -Xmx4g \
           -XX:+UseG1GC \
           -XX:MaxGCPauseMillis=100 \
           -XX:G1HeapRegionSize=16m \
           -XX:+ParallelRefProcEnabled \
           -Djava.util.concurrent.ForkJoinPool.common.parallelism=20"
```

### Infrastructure Recommendations

| Component | Minimum | Recommended |
|-----------|---------|-------------|
| Application CPU cores | 4 | 8+ |
| Application heap | 2 GB | 4-8 GB |
| Kafka brokers | 3 | 5+ |
| Kafka topic partitions | 10 | 20-50 |
| Kafka replication factor | 2 | 3 |
| Network bandwidth (app→Kafka) | 100 Mbps | 1 Gbps |

---

## Producer Configuration Guidance

### `acks` — Acknowledgment Mode

| Setting | Durability | Latency | Use Case |
|---------|-----------|---------|----------|
| `"1"` (default) | Leader ack only — up to 1 event lost on leader failure | Lowest | Non-critical events, analytics |
| `"all"` | All in-sync replicas ack — no data loss | +15-30ms | Financial events, audit trails, compliance |
| `"0"` | No ack — fire and forget at producer level | Lowest | Logs, metrics (extreme throughput only) |

> **Recommendation for 50M events/day financial or compliance use cases:** Always use `acks: "all"`.
> For `acks: "all"`, idempotent production is automatically enabled by the library.

### `linger-ms` — Batch Accumulation Time

| Value | Behavior | Best For |
|-------|---------|----------|
| `0` | Send immediately | Ultra-low latency (<5ms) requirements |
| `5` (default) | 5ms wait for batch | Balanced latency/throughput (≤500 TPS) |
| `10` | 10ms wait for batch | High throughput (>500 TPS) — reduces broker I/O |
| `20` | 20ms wait for batch | Very high throughput (>1000 TPS) — maximize batching |

### `compression-type` — Compression Algorithm

| Algorithm | CPU Cost | Compression Ratio | Best For |
|-----------|----------|-------------------|----------|
| `none` | 0 | 1:1 | Encrypted payloads already compressed |
| `lz4` (default) | Very low | ~2:1 | Recommended for all cases — fastest |
| `snappy` | Low | ~2:1 | Alternative to lz4 |
| `gzip` | Medium | ~3:1 | When bandwidth is severely constrained |
| `zstd` | Medium | ~3.5:1 | Best ratio for text-heavy payloads |

---

## Monitoring Thread Pool Health

After deploying a new configuration, verify it is working correctly:

### 1. Verify thread pool started with correct settings
```
grep "kafkaEventExecutor configured" logs/kafka-event-lib.log
```
Expected output:
```
kafkaEventExecutor configured: corePoolSize=20, maxPoolSize=40, queueCapacity=10000, prefix=kafka-event-async-, awaitTerminationSeconds=90
```

### 2. Verify no CallerRunsPolicy firing
From Splunk (Query #9 in `SPLUNK_MONITORING.md`):
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SUBMIT
| rex "thread=(?<thread>\S+)"
| search thread!=kafka-event-async-*
| stats count
```
This count should be 0 under normal operation. Any non-zero value means the queue is overflowing.

### 3. Check current throughput against config capacity
```splunk
index=YOUR_INDEX KAFKA_EVENT_SUCCESS earliest=-1m
| stats count as events_last_minute
| eval tps=round(events_last_minute/60, 1)
```
Ensure measured TPS is within the configured tier.
