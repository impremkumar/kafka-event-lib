# Splunk Monitoring Guide — kafka-event-lib

> **Audience:** Application Support Group (ASG) and On-Call Engineers
> **Library:** kafka-event-lib — fire-and-forget Kafka event publisher
> **Last Updated:** 2026-02-26

---

## Table of Contents

1. [Overview](#overview)
2. [Log File Locations](#log-file-locations)
3. [Log Event Reference](#log-event-reference)
4. [Splunk Search Queries](#splunk-search-queries)
5. [Dashboards](#dashboards)
6. [Alert Thresholds & Notifications](#alert-thresholds--notifications)
7. [Runbook — What to Do When Alerts Fire](#runbook)
8. [Failure File Recovery Procedure](#failure-file-recovery-procedure)

---

## Overview

`kafka-event-lib` publishes domain events to Kafka asynchronously (fire-and-forget). It emits
structured log lines with fixed keyword prefixes (e.g., `KAFKA_EVENT_SUCCESS`) that are easy
to search and aggregate in Splunk.

Every log line contains key-value pairs that Splunk can extract as fields. Use these fields
to build dashboards, alert on failure rates, and monitor per-event latency.

---

## Log File Locations

| File | Purpose | Retention |
|------|---------|-----------|
| `logs/kafka-event-lib.log` | General library activity — submits, success, failures, config | 7 days |
| `logs/kafka-event-failures.log` | **Failure recovery file** — full JSON payloads that failed to publish | 30 days |
| `logs/archived/kafka-event-lib.*.log.gz` | Compressed daily archives (main log) | 7 days |
| `logs/archived/kafka-event-failures.*.log.gz` | Compressed daily archives (failure log) | 30 days |

> **Important:** `kafka-event-failures.log` is the primary recovery artifact. If Kafka is
> unavailable and events cannot be delivered, their full JSON payloads are written here.
> This file must be monitored and archived to a durable store.

---

## Log Event Reference

All log events use structured key=value pairs. Below is the complete catalogue.

### `KAFKA_EVENT_ENQUEUED`
**Level:** INFO | **Logger:** `com.prem.kafka.event.KafkaEventPublishingService`

Emitted when an event is successfully passed to the async publisher queue.

| Field | Description | Example |
|-------|-------------|---------|
| `eventName` | Logical event type | `OrderPlaced` |
| `dataType` | Java class of the source domain object | `OrderResponse` |
| `schemaVersion` | Payload schema version | `1.0` |

```
KAFKA_EVENT_ENQUEUED eventName=OrderPlaced dataType=OrderResponse schemaVersion=1.0
```

---

### `KAFKA_EVENT_SUBMIT`
**Level:** INFO | **Logger:** `com.prem.kafka.event.KafkaEventPublisher`

Emitted on the async thread just before calling `kafkaTemplate.send()`.

| Field | Description | Example |
|-------|-------------|---------|
| `eventName` | Logical event type | `OrderPlaced` |
| `topic` | Target Kafka topic | `kafka-events` |
| `correlationId` | UUID — Kafka message key, use for tracing | `550e8400-e29b-...` |
| `application` | Service name tag | `payment-service` |
| `thread` | Async thread name | `kafka-event-async-1` |

```
KAFKA_EVENT_SUBMIT eventName=OrderPlaced topic=kafka-events correlationId=550e8400-e29b-41d4-a716-446655440000 application=payment-service thread=kafka-event-async-1
```

---

### `KAFKA_EVENT_SUCCESS`
**Level:** INFO | **Logger:** `com.prem.kafka.event.KafkaEventPublisher`

Emitted when the Kafka broker acknowledges the message.

| Field | Description | Example |
|-------|-------------|---------|
| `eventName` | Logical event type | `OrderPlaced` |
| `topic` | Target Kafka topic | `kafka-events` |
| `correlationId` | UUID for end-to-end tracing | `550e8400-e29b-...` |
| `latency_ms` | End-to-end send latency in milliseconds | `8` |
| `partition` | Kafka partition the message was written to | `2` |
| `offset` | Kafka offset within the partition | `109423` |
| `application` | Service name tag | `payment-service` |

```
KAFKA_EVENT_SUCCESS eventName=OrderPlaced topic=kafka-events correlationId=550e8400-e29b-41d4-a716-446655440000 latency_ms=8 partition=2 offset=109423 application=payment-service
```

---

### `KAFKA_EVENT_FAILURE`
**Level:** ERROR | **Logger:** `com.prem.kafka.event.KafkaEventPublisher`

Emitted when the Kafka broker rejects the message or the send times out.
The full payload is simultaneously written to `kafka-event-failures.log`.

| Field | Description | Example |
|-------|-------------|---------|
| `eventName` | Logical event type | `OrderPlaced` |
| `topic` | Target Kafka topic | `kafka-events` |
| `correlationId` | UUID for tracing | `550e8400-e29b-...` |
| `latency_ms` | Time waited before failure in ms | `30045` |
| `application` | Service name tag | `payment-service` |
| `error` | Exception message | `LEADER_NOT_AVAILABLE` |

```
KAFKA_EVENT_FAILURE eventName=OrderPlaced topic=kafka-events correlationId=550e8400-e29b-41d4-a716-446655440000 latency_ms=30045 application=payment-service error=LEADER_NOT_AVAILABLE
```

---

### `KAFKA_SEND_FAILURE`
**Level:** ERROR | **Logger:** `com.prem.kafka.event.failure` → `kafka-event-failures.log`

Written ONLY to the failure log file. Contains the full serialized JSON payload.

| Field | Description |
|-------|-------------|
| `eventName` | Logical event type |
| `topic` | Target Kafka topic |
| `correlationId` | UUID for tracing |
| `payload` | Complete JSON event envelope (for manual replay) |

```
KAFKA_SEND_FAILURE eventName=OrderPlaced topic=kafka-events correlationId=550e8400-... payload={"metadata":{...},"payload":{...}}
```

---

### `KAFKA_SERIALIZATION_FAILURE`
**Level:** ERROR | **Logger:** `com.prem.kafka.event.KafkaEventPublisher` + `com.prem.kafka.event.failure`

Emitted when Jackson cannot serialize the event payload to JSON. Also written to the failure log.

| Field | Description |
|-------|-------------|
| `eventName` | Logical event type |
| `topic` | Target Kafka topic |
| `correlationId` | UUID for tracing |
| `error` | Serialization exception message |

---

### `KAFKA_EVENT_SKIPPED`
**Level:** INFO | **Logger:** `com.prem.kafka.event.KafkaEventPublishingService`

Emitted when Kafka publishing is disabled or the publisher bean is not available.

| Field | Values |
|-------|--------|
| `eventName` | The event that was skipped |
| `reason` | `kafka-disabled` or `publisher-unavailable` |

---

### `KAFKA_EVENT_ENQUEUE_ERROR`
**Level:** ERROR | **Logger:** `com.prem.kafka.event.KafkaEventPublishingService`

Emitted when an unexpected exception occurs during event mapping or enqueueing.
This does NOT indicate a Kafka failure — it's an application-level error.

---

## Splunk Search Queries

Replace `index=YOUR_INDEX` with your actual Splunk index name.

### 1. All Kafka Events (Last 1 Hour)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*"
| table _time, eventName, topic, correlationId, latency_ms, partition, offset, application
| sort -_time
```

### 2. Success Rate by Event Name (Last 15 Minutes)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" (KAFKA_EVENT_SUCCESS OR KAFKA_EVENT_FAILURE)
| rex "eventName=(?<eventName>\S+)"
| rex "(?<status>KAFKA_EVENT_SUCCESS|KAFKA_EVENT_FAILURE)"
| stats count by eventName, status
| eval success_rate=round(count/(sum(count))*100, 2)
```

### 3. Real-Time Failure Rate (5-Minute Windows)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_FAILURE
| rex "eventName=(?<eventName>\S+)"
| rex "application=(?<application>\S+)"
| timechart span=5m count by eventName
```

### 4. Average Latency by Event Name
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SUCCESS
| rex "eventName=(?<eventName>\S+)"
| rex "latency_ms=(?<latency_ms>\d+)"
| eval latency_ms=tonumber(latency_ms)
| stats avg(latency_ms) as avg_latency_ms, max(latency_ms) as max_latency_ms, p95(latency_ms) as p95_latency_ms by eventName
| sort -avg_latency_ms
```

### 5. P99 Latency Trend (Last 1 Hour)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SUCCESS
| rex "latency_ms=(?<latency_ms>\d+)"
| eval latency_ms=tonumber(latency_ms)
| timechart span=5m p99(latency_ms) as p99_latency_ms
```

### 6. Failures with Payload (from failure log)
```splunk
index=YOUR_INDEX source="*kafka-event-failures*" KAFKA_SEND_FAILURE
| rex "eventName=(?<eventName>\S+)"
| rex "correlationId=(?<correlationId>\S+)"
| rex "payload=(?<payload>.+)"
| table _time, eventName, correlationId, payload
| sort -_time
```

### 7. Serialization Errors
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_SERIALIZATION_FAILURE
| rex "eventName=(?<eventName>\S+)"
| rex "error=(?<error>.+)"
| stats count by eventName, error
```

### 8. Events Skipped (Kafka Disabled)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SKIPPED reason=kafka-disabled
| stats count by _time
| timechart span=1h count
```

### 9. Thread Pool Health (CallerRunsPolicy activation)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SUBMIT
| rex "thread=(?<thread>\S+)"
| search thread!=kafka-event-async-*
| stats count as caller_runs_count by _time
```
> **Note:** If `thread` in `KAFKA_EVENT_SUBMIT` is NOT a `kafka-event-async-*` thread,
> the CallerRunsPolicy fired — the HTTP request thread handled the publish inline.
> High counts here indicate the thread pool queue is overflowing.

### 10. Throughput (Events Per Minute)
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SUCCESS
| timechart span=1m count as events_per_minute
```

---

## Dashboards

### Recommended Splunk Dashboard Panels

| Panel | Query Reference | Chart Type | Refresh |
|-------|----------------|------------|---------|
| Events/min (all event types) | Query #10 | Line chart | 1 min |
| Success vs Failure (15-min window) | Query #2 | Pie chart | 5 min |
| Failure rate trend | Query #3 | Column chart | 1 min |
| Avg / P95 / P99 latency by event | Query #4 | Table | 5 min |
| P99 latency trend | Query #5 | Line chart | 5 min |
| Serialization errors | Query #7 | Table | 5 min |
| CallerRunsPolicy activations | Query #9 | Counter | 1 min |
| Recent failures with payloads | Query #6 | Table | 1 min |

---

## Alert Thresholds & Notifications

### P1 — Critical (PagerDuty — Immediate Response)

| Condition | Threshold | Window | Action |
|-----------|-----------|--------|--------|
| Kafka failure rate | > 10% of events | 5 minutes | Page on-call engineer immediately |
| Consecutive failures for a single event type | > 50 failures | 2 minutes | Page on-call engineer |
| `kafka-event-failures.log` file growing rapidly | > 1 MB/min | Real-time | Page on-call engineer |

**Splunk Alert Query (P1 — Failure Rate):**
```splunk
index=YOUR_INDEX source="*kafka-event-lib*" (KAFKA_EVENT_SUCCESS OR KAFKA_EVENT_FAILURE) earliest=-5m
| rex "(?<status>KAFKA_EVENT_SUCCESS|KAFKA_EVENT_FAILURE)"
| stats count by status
| eval total=sum(count)
| eval failure_pct=round(count/total*100,2)
| where status="KAFKA_EVENT_FAILURE" AND failure_pct > 10
```

---

### P2 — High (Slack #alerts — Investigate Within 15 Minutes)

| Condition | Threshold | Window | Action |
|-----------|-----------|--------|--------|
| Average latency | > 500ms | 5 minutes | Alert Slack channel |
| P99 latency | > 2000ms | 5 minutes | Alert Slack channel |
| CallerRunsPolicy activations | > 100 activations | 1 minute | Alert Slack channel |
| Any `KAFKA_SERIALIZATION_FAILURE` | 1+ occurrence | Any | Alert Slack channel |

---

### P3 — Medium (Email — Investigate Within 2 Hours)

| Condition | Threshold | Window | Action |
|-----------|-----------|--------|--------|
| Any `KAFKA_EVENT_SKIPPED` with `reason=publisher-unavailable` | 1+ occurrence | Any | Email team |
| Failure rate | 5-10% | 5 minutes | Email team |
| `kafka-event-failures.log` non-empty | File exists and has content | Startup | Email team |

---

## Runbook

### RUN-001: High Failure Rate (>10%)

1. **Check Kafka cluster health:**
   - Verify Kafka brokers are reachable: `kafka-topics.sh --bootstrap-server <broker> --list`
   - Check broker disk space, CPU, and network on the Kafka cluster
   - Review Kafka broker logs for `LEADER_NOT_AVAILABLE` or `NOT_ENOUGH_REPLICAS`

2. **Check application logs:**
   ```splunk
   index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_FAILURE earliest=-15m
   | rex "error=(?<error>.+)"
   | stats count by error
   ```
   Identify the root error message.

3. **Check failure log for accumulated payloads:**
   - SSH to the application server
   - `tail -f logs/kafka-event-failures.log`
   - Count the backlog: `wc -l logs/kafka-event-failures.log`

4. **If Kafka is recovering:**
   - Once Kafka is healthy, events will resume publishing automatically (producer retries)
   - Replay failures from `kafka-event-failures.log` if needed (see Recovery Procedure)

5. **Escalation:** If Kafka cluster is not recoverable within 30 minutes, escalate to the Kafka Platform team.

---

### RUN-002: High Latency (P99 > 2000ms)

1. **Check Kafka broker load:**
   - High latency often indicates an overloaded Kafka cluster or network congestion

2. **Check thread pool queue saturation:**
   - Search for CallerRunsPolicy activations (Query #9)
   - If firing frequently, the thread pool queue is full → increase `kafka-event.async.queue-capacity`
   - Refer to `THREAD_POOL_CONFIGURATIONS.md` for appropriate settings at current TPS

3. **Check producer batch settings:**
   - If `linger-ms` is high (>10ms), events batch longer before sending
   - Review `kafka-event.producer.linger-ms` in application configuration

4. **Review GC pauses:**
   - Excessive GC can delay async thread execution
   - Check JVM GC logs for stop-the-world pauses >100ms

---

### RUN-003: KAFKA_SERIALIZATION_FAILURE

1. **Identify the failing event type:**
   ```splunk
   index=YOUR_INDEX KAFKA_SERIALIZATION_FAILURE
   | rex "eventName=(?<eventName>\S+)"
   | stats count by eventName
   ```

2. **Examine the error message:**
   - Typically caused by non-serializable fields in the domain object
   - Common causes: custom types without Jackson annotations, circular references, JDK proxy objects

3. **Fix:** Add `@JsonIgnore` to non-serializable fields, or implement a custom `EventMapper<T>`
   that excludes the problematic fields.

4. **Recovery:** Check `kafka-event-failures.log` for payloads written before the fix.

---

### RUN-004: CallerRunsPolicy Firing (Thread Pool Full)

1. **Identify current TPS from logs:**
   ```splunk
   index=YOUR_INDEX source="*kafka-event-lib*" KAFKA_EVENT_SUBMIT earliest=-1m
   | stats count as tps_per_minute
   | eval tps=round(tps_per_minute/60,1)
   ```

2. **Compare to thread pool config in `application.yml`:**
   - Refer to `THREAD_POOL_CONFIGURATIONS.md` for the correct settings at this TPS

3. **Immediate mitigation:** Increase `kafka-event.async.queue-capacity` and `max-pool-size`
   (requires application restart)

4. **Long-term fix:** Pre-configure for expected peak TPS using `THREAD_POOL_CONFIGURATIONS.md`

---

## Failure File Recovery Procedure

If `kafka-event-failures.log` contains payloads from a Kafka outage, follow this procedure
to replay them once Kafka is healthy:

### 1. Extract failed payloads
```bash
# On the application server:
grep "KAFKA_SEND_FAILURE" logs/kafka-event-failures.log \
  | sed 's/.*payload=\(.*\)/\1/' \
  > /tmp/failed-payloads.json
```

### 2. Verify the payload format
Each payload line is a complete JSON event envelope:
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
    "amount": 150.00
  }
}
```

### 3. Replay to Kafka
Use `kafka-console-producer.sh` or a replay utility to publish the extracted payloads:
```bash
kafka-console-producer.sh \
  --bootstrap-server <broker>:9092 \
  --topic kafka-events \
  --property parse.key=true \
  --property key.separator=":" \
  < /tmp/failed-payloads.json
```

### 4. Archive the failure log
```bash
# After successful replay, archive the failure file
mv logs/kafka-event-failures.log logs/archived/kafka-event-failures-recovered-$(date +%Y%m%d).log.gz
```

### 5. Notify stakeholders
- Inform the consuming service team how many events were replayed
- Include the time range and event type distribution

---

## Contact

| Role | Team | Escalation |
|------|------|------------|
| First responder | ASG (Application Support Group) | This runbook |
| Kafka Platform | Platform Engineering | RUN-001 (cluster issues) |
| Application owner | Development team | RUN-003 (serialization), configuration |
| Observability | DevOps/SRE | Splunk/dashboard issues |
