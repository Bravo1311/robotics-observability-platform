# Platform Interface Specification

**Contract version:** 1
**Scope:** MVP — Simulated robotic fleet observability

## 1. Architecture Principles

- Robotic agents must remain independent of Redpanda.
- Ground-side services must not depend on ROS 2.
- All application events must conform to the shared event contracts.
- Bidirectional communication is supported for read-only diagnostics.
- Flight-critical control remains outside the scope of the platform.

## 2. Transport

### Agent to Gateway

- Protocol: WebSocket over TCP.
- Serialization: UTF-8 JSON.
- Gateway port: 8765.
- Endpoint: `/ws/agent`.
- One persistent WebSocket connection per agent.
- Each application event is transmitted as one WebSocket text message.

The gateway address must be configurable through environment variables.

### Gateway to Redpanda

- Protocol: Kafka-compatible API.
- Internal broker address: `redpanda:9092`.
- Message key: UTF-8 encoded `agent_id`.
- Message value: UTF-8 encoded JSON event.
- Topic selection: `contracts/topic_mapping.json`.

### Dashboard Interface

- HTTP for initial state snapshots.
- WebSocket for incremental live updates.
- Backend port: 8000.
- Snapshot endpoint: `/api/agents`.
- Live updates endpoint: `/ws/live`.

## 3. Event Validation

Every incoming application event must undergo:

1. JSON syntax validation.
2. Envelope schema validation.
3. Event type lookup in `topic_mapping.json`.
4. Event-specific payload validation.
5. Direction and identity validation.
6. Semantic validation where applicable.

Unknown event types and unsupported schema versions must be rejected explicitly.

UUID and date-time format validation must be enabled.

Non-finite numeric values, including NaN and Infinity, must be rejected.

## 4. Event Identity

- Every new logical event receives a unique UUID.
- Retries must preserve the original event ID.
- `agent_id` identifies the associated robotic agent in both communication directions.
- Agent IDs must be unique within the deployment.
- Consumers must tolerate duplicate events.

### Direction Rules

| Direction | Source | Target |
|---|---|---|
| Agent to ground | Agent ID | ground |
| Ground to agent | ground | Agent ID |

The gateway must verify that the event identity matches the registered connection.

## 5. Agent Registration

Immediately after establishing a WebSocket connection, the agent must send:

```json
{
    "type": "register",
    "agent_id": "uav_01",
    "schema_version": 1
}
```

The gateway acknowledges successful registration:

```json
{
    "type": "registered",
    "agent_id": "uav_01"
}
```

Registration messages are transport-level messages and are not published to Redpanda.

Application events must not be accepted before successful registration.

Only one authoritative connection per agent ID is permitted.

An authorized replacement connection supersedes the previous connection. Cleanup of an old connection must not remove its replacement from the registry.

For the MVP, deployment is restricted to a trusted local network. Registration is not authentication. Production authentication and encrypted transport are outside the current scope.

## 6. Timestamp Conventions

- Event timestamps must use UTC.
- Timestamp format: ISO 8601 / RFC 3339.
- Canonical representation: `YYYY-MM-DDTHH:MM:SS.sssZ`.
- Original event timestamps must never be overwritten.
- Gateway reception timestamps must be carried separately using the Kafka record header `received_at`.
- Publication acknowledgement times and consumer processing times may be recorded locally as metrics.

Simulation time must not be confused with wall-clock time.

Cross-device latency measurements require synchronized system clocks.

## 7. Measurement Conventions

### Position

- Units: metres.
- Supported frame conventions: `local_ned`, `local_enu`.

### Velocity

- Units: metres per second.
- Velocity is expressed in the declared world-frame convention.

### Orientation

- Quaternion ordering: x, y, z, w.
- Rotation direction: body frame to world frame.
- Quaternions must be normalized.
- NED uses an FRD body frame.
- ENU uses an FLU body frame.

### Battery

- Percentage: 0–100.
- Voltage: volts.
- Current: amperes.
- Positive current indicates discharge.
- Negative current indicates charging.

Agents displayed in a common spatial visualization must share a common reference origin or be transformed into one.

## 8. Redpanda Configuration

| Parameter | Value |
|---|---|
| Broker count | 1 |
| Partitions per topic | 3 |
| Replication factor | 1 |
| Time retention | 24 hours |
| Size retention per partition | 50 MB |
| Cleanup policy | delete |
| Automatic topic creation | Disabled |
| Storage | Docker named volume |

### Topics

- `agents.telemetry`
- `agents.health`
- `agents.events`
- `agents.requests`
- `agents.responses`

The authoritative event-to-topic mapping is defined in `topic_mapping.json`.

Ordering is guaranteed within a partition according to broker append order, not original observation time.

## 9. Consumer Groups

| Consumer group | Responsibility |
|---|---|
| fleet-live | Dashboard state and diagnostic responses |
| fleet-logger | Independent event inspection |
| gateway-outbound | Ground-to-agent diagnostic requests |

Consumer groups must maintain independent offsets.

## 10. Buffering and Delivery Policies

### Latest

Applies to telemetry and periodic health observations.

- Buffer by `(agent_id, event_type)`.
- Replace older pending observations with newer observations.
- Do not replace newer observations with older observations.
- Discard stale routine telemetry following reconnection.

### Reliable

Applies to discrete status events and diagnostic responses.

- Use bounded FIFO buffering.
- Retry publication within configurable limits.
- Preserve event IDs during retries.
- Report exhausted retries and buffer overflow explicitly.

### Deadline

Applies to diagnostic requests.

- Respect the request expiration time.
- Do not forward expired requests.
- Report unavailable agents or delivery failures explicitly.

All buffers must be bounded.

Exactly-once delivery is not guaranteed. Unpublished events held in memory may be lost during process termination.

## 11. Diagnostic Request Lifecycle

Diagnostic requests are restricted to read-only information.

Supported categories:

- system
- battery
- sensors
- software

A request must have a null correlation ID.

A response must reference the original request's event ID through its correlation ID.

The response must match the request's agent ID and diagnostic type.

Request expiration is calculated as the original request timestamp plus timeout_ms.

Default timeout: 5000 milliseconds.

Terminal request states:

- completed
- failed
- timed_out

Late responses must be logged without reversing a terminal timeout result.

## 12. Heartbeats and Connectivity

| Parameter | Default |
|---|---|
| Application heartbeat interval | 1 second |
| Heartbeat timeout | 3 seconds |

Connection status and individual data-stream freshness must be tracked separately.

An offline agent must remain visible with its last known state clearly marked as stale.

On reconnection, routine telemetry must resume using fresh observations rather than replaying obsolete samples.

## 13. Dashboard State Management

The dashboard backend maintains an in-memory state cache indexed by agent ID and event type.

Incoming observations must be compared using their original event timestamps.

Older observations must not overwrite newer observations.

Duplicate events must not cause duplicate state transitions.

New browser clients receive a state snapshot followed by incremental updates.

After a backend restart, the state cache is reconstructed from incoming events.

No Redis or external database is required for the MVP.

## 14. Observability

Services should expose or log the following counters where applicable:

- Events received.
- Events validated.
- Validation failures.
- Events published.
- Publication failures.
- Dropped or coalesced events.
- Retry attempts.
- Active agent connections.
- Diagnostic request timeouts.
- Duplicate events.

Failures must not be silently ignored.

## 15. Deployment

Development platform: Ubuntu x86-64.

Target platform: Raspberry Pi 5 ARM64.

Ground-side services must be containerized using Docker Compose.

Container images and dependencies must support both target architectures.

Network addresses, ports, buffer limits and timeout settings must be configurable without application code changes.

## 16. MVP Exclusions

- PostgreSQL and external archival databases.
- Redis.
- Centralized Schema Registry.
- Multi-broker replication.
- Raw video and point-cloud streaming.
- Remote flight control.
- Production-grade authentication and encryption.
- Guaranteed end-to-end event delivery.

## 17. Contract Versioning

Only schema version 1 is supported.

Contract changes must be version-controlled.

All implementations must adhere to the shared envelope, payload schemas, topic mapping and behavioural rules defined in this directory.