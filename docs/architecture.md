# Robotics Observability Platform — System Architecture

## 1. Objective

A distributed, event-driven observability platform for robotic fleets, enabling centralized telemetry monitoring, system health visualization, historical event persistence and read-only remote diagnostics.

The platform separates robot-side communication from ground-side data distribution and processing.

## 2. Architectural principles

- Decoupled, event-driven services.
- Configuration-driven event routing.
- Versioned communication contracts.
- Independent consumer groups and failure isolation.
- Persistent event storage and replay.
- Containerized ground-side infrastructure.
- Portability across AMD64 and ARM64 platforms.
- Separation of observability from flight control.

## 3. System components

| Component | Responsibility |
|---|---|
| ROS2 agent adapter | Extract robot state and establish communication with the gateway |
| Gateway | Manage connections, validate events and bridge WebSocket communication with Redpanda |
| Redpanda | Persistent, partitioned event distribution |
| Topic initializer | Configure the broker and provision topics from shared contracts |
| Event logger | Independently consume and persist events |
| Redpanda Console | Inspect broker topics, partitions and consumer groups |
| Dashboard backend | Maintain fleet state and distribute live updates |
| Dashboard frontend | Visualize fleet telemetry, health and diagnostic responses |

## 4. Communication contracts

The `contracts/` directory defines the authoritative communication interfaces.

- JSON Schema-based event envelope and payload validation.
- Versioned event definitions.
- Configuration-driven topic mapping.
- Reference event fixtures.
- Detailed interface specification.

All application components must conform to `contracts/interfaces.md`.

## 5. Streaming infrastructure

The platform uses a single-node Redpanda broker with five application topics, three partitions per topic and a replication factor of one.

Messages use `agent_id` as the partition key.

Topics are provisioned dynamically from `contracts/topic_mapping.json`. Automatic topic creation is disabled.

Broker retention is configured for 24 hours and 50 MB per partition, with a target segment size of 10 MB.

## 6. Reliability model

Consumers maintain independent offsets through separate consumer groups.

The event logger persists records before committing offsets, providing at-least-once processing semantics under the applicable retention and storage assumptions.

Duplicate records are possible during failure recovery.

## 7. Deployment

The ROS2 agent adapter runs natively alongside the robotic simulation environment.

Ground-side components run through Docker Compose.

Initial development and verification are performed on AMD64 Linux, with Raspberry Pi 5 ARM64 deployment planned.

## 8. Verification

The platform includes:

- Dockerized contract validation tests.
- Synthetic event publication.
- Event archive verification.
- Manual consumer downtime and recovery testing.

## 9. Current limitations

- Single broker without replication-based fault tolerance.
- Trusted-network development deployment without production authentication or encryption.
- Event logger without automatic log rotation.
- Per-message synchronous persistence and offset commits.
- ARM64 runtime verification pending.
- Integration testing does not yet isolate individual publication runs.

These limitations are acceptable for the initial demonstrator but require consideration before production deployment.