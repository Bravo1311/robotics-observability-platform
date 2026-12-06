# Robotics Observability Platform

A modular, event-driven platform for distributed robotic fleet observability and bidirectional application-level communication.

## Architecture

The platform decouples robotic agents from ground-side data infrastructure through a transport-independent event contract.

Core technologies:
- ROS 2 — robotic agent integration
- WebSocket — bidirectional communication
- Redpanda — event streaming
- JSON Schema — event validation
- Docker Compose — infrastructure deployment

## Deployment

- Development: Ubuntu, x86-64
- Target: Raspberry Pi 5, ARM64 (stock 16 KB-page kernel; the 4 KB
  `kernel8.img` has a 39-bit address space, on which Redpanda cannot start)

All devices share one local network:

| Device | Runs |
|---|---|
| Laptop | Simulation, one ROS 2 agent per robot |
| Raspberry Pi | Redpanda, gateway (`:8765`), dashboard backend (`:8000`), event logger, Redpanda Console (Pi-local only) |
| Any browser on the LAN | Fleet dashboard at `http://<pi-ip>:8000/` |

**Ground station (Pi):**

```bash
docker compose up -d
```

New commits on `main` are deployed automatically once CI passes; see
[`deploy/README.md`](deploy/README.md).

**Agents (laptop, one per robot):**

```bash
python3 -m venv --system-site-packages .venv
.venv/bin/pip install -r agent/requirements.txt
source /opt/ros/jazzy/setup.bash
GATEWAY_URL=ws://<pi-ip>:8765/ws/agent \
  .venv/bin/python -m agent.adapter_node agent/config/mavros_drone_1.yaml
```

The gateway and dashboard have no authentication: use them on a trusted
local network only.

## Project Status

Under active development. Initially targeting simulated robotic agents and fleet telemetry monitoring.