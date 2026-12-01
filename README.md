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
- Target: Raspberry Pi 5, ARM64

## Project Status

Under active development. Initially targeting simulated robotic agents and fleet telemetry monitoring.