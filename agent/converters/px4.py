"""Converters for PX4 uORB messages (px4_msgs), as bridged to ROS 2.

PX4 publishes positions and velocities in a local NED frame
(x north, y east, z down), so the frame is fixed here rather than read
from the configuration. Validity flags published by PX4 are respected: an
estimate the flight controller marks invalid is not forwarded.
"""

import math

from agent.converters.registry import register
from agent.core.config_loader import OutputConfig


@register("px4_local_position")
def convert_position(msg, config: OutputConfig):
    """px4_msgs/VehicleLocalPosition -> position payload."""

    if not msg.xy_valid or not msg.z_valid:
        return None

    values = [msg.x, msg.y, msg.z]

    if not all(math.isfinite(v) for v in values):
        return None

    return {
        "frame_id": "local_ned",
        "x": float(msg.x),
        "y": float(msg.y),
        "z": float(msg.z),
    }


@register("px4_local_velocity")
def convert_velocity(msg, config: OutputConfig):
    """px4_msgs/VehicleLocalPosition -> velocity payload."""

    if not msg.v_xy_valid or not msg.v_z_valid:
        return None

    values = [msg.vx, msg.vy, msg.vz]

    if not all(math.isfinite(v) for v in values):
        return None

    return {
        "frame_id": "local_ned",
        "vx": float(msg.vx),
        "vy": float(msg.vy),
        "vz": float(msg.vz),
    }


@register("px4_attitude")
def convert_attitude(msg, config: OutputConfig):
    """px4_msgs/VehicleAttitude -> orientation payload (unit quaternion)."""

    # PX4 stores the quaternion as [w, x, y, z]; the contract names fields.
    w, x, y, z = map(float, msg.q)

    norm = math.sqrt(w*w + x*x + y*y + z*z)

    if not math.isfinite(norm) or norm < 1e-8:
        return None

    return {
        "frame_id": "local_ned",
        "qx": x / norm,
        "qy": y / norm,
        "qz": z / norm,
        "qw": w / norm,
    }


@register("px4_battery")
def convert_battery(msg, config: OutputConfig):
    """px4_msgs/BatteryStatus -> battery payload."""

    if not msg.connected:
        return None

    # Remaining charge as a fraction from 0 to 1.
    remaining = float(msg.remaining)

    if not math.isfinite(remaining):
        return None

    if not 0.0 <= remaining <= 1.0:
        return None

    payload = {
        "percentage": remaining * 100.0,
    }

    voltage = float(msg.voltage_v)
    current = float(msg.current_a)

    # PX4 reports 0 or negative values when a quantity is not measured.
    if math.isfinite(voltage) and voltage > 0:
        payload["voltage"] = voltage

    # PX4 already uses positive current for discharge.
    if math.isfinite(current) and current >= 0:
        payload["current"] = current

    return payload
