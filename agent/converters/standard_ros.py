"""Converters for standard ROS 2 messages (nav_msgs, geometry_msgs,
sensor_msgs).

Frames come from the configuration because standard messages do not fix
one. Every converter returns None instead of a payload containing NaN or
infinite values.
"""

import math

from agent.converters.registry import register
from agent.core.config_loader import OutputConfig


@register("odometry_position")
def convert_position(msg, config: OutputConfig):
    """nav_msgs/Odometry -> position payload."""

    position = msg.pose.pose.position

    return {
        "frame_id": config.frame_id,
        "x": float(position.x),
        "y": float(position.y),
        "z": float(position.z),
    }


@register("odometry_orientation")
def convert_orientation(msg, config: OutputConfig):
    """nav_msgs/Odometry -> orientation payload (unit quaternion)."""

    q = msg.pose.pose.orientation

    norm = math.sqrt(
        q.x**2 + q.y**2 + q.z**2 + q.w**2
    )

    # A zero-length quaternion represents no rotation and cannot be
    # normalised; this happens before a pose estimate exists.
    if not math.isfinite(norm) or norm < 1e-8:
        return None

    # Normalise so receivers can rely on a unit quaternion.
    return {
        "frame_id": config.frame_id,
        "qx": float(q.x / norm),
        "qy": float(q.y / norm),
        "qz": float(q.z / norm),
        "qw": float(q.w / norm),
    }


@register("ros_battery")
def convert_battery(msg, config: OutputConfig):
    """sensor_msgs/BatteryState -> battery payload."""

    # ROS reports charge as a fraction from 0 to 1; NaN means unknown.
    percentage = float(msg.percentage)

    if not math.isfinite(percentage):
        return None

    if not 0.0 <= percentage <= 1.0:
        return None

    payload = {
        "percentage": percentage * 100.0,
    }

    voltage = float(msg.voltage)
    current = float(msg.current)

    # Voltage and current are optional; leave them out when not measured.
    if math.isfinite(voltage) and voltage >= 0:
        payload["voltage"] = voltage

    # ROS uses negative current for discharge; the contract uses positive.
    if math.isfinite(current):
        payload["current"] = -current

    return payload


@register("ros_pose_position")
def convert_pose_position(msg, config: OutputConfig):
    """geometry_msgs/PoseStamped -> position payload."""

    p = msg.pose.position

    if not all(math.isfinite(v) for v in (p.x, p.y, p.z)):
        return None

    return {
        "frame_id": config.frame_id,
        "x": float(p.x),
        "y": float(p.y),
        "z": float(p.z),
    }


@register("ros_pose_orientation")
def convert_pose_orientation(msg, config: OutputConfig):
    """geometry_msgs/PoseStamped -> orientation payload (unit quaternion)."""

    q = msg.pose.orientation

    norm = math.sqrt(
        q.x**2 + q.y**2 + q.z**2 + q.w**2
    )

    # See convert_orientation.
    if not math.isfinite(norm) or norm < 1e-8:
        return None

    return {
        "frame_id": config.frame_id,
        "qx": float(q.x / norm),
        "qy": float(q.y / norm),
        "qz": float(q.z / norm),
        "qw": float(q.w / norm),
    }


@register("ros_twist_velocity")
def convert_twist_velocity(msg, config: OutputConfig):
    """geometry_msgs/TwistStamped -> velocity payload (linear part only)."""

    v = msg.twist.linear

    if not all(math.isfinite(x) for x in (v.x, v.y, v.z)):
        return None

    return {
        "frame_id": config.frame_id,
        "vx": float(v.x),
        "vy": float(v.y),
        "vz": float(v.z),
    }
