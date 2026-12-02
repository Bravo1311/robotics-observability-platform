
import math

from agent.converters.registry import register
from agent.core.config_loader import OutputConfig


@register("odometry_position")
def convert_position(msg, config: OutputConfig):

    position = msg.pose.pose.position

    return {
        "frame_id": config.frame_id,
        "x": float(position.x),
        "y": float(position.y),
        "z": float(position.z),
    }


@register("odometry_orientation")
def convert_orientation(msg, config: OutputConfig):

    q = msg.pose.pose.orientation

    norm = math.sqrt(
        q.x**2 + q.y**2 + q.z**2 + q.w**2
    )

    if not math.isfinite(norm) or norm < 1e-8:
        return None

    return {
        "frame_id": config.frame_id,
        "qx": float(q.x / norm),
        "qy": float(q.y / norm),
        "qz": float(q.z / norm),
        "qw": float(q.w / norm),
    }


@register("ros_battery")
def convert_battery(msg, config: OutputConfig):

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

    if math.isfinite(voltage) and voltage >= 0:
        payload["voltage"] = voltage

    if math.isfinite(current):
        payload["current"] = -current

    return payload

@register("ros_pose_position")
def convert_pose_position(msg, config: OutputConfig):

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

    q = msg.pose.orientation

    norm = math.sqrt(
        q.x**2 + q.y**2 + q.z**2 + q.w**2
    )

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

    v = msg.twist.linear

    if not all(math.isfinite(x) for x in (v.x, v.y, v.z)):
        return None

    return {
        "frame_id": config.frame_id,
        "vx": float(v.x),
        "vy": float(v.y),
        "vz": float(v.z),
    }
