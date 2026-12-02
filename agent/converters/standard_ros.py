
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
