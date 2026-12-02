import math

from agent.converters.registry import register
from agent.core.config_loader import OutputConfig


@register("px4_local_position")
def convert_position(msg, config: OutputConfig):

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

    if not msg.connected:
        return None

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

    if math.isfinite(voltage) and voltage > 0:
        payload["voltage"] = voltage

    if math.isfinite(current) and current >= 0:
        payload["current"] = current

    return payload