"""Utility helpers."""

from __future__ import annotations

import uuid


def generate_trace_id() -> str:
    """Generate a run_id / trace id (沿用 ir-ops generate_trace_id 风格)."""
    return uuid.uuid4().hex


def generate_id(prefix: str = "") -> str:
    """Generate a generic unique id with optional prefix."""
    return f"{prefix}{uuid.uuid4().hex}" if prefix else uuid.uuid4().hex


__all__ = ["generate_trace_id", "generate_id"]
