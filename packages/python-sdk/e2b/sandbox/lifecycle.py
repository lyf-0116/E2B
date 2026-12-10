from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from e2b.sandbox.sandbox_api import SandboxInfo


SandboxLifecyclePhase = str
"""The coarse lifecycle phase used by :class:`SandboxLifecycleStatus`.

``running`` and ``paused`` identify a sandbox that still exists and can be
connected to with its original ID. ``recycled`` means the control plane no
longer has the sandbox. ``unknown`` means the classification request failed;
callers must not turn that into a replacement sandbox.
"""


@dataclass
class SandboxLifecycleStatus:
    """Control-plane classification of one sandbox ID."""

    phase: str
    sandbox_id: str
    info: Optional[SandboxInfo] = None
    error: Optional[BaseException] = None


@dataclass
class SandboxRemainingTime:
    """Authoritative remaining lifetime for a running sandbox."""

    remaining_seconds: float
    end_at: datetime
    state: str
    paused_expires_at: Optional[datetime] = None


def normalize_datetime(value: datetime) -> datetime:
    """Treat naive API timestamps as UTC for deadline arithmetic."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def remaining_seconds(end_at: datetime, now: Optional[datetime] = None) -> float:
    """Return nonnegative seconds between ``now`` and the sandbox deadline."""
    current = normalize_datetime(now or datetime.now(timezone.utc))
    deadline = normalize_datetime(end_at)
    return max(0.0, (deadline - current).total_seconds())
