"""Request/response models."""
from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, Field


class LogIn(BaseModel):
    message: str = Field(min_length=1, max_length=16_384)
    level: str = Field(default="INFO", max_length=16)
    gateway: Optional[str] = Field(default=None, max_length=64)
    method: Optional[str] = Field(default=None, max_length=16)
    path: Optional[str] = Field(default=None, max_length=512)
    status: Optional[int] = Field(default=None, ge=100, le=599)
    client_ip: Optional[str] = Field(default=None, max_length=64)
    latency_ms: Optional[int] = Field(default=None, ge=0)
    request_id: Optional[str] = Field(default=None, max_length=128)
    extra: Optional[dict[str, Any]] = None


class CompactRequest(BaseModel):
    """All fields optional.

    live_delay_ms: demo/test hook - sleep AFTER the full online copy while
                   appends stay open, making "append during compaction" easy
                   to reproduce deterministically.
    min_savings_bytes: additionally require at least this many saved bytes.
    fault: test-only hook (requires ENABLE_FAULT_INJECTION=1), e.g.
           ``before_switch``.
    """

    live_delay_ms: int = Field(default=0, ge=0, le=30_000)
    min_savings_bytes: int = Field(default=0, ge=0)
    fault: Optional[str] = Field(default=None)
    #: Test-only: bypass the strict shrink gate. Honoured only when
    #: ENABLE_FAULT_INJECTION=1, otherwise ignored.
    force_swap: bool = Field(default=False)
