"""Process-wide singleton wiring the write gate, registry and job manager."""
from __future__ import annotations

import logging

from .db import Registry, WriteGate
from .jobs import CompactionManager

log = logging.getLogger("compactor.runtime")


class Runtime:
    def __init__(self) -> None:
        self.gate = WriteGate()
        self.registry = Registry()
        self.jobs = CompactionManager(self.gate, self.registry)
        self.started = False

    def startup(self) -> None:
        if self.started:
            return
        # Open exactly the last enabled database from the manifest.
        self.registry.open_last_enabled()
        self.started = True
        log.info("runtime ready (single process, single active sqlite writer family)")


runtime = Runtime()
