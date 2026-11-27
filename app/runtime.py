"""Process-wide singleton wiring the write gate, registry and job manager."""
from __future__ import annotations

import logging
import threading

from .db import Registry, WriteGate
from .jobs import CompactionManager

log = logging.getLogger("compactor.runtime")


class Runtime:
    def __init__(self) -> None:
        self.gate = WriteGate()
        self.registry = Registry()
        self.jobs = CompactionManager(self.gate, self.registry)
        self.started = False
        self._startup_lock = threading.Lock()

    def startup(self) -> None:
        # Idempotent and race-safe: the lifespan calls this at boot, while the
        # replay endpoint also calls it lazily so TestClient users that do not
        # enter the lifespan context still get a registry.
        if self.started:
            return
        with self._startup_lock:
            if self.started:
                return
            # Open exactly the last enabled database from the manifest.
            self.registry.open_last_enabled()
            self.started = True
        log.info("runtime ready (single process, single active sqlite writer family)")


runtime = Runtime()
