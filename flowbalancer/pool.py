"""Coherent fixed-size health, round-robin and request accounting state."""

import copy
import threading

from .models import UPSTREAM_IDS

OUTCOMES = (
    "completed",
    "rejected",
    "busy",
    "no_healthy",
    "timeout",
    "bad_gateway",
    "disconnected",
    "internal_error",
)


class Pool:
    def __init__(self, membership, *, max_inflight=8):
        if type(max_inflight) is not int or not 1 <= max_inflight <= 8:
            raise ValueError("admission count must be between 1 and 8")
        self.membership = membership
        self.max_inflight = max_inflight
        self._lock = threading.RLock()
        self._cursor = 0
        self._serial = 0
        self._active = set()
        self._counts = dict.fromkeys(("received", *OUTCOMES), 0)
        self._nodes = {
            name: {
                "healthy": False,
                "generation_id": None,
                "pid": None,
                "epoch": 0,
                "ever_healthy": False,
                "selected": 0,
                "succeeded": 0,
                "failed": 0,
                "probes": 0,
                "probe_successes": 0,
                "probe_failures": 0,
                "recoveries": 0,
                "last_error": "not_probed",
            }
            for name in UPSTREAM_IDS
        }

    def admit(self):
        with self._lock:
            self._counts["received"] += 1
            if len(self._active) >= self.max_inflight:
                self._counts["busy"] += 1
                return None
            self._serial += 1
            self._active.add(self._serial)
            return self._serial

    def finish(self, token, outcome):
        with self._lock:
            if token not in self._active or outcome not in OUTCOMES or outcome == "busy":
                raise ValueError("invalid or duplicate request completion")
            self._active.remove(token)
            self._counts[outcome] += 1

    def select(self):
        with self._lock:
            for offset in range(len(UPSTREAM_IDS)):
                index = (self._cursor + offset) % len(UPSTREAM_IDS)
                name = UPSTREAM_IDS[index]
                node = self._nodes[name]
                if node["healthy"]:
                    self._cursor = (index + 1) % len(UPSTREAM_IDS)
                    node["selected"] += 1
                    return name, self.membership.endpoints[name], node["epoch"]
            return None

    def begin_probe(self, name):
        with self._lock:
            self._nodes[name]["probes"] += 1
            return self._nodes[name]["epoch"]

    def probe_result(self, name, epoch, health=None, error=None):
        with self._lock:
            node = self._nodes[name]
            node["probe_successes" if health is not None else "probe_failures"] += 1
            if node["epoch"] != epoch:
                return False
            good = health is not None
            generation = health.generation_id if good else node["generation_id"]
            if node["healthy"] != good or generation != node["generation_id"]:
                node["epoch"] += 1
            if good and not node["healthy"] and node["ever_healthy"]:
                node["recoveries"] += 1
            node.update(healthy=good, generation_id=generation, last_error=None if good else error)
            if good:
                node.update(pid=health.pid, ever_healthy=True)
            return True

    def forward_result(self, name, epoch, *, error=None):
        with self._lock:
            node = self._nodes[name]
            node["failed" if error else "succeeded"] += 1
            if error and error != "cancelled" and node["epoch"] == epoch:
                node.update(healthy=False, last_error=error, epoch=epoch + 1)

    def invalidate(self, name, epoch, error):
        with self._lock:
            node = self._nodes[name]
            if node["epoch"] == epoch:
                node.update(healthy=False, last_error=error, epoch=epoch + 1)

    def snapshot(self):
        with self._lock:
            return {
                "received": self._counts["received"],
                "inflight": len(self._active),
                "max_inflight": self.max_inflight,
                "outcomes": {name: self._counts[name] for name in OUTCOMES},
                "upstreams": copy.deepcopy(self._nodes),
            }
