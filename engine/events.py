"""In-process pub/sub for run state changes.

The store is the single choke point of every persisted state change, so
events are published right after a successful write: run status, node
status, approval lifecycle. Consumers (the SSE endpoint, the console)
poll their cursor against a bounded per-run buffer - no queue machinery,
no event-loop coupling, and a publish can never break the write it
reports on.

Best-effort telemetry by design:
- buffers are bounded per run (``MAX_EVENTS_PER_RUN``) and bounded in
  count of retained runs (``MAX_RETAINED_RUNS``, oldest first);
- every sequence number is monotonic per run, so a consumer that fell
  behind detects the gap instead of silently missing it;
- publish failures are swallowed (see ``Store._publish``).
"""
from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Any, Dict, List, Optional

MAX_EVENTS_PER_RUN = 512
MAX_RETAINED_RUNS = 256


class RunStream:
    """The bounded event history of one run plus its monotonic sequence."""

    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        self._events: List[Dict[str, Any]] = []
        self._seq = 0

    def append(self, event: Dict[str, Any]) -> Dict[str, Any]:
        self._seq += 1
        event = dict(event)
        event["seq"] = self._seq
        self._events.append(event)
        if len(self._events) > MAX_EVENTS_PER_RUN:
            drop = len(self._events) - MAX_EVENTS_PER_RUN
            self._events = self._events[drop:]
        return event

    def poll(self, after_seq: int) -> List[Dict[str, Any]]:
        """Every event with seq > after_seq, in order."""
        return [event for event in self._events if int(event.get("seq", 0)) > after_seq]


class EventHub:
    """Per-run event streams, LRU-capped, safe to attach to a Store."""

    def __init__(self) -> None:
        self._streams: "OrderedDict[str, RunStream]" = OrderedDict()
        self._lock = threading.Lock()

    def _stream(self, run_id: str, *, create: bool = False) -> Optional[RunStream]:
        with self._lock:
            stream = self._streams.get(run_id)
            if stream is not None:
                self._streams.move_to_end(run_id)
                return stream
            if not create:
                return None
            stream = RunStream(run_id)
            self._streams[run_id] = stream
            while len(self._streams) > MAX_RETAINED_RUNS:
                self._streams.popitem(last=False)
            return stream

    def publish(self, run_id: str, event: Dict[str, Any]) -> None:
        stream = self._stream(run_id, create=True)
        if stream is not None:
            stream.append(event)

    def poll(self, run_id: str, after_seq: int = 0) -> List[Dict[str, Any]]:
        stream = self._stream(run_id)
        if stream is None:
            return []
        return stream.poll(after_seq)

    def has(self, run_id: str) -> bool:
        return self._stream(run_id) is not None
