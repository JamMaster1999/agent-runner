"""The attempt-in-sandbox protocol (agent_runner.md).

The whole ``run_attempt`` runs INSIDE the sandbox — Chrome provisioning,
prompt delivery, validation, repair rounds, reaping, all in situ — and the
supervisor outside sees only a line stream. Two sides, one module:

- ``serve`` is the sandbox side: read one ``AttemptRequest`` from stdin,
  run the attempt, write JSON events to stdout as they happen (its pid,
  session, progress, usage, a tick every few seconds so silence is never
  ambiguous) and the ``report`` last. The project owns the entrypoint
  command that calls ``serve`` and hands it the one thing only a project
  can build: the validate closure, from the opaque ``validator`` payload
  it put in the request.
- ``AttemptRequest`` / ``report_to_json`` / ``report_from_json`` are the
  wire shapes both sides share.

The stream is how a supervisor judges the attempt alive: ``serve`` ticks
every ``tick_seconds``, and a supervisor that fetches nothing for its
activity's heartbeat timeout ends the attempt process and the attempt.
"""

from __future__ import annotations

import dataclasses
import json
import os
import signal
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import IO, Any, Callable

from agent_runner import workdirs
from agent_runner.attempt import AttemptCancelled, run_attempt
from agent_runner.harness.base import AgentDef
from agent_runner.harness.stream import StreamEvent
from agent_runner.runtime import AttemptReport, Policy, RunSpec, Usage, Verdict
from agent_runner.sessions import prepare_session_homes
from agent_runner.workspace import READY_MARKER, marker, workspace_root

TICK_SECONDS = 15.0
READY_POLL_SECONDS = 1.0
READY_TIMEOUT_SECONDS = 900.0   # the keeper's restore of a large workspace, generously


@dataclasses.dataclass(frozen=True)
class AttemptRequest:
    """Everything one attempt needs, as data. ``validator`` is the
    project's own payload; ``serve`` hands it back to the project's
    ``build_validate`` untouched."""

    spec: RunSpec
    task: str
    workdir: str
    validator: dict[str, Any]
    agent: AgentDef | None = None
    session_ref: str | None = None
    session_usage: dict[str, Any] | None = None
    run_id: str = ""
    attempt: int = 1
    timeout_minutes: float | None = None
    checkpoint: dict[str, str] | None = None     # {"directory": ..., "term": ...}
    resources: tuple[str, ...] = ()
    watch_dirs: tuple[str, ...] = ()
    pid_file: str | None = None
    tick_seconds: float = TICK_SECONDS

    def to_json(self) -> str:
        data = dataclasses.asdict(self)
        return json.dumps(data)

    @classmethod
    def from_json(cls, text: str) -> "AttemptRequest":
        data = json.loads(text)
        spec = known(RunSpec, data.pop("spec"))
        spec["policy"] = Policy(**known(Policy, spec["policy"]))
        agent = data.pop("agent")
        return cls(
            spec=RunSpec(**spec),
            agent=AgentDef(**known(AgentDef, agent)) if agent else None,
            **known(cls, data),
        )


def known(cls: type, data: dict[str, Any]) -> dict[str, Any]:
    """The fields ``cls`` has, with JSON's lists back as tuples: a request
    or event from a newer or older runner on the other side of the wire
    is read for what both sides know, never refused for a field one of
    them lacks."""
    names = {f.name for f in dataclasses.fields(cls)}
    return {k: tuple(v) if isinstance(v, list) else v for k, v in data.items() if k in names}


def report_to_json(report: AttemptReport) -> dict[str, Any]:
    return {
        "outcome": report.outcome,
        "session_ref": report.session_ref,
        "error": report.error,
        "detail": report.detail,
        "resets_at": report.resets_at.isoformat() if report.resets_at else None,
        "limit_kind": report.limit_kind,
        "window_resets_at": report.window_resets_at.isoformat() if report.window_resets_at else None,
        "data": report.data,
        "usage": report.usage.as_dict(),
        "session_usage": report.session_usage.as_dict(),
        "resumed": report.resumed,
        "repair_rounds_used": report.repair_rounds_used,
    }


def report_from_json(data: dict[str, Any]) -> AttemptReport:
    resets_at = data.get("resets_at")
    window_resets_at = data.get("window_resets_at")
    return AttemptReport(
        outcome=data["outcome"],
        session_ref=data.get("session_ref"),
        error=data.get("error") or "",
        detail=data.get("detail") or "",
        resets_at=datetime.fromisoformat(resets_at) if resets_at else None,
        limit_kind=data.get("limit_kind"),
        window_resets_at=datetime.fromisoformat(window_resets_at) if window_resets_at else None,
        data=data.get("data"),
        usage=Usage.from_dict(data.get("usage") or {}),
        session_usage=Usage.from_dict(data.get("session_usage") or {}),
        resumed=bool(data.get("resumed")),
        repair_rounds_used=int(data.get("repair_rounds_used") or 0),
    )


class _Emitter:
    """One JSON line per event, flushed at once, from any thread."""

    def __init__(self, out: IO[str]) -> None:
        self._out = out
        self._lock = threading.Lock()

    def __call__(self, kind: str, **fields: Any) -> None:
        line = json.dumps({"e": kind, **fields})
        with self._lock:
            self._out.write(line + "\n")
            self._out.flush()


def serve(
    build_validate: Callable[[dict[str, Any]], Callable[[Path], Verdict]],
    stdin: IO[str] = sys.stdin,
    stdout: IO[str] = sys.stdout,
) -> int:
    """The sandbox side of one attempt. Returns the process exit code:
    0 when a report (or a cancellation) was emitted, 1 when the attempt
    could not even start — the supervisor reads that as ``infra``."""
    from agent_runner.resources import providers

    emit = _Emitter(stdout)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())

    def on_event(event: StreamEvent) -> None:
        emit("event", **dataclasses.asdict(event))

    def on_usage(usage: Usage, session_usage: Usage) -> None:
        emit("usage", usage=usage.as_dict(), session_usage=session_usage.as_dict())

    try:
        request = AttemptRequest.from_json(stdin.read())
        root = workspace_root()

        def tick() -> None:
            while not stop.wait(request.tick_seconds):
                emit("tick")

        threading.Thread(target=tick, name="attempt-tick", daemon=True).start()
        # The keeper may still be restoring the workspace: nothing is read
        # or written under it before the keeper says ready, or a resume
        # would find no transcript and a term gate would check half a tree.
        ready_by = time.monotonic() + READY_TIMEOUT_SECONDS
        while not marker(root, READY_MARKER).exists():
            if stop.is_set():
                raise AttemptCancelled("cancelled while waiting for the workspace")
            if time.monotonic() > ready_by:
                raise RuntimeError(f"the keeper never signalled ready under {root}")
            time.sleep(READY_POLL_SECONDS)
        prepare_session_homes(root)
        emit("pid", pid=os.getpid())  # the one this supervisor may end, whatever the pid file says later
        if request.pid_file:
            pid = Path(request.pid_file)
            pid.parent.mkdir(parents=True, exist_ok=True)
            pid.write_text(str(os.getpid()))
        if request.checkpoint:
            workdirs.verify_or_discard(Path(request.checkpoint["directory"]), request.checkpoint["term"])
        report = run_attempt(
            request.spec,
            request.task,
            Path(request.workdir),
            agent=request.agent,
            validate=build_validate(request.validator),
            on_event=on_event,
            on_session=lambda ref: emit("session", ref=ref),
            on_usage=on_usage,
            on_windows=lambda windows: emit("windows", windows=windows),
            session_ref=request.session_ref,
            session_usage=Usage.from_dict(request.session_usage) if request.session_usage else None,
            run_id=request.run_id,
            attempt=request.attempt,
            resources={kind: providers()[kind]() for kind in request.resources},
            timeout_minutes=request.timeout_minutes,
            should_stop=stop.is_set,
            watch_dirs=tuple(Path(p) for p in request.watch_dirs),
        )
    except AttemptCancelled:
        emit("cancelled")
        return 0
    except Exception as exc:
        emit("error", message=f"{type(exc).__name__}: {exc}")
        return 1
    finally:
        stop.set()
    emit("report", **report_to_json(report))
    return 0
