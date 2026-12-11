"""Bounded API memory profiling harness for MM-01 (idle + repeatable NATS/background load).

Runs either canonical MM-01 budgets (512 MiB, 30 min warm-up + 120 min measurement per profile)
or explicitly marked short diagnostic / before-after reproducer runs. Never publishes to active
business NATS subjects, never invokes external providers, and never exports raw heap dumps or secrets.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
import time
import tracemalloc
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from httpx import ASGITransport, AsyncClient
from nats.aio.client import Client as NatsSdkClient
from nats.js.api import StreamConfig

SERVICE_ROOT = Path(__file__).resolve().parents[2]
if str(SERVICE_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT / "src"))
if str(SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT))

import main  # noqa: E402
from clients.nats.client import NatsJetstreamClient  # noqa: E402
from clients.nats.consumers.parse_run import ParseRunConsumer  # noqa: E402
from containers.application import (  # noqa: E402
    celery_app_provider,
    clients_container,
    settings_container,
)
from settings import NatsSettings  # noqa: E402
from workers import maintenance_runtime  # noqa: E402

MIB = 1024 * 1024
CANONICAL_MEMORY_LIMIT_MIB = 512
CANONICAL_WARMUP_SECONDS = 30 * 60
CANONICAL_MEASUREMENT_SECONDS = 120 * 60
CANONICAL_SLOPE_WINDOW_SECONDS = 60 * 60
CANONICAL_MAX_NET_RSS_MIB = 16.0
CANONICAL_MAX_OLS_SLOPE_MIB_PER_HOUR = 1.0
CANONICAL_MAX_PEAK_RSS_MIB = 410.0
CANONICAL_MAX_PEAK_WORKING_SET_MIB = 410.0

SECRET_PATTERNS = (
    re.compile(r"(?:redis|rediss|postgresql|postgresql\+asyncpg|nats|https?)://[^/\s:@]+:[^/\s@]+@", re.IGNORECASE),
    re.compile(
        r"(?:password|secret|token|dsn|authorization|api[_-]?key)\s*[:=]\s*['\"]?[^\s,'\"}\]]{6,}",
        re.IGNORECASE,
    ),
    re.compile(r"Bearer\s+[A-Za-z0-9._\-]{8,}"),
)


@dataclass(frozen=True)
class ProfileConfig:
    mode: str
    profile: str
    seed: int
    memory_limit_mib: int
    warmup_seconds: float
    measurement_seconds: float
    sample_interval_seconds: float
    slope_window_seconds: float
    cycles_per_sample: int
    relay_ticks_per_cycle: int
    nats_reconnect_cycles: int
    http_health_requests_per_cycle: int
    nats_fetch_timeout_seconds: float
    max_net_rss_mib: float
    max_ols_slope_mib_per_hour: float
    max_peak_rss_mib: float
    max_peak_working_set_mib: float
    max_override_growth: int
    max_container_growth: int
    max_task_growth: int
    max_tracemalloc_delta_kib: float | None
    cgroup_wrapper: str
    nats_url: str


@dataclass(frozen=True)
class MemorySample:
    elapsed_seconds: float
    rss_mib: float
    vmhwm_mib: float
    cgroup_current_mib: float | None
    cgroup_working_set_mib: float | None
    cgroup_peak_mib: float | None
    cgroup_oom: int | None
    cgroup_oom_kill: int | None
    tracemalloc_current_kib: float
    tracemalloc_peak_kib: float
    asyncio_tasks: int
    open_fds: int
    scheduled_callbacks: int
    live_clients: dict[str, int]
    override_counts: dict[str, int]


def local_nats_url(raw: str) -> str:
    """Allow only the existing local NATS server without credentials in output."""
    try:
        parsed = urlsplit(raw)
        if not all(
            (
                parsed.scheme == "nats",
                parsed.hostname in {"eqsitecms-nats", "localhost", "127.0.0.1"},
                parsed.port == 4222,
                not parsed.username,
                not parsed.password,
                not parsed.path,
                not parsed.query,
                not parsed.fragment,
            )
        ):
            raise ValueError
        return urlunsplit(parsed._replace(netloc="127.0.0.1:4222"))
    except ValueError:
        raise ValueError("blocked: not the existing local NATS target") from None


def read_proc_status_memory(proc_status_path: Path = Path("/proc/self/status")) -> dict[str, float]:
    """Read process VmRSS and VmHWM (MiB) from Linux /proc/self/status."""
    rss_kib = 0.0
    hwm_kib = 0.0
    if proc_status_path.exists():
        for line in proc_status_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                rss_kib = float(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm_kib = float(line.split()[1])
    return {"rss_mib": rss_kib / 1024.0, "vmhwm_mib": hwm_kib / 1024.0}


def resolve_cgroup_v2_dir(
    proc_cgroup_path: Path = Path("/proc/self/cgroup"),
    cgroup_root: Path = Path("/sys/fs/cgroup"),
) -> Path | None:
    """Resolve current process cgroup v2 directory if readable."""
    if not proc_cgroup_path.exists():
        return None
    for line in proc_cgroup_path.read_text(encoding="utf-8").splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0":
            rel = parts[2].lstrip("/")
            candidate = cgroup_root / rel if rel else cgroup_root
            if (candidate / "memory.current").exists():
                return candidate
    if (cgroup_root / "memory.current").exists():
        return cgroup_root
    return None


def read_cgroup_memory(cgroup_dir: Path | None = None) -> dict[str, Any]:
    """Read cgroup v2 current, working set (current - inactive_file), limit, peak, and OOM events."""
    target = cgroup_dir if cgroup_dir is not None else resolve_cgroup_v2_dir()
    if target is None or not (target / "memory.current").exists():
        return {
            "available": False,
            "cgroup_path": None,
            "limit_bytes": None,
            "current_mib": None,
            "working_set_mib": None,
            "inactive_file_mib": None,
            "peak_mib": None,
            "oom": None,
            "oom_kill": None,
        }

    current_bytes = int((target / "memory.current").read_text(encoding="utf-8").strip())
    inactive_file_bytes = 0
    stat_path = target / "memory.stat"
    if stat_path.exists():
        for line in stat_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("inactive_file "):
                inactive_file_bytes = int(line.split()[1])
                break

    working_set_bytes = max(current_bytes - inactive_file_bytes, 0)

    limit_bytes: int | None = None
    max_path = target / "memory.max"
    if max_path.exists():
        raw_max = max_path.read_text(encoding="utf-8").strip()
        if raw_max.isdigit():
            limit_bytes = int(raw_max)

    peak_mib: float | None = None
    peak_path = target / "memory.peak"
    if peak_path.exists():
        raw_peak = peak_path.read_text(encoding="utf-8").strip()
        if raw_peak.isdigit():
            peak_mib = int(raw_peak) / MIB

    oom = 0
    oom_kill = 0
    events_path = target / "memory.events"
    if events_path.exists():
        for line in events_path.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[1].isdigit():
                if parts[0] == "oom":
                    oom = int(parts[1])
                elif parts[0] == "oom_kill":
                    oom_kill = int(parts[1])

    return {
        "available": True,
        "cgroup_path": str(target),
        "limit_bytes": limit_bytes,
        "current_mib": current_bytes / MIB,
        "working_set_mib": working_set_bytes / MIB,
        "inactive_file_mib": inactive_file_bytes / MIB,
        "peak_mib": peak_mib,
        "oom": oom,
        "oom_kill": oom_kill,
    }


def collect_dependency_override_counts() -> dict[str, int]:
    """Count process-global dependency_injector override links (strictly integer aggregates)."""
    counts: dict[str, int] = {
        "celery_app_provider": len(getattr(celery_app_provider, "overrides", ())),
    }
    for name, provider in sorted(settings_container.providers.items()):
        counts[f"settings.{name}"] = len(getattr(provider, "overrides", ()))
    for name, provider in sorted(clients_container.providers.items()):
        counts[f"clients.{name}"] = len(getattr(provider, "overrides", ()))
    return counts


def collect_live_client_counts() -> dict[str, int]:
    """Count live NATS client/connection and dynamic container instances (integers only)."""
    nats_wrappers = 0
    nats_connections = 0
    dynamic_containers = 0
    for obj in gc.get_objects():
        obj_type = type(obj)
        if obj_type is NatsJetstreamClient:
            nats_wrappers += 1
        elif obj_type is NatsSdkClient:
            nats_connections += 1
        elif obj_type.__name__ == "DynamicContainer":
            dynamic_containers += 1
    return {
        "nats_jetstream_clients": nats_wrappers,
        "nats_sdk_connections": nats_connections,
        "dynamic_containers": dynamic_containers,
    }


def collect_object_type_counts() -> Counter[str]:
    """Count live Python objects by class name only (no values or reprs)."""
    return Counter(type(obj).__qualname__ for obj in gc.get_objects())


def top_type_deltas(before: Counter[str], after: Counter[str], *, limit: int = 12) -> list[dict[str, Any]]:
    deltas: list[dict[str, Any]] = []
    for name, count_after in after.items():
        diff = count_after - before.get(name, 0)
        if diff > 0:
            deltas.append({"type": name, "count_diff": diff, "count_after": count_after})
    deltas.sort(key=lambda item: (-int(item["count_diff"]), str(item["type"])))
    return deltas[:limit]


def _sanitize_frame_filename(filename: str) -> str:
    path = Path(filename)
    try:
        return str(path.resolve().relative_to(SERVICE_ROOT))
    except ValueError:
        return path.name


def collect_tracemalloc_top_diffs(
    before: tracemalloc.Snapshot,
    after: tracemalloc.Snapshot,
    *,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """Return redacted tracemalloc retained-object site aggregates (no raw object values)."""
    diffs = after.compare_to(before, "lineno")
    top: list[dict[str, Any]] = []
    for stat in diffs:
        if stat.size_diff <= 0:
            continue
        frame = stat.traceback[0]
        top.append(
            {
                "file": _sanitize_frame_filename(frame.filename),
                "lineno": frame.lineno,
                "size_diff_kib": round(stat.size_diff / 1024.0, 2),
                "count_diff": stat.count_diff,
            }
        )
        if len(top) >= limit:
            break
    return top


def compute_ols_slope_mib_per_hour(samples: list[tuple[float, float]]) -> float:
    """Compute ordinary least-squares slope in MiB/hour from (elapsed_seconds, rss_mib) pairs."""
    if len(samples) < 2:
        return 0.0
    xs = [t / 3600.0 for t, _ in samples]
    ys = [v for _, v in samples]
    mean_x = sum(xs) / len(xs)
    mean_y = sum(ys) / len(ys)
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom <= 0.0:
        return 0.0
    numer = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys, strict=True))
    return numer / denom


def assert_no_secrets_in_payload(payload: Any) -> None:
    """Fail closed if any serialized evidence contains credentials or raw secret tokens."""
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    for pattern in SECRET_PATTERNS:
        if pattern.search(serialized):
            raise ValueError("Refused to write evidence: secret-like pattern detected")


def code_fingerprint() -> str:
    hasher = hashlib.sha256()
    targets = [
        SERVICE_ROOT / "src/main.py",
        SERVICE_ROOT / "src/clients/nats/client.py",
        SERVICE_ROOT / "src/clients/nats/lifecycle.py",
        SERVICE_ROOT / "src/clients/nats/consumers/parse_run.py",
        SERVICE_ROOT / "src/clients/nats/consumers/maintenance.py",
        SERVICE_ROOT / "src/workers/maintenance_runtime.py",
    ]
    for path in targets:
        if path.exists():
            hasher.update(path.name.encode("utf-8"))
            hasher.update(path.read_bytes())
    return hasher.hexdigest()


def git_revision() -> str:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=SERVICE_ROOT,
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        return result.stdout.strip()
    except Exception:
        return "unknown"


class _EmptyMappingsResult:
    def mappings(self) -> _EmptyMappingsResult:
        return self

    def first(self) -> None:
        return None

    def one_or_none(self) -> None:
        return None


class _NoopBegin:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: Any) -> None:
        return None


class DiagnosticEmptyOutboxSession:
    """Safe in-memory session double for relay_results: returns no outbox rows, never touches DB."""

    def begin(self) -> _NoopBegin:
        return _NoopBegin()

    async def execute(self, *_: Any, **__: Any) -> _EmptyMappingsResult:
        return _EmptyMappingsResult()


class DiagnosticPublisher:
    """No-op publisher; never publishes to any NATS subject."""

    async def publish_result(self, *_: Any, **__: Any) -> bool:
        raise AssertionError("Diagnostic empty-outbox session must never trigger business publish")


class DiagnosticParseHandler:
    """Tracks isolated diagnostic message deliveries without touching PG/Celery/external providers."""

    def __init__(self) -> None:
        self.handled = 0

    async def handle(self, *, payload: bytes, headers: Any, subject: str) -> None:
        self.handled += 1


def _take_sample(elapsed_seconds: float, cgroup_dir: Path | None) -> MemorySample:
    proc_mem = read_proc_status_memory()
    cg = read_cgroup_memory(cgroup_dir)
    current_bytes, peak_bytes = tracemalloc.get_traced_memory()
    loop = asyncio.get_running_loop()
    scheduled = getattr(loop, "_scheduled", ())
    active_callbacks = sum(1 for handle in scheduled if not handle.cancelled())
    open_fds = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").exists() else 0
    return MemorySample(
        elapsed_seconds=round(elapsed_seconds, 3),
        rss_mib=round(proc_mem["rss_mib"], 4),
        vmhwm_mib=round(proc_mem["vmhwm_mib"], 4),
        cgroup_current_mib=round(cg["current_mib"], 4) if cg["current_mib"] is not None else None,
        cgroup_working_set_mib=round(cg["working_set_mib"], 4) if cg["working_set_mib"] is not None else None,
        cgroup_peak_mib=round(cg["peak_mib"], 4) if cg["peak_mib"] is not None else None,
        cgroup_oom=cg["oom"],
        cgroup_oom_kill=cg["oom_kill"],
        tracemalloc_current_kib=round(current_bytes / 1024.0, 2),
        tracemalloc_peak_kib=round(peak_bytes / 1024.0, 2),
        asyncio_tasks=len(asyncio.all_tasks()),
        open_fds=open_fds,
        scheduled_callbacks=active_callbacks,
        live_clients=collect_live_client_counts(),
        override_counts=collect_dependency_override_counts(),
    )


async def _run_relay_ticks(ticks: int) -> int:
    """Execute real maintenance_runtime.relay_results for a finite number of ticks."""
    if ticks <= 0:
        return 0

    @asynccontextmanager
    async def diagnostic_worker_session():
        yield DiagnosticEmptyOutboxSession()

    completed = 0
    original_worker_session = maintenance_runtime.worker_session
    original_sleep = maintenance_runtime.asyncio.sleep

    async def bounded_sleep(_: float) -> None:
        nonlocal completed
        completed += 1
        if completed >= ticks:
            raise asyncio.CancelledError()
        await original_sleep(0)

    maintenance_runtime.worker_session = diagnostic_worker_session  # type: ignore[assignment]
    maintenance_runtime.asyncio.sleep = bounded_sleep  # type: ignore[assignment]
    try:
        try:
            await maintenance_runtime.relay_results(DiagnosticPublisher(), interval=1)  # type: ignore[arg-type]
        except asyncio.CancelledError:
            pass
    finally:
        maintenance_runtime.worker_session = original_worker_session
        maintenance_runtime.asyncio.sleep = original_sleep
    return completed


def evaluate_profile_metrics(
    *,
    config: ProfileConfig,
    samples: list[MemorySample],
    start_overrides: dict[str, int],
    end_overrides: dict[str, int],
    start_tasks: int,
    end_tasks: int,
    tracemalloc_delta_kib: float,
) -> dict[str, Any]:
    """Evaluate MM-01 numerical budgets with RSS and cgroup working set strictly separate."""
    if not samples:
        return {"status": "failed", "violations": ["no_samples_collected"]}

    start = samples[0]
    end = samples[-1]
    net_rss_mib = round(end.rss_mib - start.rss_mib, 4)
    peak_rss_mib = round(max(s.rss_mib for s in samples), 4)
    peak_vmhwm_mib = round(max(s.vmhwm_mib for s in samples), 4)

    window_start = max(start.elapsed_seconds, end.elapsed_seconds - config.slope_window_seconds)
    slope_samples = [(s.elapsed_seconds, s.rss_mib) for s in samples if s.elapsed_seconds >= window_start]
    if len(slope_samples) < 2:
        slope_samples = [(s.elapsed_seconds, s.rss_mib) for s in samples]
    ols_slope_mib_per_hour = round(compute_ols_slope_mib_per_hour(slope_samples), 4)

    ws_values = [s.cgroup_working_set_mib for s in samples if s.cgroup_working_set_mib is not None]
    peak_working_set_mib = round(max(ws_values), 4) if ws_values else None
    net_working_set_mib = (
        round(ws_values[-1] - ws_values[0], 4) if len(ws_values) >= 2 else (0.0 if ws_values else None)
    )
    oom_max = max((s.cgroup_oom or 0) for s in samples)
    oom_kill_max = max((s.cgroup_oom_kill or 0) for s in samples)

    override_growth = {
        key: end_overrides.get(key, 0) - start_overrides.get(key, 0)
        for key in sorted(set(start_overrides) | set(end_overrides))
    }
    max_override_delta = max(override_growth.values(), default=0)
    task_growth = end_tasks - start_tasks

    effective_slope_window_seconds = (
        round(slope_samples[-1][0] - slope_samples[0][0], 3) if len(slope_samples) >= 2 else 0.0
    )
    slope_window_sufficient = config.mode == "canonical_mm01" or effective_slope_window_seconds >= 300.0
    container_growth = end.live_clients.get("dynamic_containers", 0) - start.live_clients.get("dynamic_containers", 0)

    violations: list[str] = []
    if net_rss_mib > config.max_net_rss_mib:
        violations.append(f"net_rss_mib={net_rss_mib} > {config.max_net_rss_mib}")
    if slope_window_sufficient and ols_slope_mib_per_hour > config.max_ols_slope_mib_per_hour:
        violations.append(f"ols_slope_mib_per_hour={ols_slope_mib_per_hour} > {config.max_ols_slope_mib_per_hour}")
    if peak_rss_mib > config.max_peak_rss_mib:
        violations.append(f"peak_rss_mib={peak_rss_mib} > {config.max_peak_rss_mib}")
    if peak_working_set_mib is not None and peak_working_set_mib > config.max_peak_working_set_mib:
        violations.append(f"peak_cgroup_working_set_mib={peak_working_set_mib} > {config.max_peak_working_set_mib}")
    if oom_max > 0 or oom_kill_max > 0:
        violations.append(f"cgroup_oom_detected: oom={oom_max}, oom_kill={oom_kill_max}")
    if max_override_delta > config.max_override_growth:
        violations.append(f"dependency_injector_override_growth={max_override_delta} > {config.max_override_growth}")
    if container_growth > config.max_container_growth:
        violations.append(f"dynamic_container_growth={container_growth} > {config.max_container_growth}")
    if task_growth > config.max_task_growth:
        violations.append(f"asyncio_task_growth={task_growth} > {config.max_task_growth}")
    if config.max_tracemalloc_delta_kib is not None and tracemalloc_delta_kib > config.max_tracemalloc_delta_kib:
        violations.append(
            f"tracemalloc_delta_kib={round(tracemalloc_delta_kib, 2)} > {config.max_tracemalloc_delta_kib}"
        )

    return {
        "status": "passed" if not violations else "failed",
        "violations": violations,
        "rss": {
            "start_mib": start.rss_mib,
            "end_mib": end.rss_mib,
            "net_mib": net_rss_mib,
            "peak_mib": peak_rss_mib,
            "vmhwm_peak_mib": peak_vmhwm_mib,
            "ols_slope_mib_per_hour": ols_slope_mib_per_hour,
            "effective_slope_window_seconds": effective_slope_window_seconds,
            "slope_window_sufficient": slope_window_sufficient,
        },
        "cgroup_working_set": {
            "start_mib": ws_values[0] if ws_values else None,
            "end_mib": ws_values[-1] if ws_values else None,
            "net_mib": net_working_set_mib,
            "peak_mib": peak_working_set_mib,
            "oom_events": oom_max,
            "oom_kill_events": oom_kill_max,
        },
        "tracemalloc_delta_kib": round(tracemalloc_delta_kib, 2),
        "override_growth": override_growth,
        "max_override_growth": max_override_delta,
        "asyncio_tasks": {"start": start_tasks, "end": end_tasks, "growth": task_growth},
        "live_clients": {
            "start": start.live_clients,
            "end": end.live_clients,
            "growth": {
                k: end.live_clients.get(k, 0) - start.live_clients.get(k, 0)
                for k in sorted(set(start.live_clients) | set(end.live_clients))
            },
        },
        "scheduled_callbacks": {
            "start": start.scheduled_callbacks,
            "end": end.scheduled_callbacks,
            "growth": end.scheduled_callbacks - start.scheduled_callbacks,
        },
    }


async def _run_single_profile(
    *,
    profile_name: str,
    config: ProfileConfig,
    cgroup_dir: Path | None,
) -> dict[str, Any]:
    rng = random.Random(config.seed + (0 if profile_name == "idle" else 1000))
    run_token = uuid4().hex[:10]
    stream = f"DIAG_MEM_{run_token}"
    subject = f"diag.memory.{run_token}"
    durable = f"diag-memory-{run_token}"
    nats_kwargs: dict[str, Any] = {
        "_env_file": None,
        "NATS_SERVERS": config.nats_url,
        "NATS_STREAM_PARSE_COMMANDS": stream,
        "NATS_SUBJECT_PARSE_RUN": subject,
        "NATS_CONSUMER_PARSE_RUN": durable,
        "NATS_CONSUMER_FETCH_TIMEOUT_SECONDS": config.nats_fetch_timeout_seconds,
        "NATS_SETUP_MAX_ATTEMPTS": 3,
        "NATS_SETUP_BACKOFF_SECONDS": 0.05,
    }
    ns = NatsSettings(**nats_kwargs)

    setup_client = NatsJetstreamClient(settings=ns)
    await setup_client.connect()
    await setup_client.jetstream.add_stream(config=StreamConfig(name=stream, subjects=[subject]))
    await setup_client.setup_consumers()

    cleanup_deleted = False
    cleanup_verified = False
    handler = DiagnosticParseHandler()
    client = NatsJetstreamClient(settings=ns)
    consumer = ParseRunConsumer(client=client, settings=ns, handler=handler)

    total_relay_ticks = 0
    total_nats_cycles = 0
    total_http_requests = 0
    total_messages_published = 0

    try:
        async with AsyncClient(transport=ASGITransport(app=main.app), base_url="http://diagnostic.local") as http:
            if profile_name == "idle":
                await client.connect()
                await consumer.start()

            async def step_workload() -> None:
                nonlocal total_relay_ticks, total_nats_cycles, total_http_requests, total_messages_published
                if profile_name == "idle":
                    resp = await http.get("/health")
                    if resp.status_code != 200:
                        raise RuntimeError(f"Unexpected /health status: {resp.status_code}")
                    total_http_requests += 1
                    total_relay_ticks += await _run_relay_ticks(1)
                    await asyncio.sleep(config.sample_interval_seconds)
                    return

                # Repeatable load profile: bounded NATS start/stop/reconnect + relay ticks + /health
                for _ in range(config.cycles_per_sample):
                    total_relay_ticks += await _run_relay_ticks(config.relay_ticks_per_cycle)
                    for _ in range(config.http_health_requests_per_cycle):
                        resp = await http.get("/health")
                        if resp.status_code != 200:
                            raise RuntimeError(f"Unexpected /health status: {resp.status_code}")
                        total_http_requests += 1

                for _ in range(config.nats_reconnect_cycles):
                    await client.connect()
                    await consumer.start()
                    payload = f'{{"diag_seq":{rng.randint(1, 100000)}}}'.encode()
                    await setup_client.jetstream.publish(subject, payload)
                    total_messages_published += 1
                    await asyncio.sleep(min(0.05, config.nats_fetch_timeout_seconds))
                    await consumer.stop()
                    await client.close()
                    total_nats_cycles += 1

                await asyncio.sleep(max(0.0, config.sample_interval_seconds * 0.1))

            # Warm-up phase (always execute at least one full workload step before baseline snapshot)
            warmup_start = time.monotonic()
            await step_workload()
            while (time.monotonic() - warmup_start) < config.warmup_seconds:
                await step_workload()

            gc.collect()
            start_types = collect_object_type_counts()
            start_overrides = collect_dependency_override_counts()
            start_tasks = len(asyncio.all_tasks())
            measure_start = time.monotonic()
            samples: list[MemorySample] = [_take_sample(0.0, cgroup_dir)]
            start_snapshot = tracemalloc.take_snapshot()

            while (time.monotonic() - measure_start) < config.measurement_seconds:
                await step_workload()
                elapsed = time.monotonic() - measure_start
                samples.append(_take_sample(elapsed, cgroup_dir))

            gc.collect()
            end_snapshot = tracemalloc.take_snapshot()
            end_types = collect_object_type_counts()
            end_overrides = collect_dependency_override_counts()
            end_tasks = len(asyncio.all_tasks())
            samples.append(_take_sample(time.monotonic() - measure_start, cgroup_dir))

            if profile_name == "idle":
                await consumer.stop()
                await client.close()

            diffs = end_snapshot.compare_to(start_snapshot, "lineno")
            tracemalloc_delta_kib = sum(d.size_diff for d in diffs) / 1024.0
            evaluation = evaluate_profile_metrics(
                config=config,
                samples=samples,
                start_overrides=start_overrides,
                end_overrides=end_overrides,
                start_tasks=start_tasks,
                end_tasks=end_tasks,
                tracemalloc_delta_kib=tracemalloc_delta_kib,
            )

            return {
                "profile": profile_name,
                "status": evaluation["status"],
                "evaluation": evaluation,
                "workload_counts": {
                    "relay_ticks": total_relay_ticks,
                    "nats_start_stop_cycles": total_nats_cycles,
                    "diagnostic_messages_published": total_messages_published,
                    "diagnostic_messages_handled": handler.handled,
                    "http_health_requests": total_http_requests,
                    "samples_collected": len(samples),
                },
                "retained_object_aggregates": {
                    "tracemalloc_top_diffs": collect_tracemalloc_top_diffs(start_snapshot, end_snapshot, limit=10),
                    "top_type_deltas": top_type_deltas(start_types, end_types, limit=12),
                },
                "samples_summary": {
                    "first": asdict(samples[0]),
                    "last": asdict(samples[-1]),
                    "peak_rss_sample": asdict(max(samples, key=lambda s: s.rss_mib)),
                },
            }
    finally:
        await consumer.stop()
        await client.close()
        try:
            await setup_client.jetstream.delete_stream(stream)
            cleanup_deleted = True
            try:
                await setup_client.jetstream.stream_info(stream)
                cleanup_verified = False
            except Exception:
                cleanup_verified = True
        finally:
            await setup_client.close()
            # Attach cleanup audit via nonlocal not needed in return if exception; caller checks NATS separately
            _LAST_CLEANUP_AUDIT[profile_name] = {
                "diagnostic_stream": stream,
                "deleted": cleanup_deleted,
                "verified_absent": cleanup_verified,
            }


_LAST_CLEANUP_AUDIT: dict[str, dict[str, Any]] = {}


def build_reproducer_payload(
    *,
    report: dict[str, Any],
    finding_id: str,
    scenario_id: str,
) -> dict[str, Any]:
    """Build exact reproducer artifact schema required by verification-policy.md."""
    profiles = report.get("profiles", {})
    load_eval = profiles.get("load", {}).get("evaluation", {})
    idle_eval = profiles.get("idle", {}).get("evaluation", {})
    return {
        "findingId": finding_id,
        "scenarioId": scenario_id,
        "revision": report["revision"],
        "environmentFingerprint": report["environment_fingerprint"],
        "input": {
            "mode": report["mode"],
            "canonical_mm01_compliant": report["canonical_mm01_compliant"],
            "profile": report["inputs"]["profile"],
            "seed": report["inputs"]["seed"],
            "memory_limit_mib": report["inputs"]["memory_limit_mib"],
            "warmup_seconds": report["inputs"]["warmup_seconds"],
            "measurement_seconds": report["inputs"]["measurement_seconds"],
            "cycles_per_sample": report["inputs"]["cycles_per_sample"],
            "relay_ticks_per_cycle": report["inputs"]["relay_ticks_per_cycle"],
            "nats_reconnect_cycles": report["inputs"]["nats_reconnect_cycles"],
        },
        "keys": ["rss.net_mib", "rss.ols_slope_mib_per_hour", "cgroup_working_set.peak_mib", "max_override_growth"],
        "route": "/health + NATS diagnostic pull_subscribe + maintenance_runtime.relay_results",
        "domLocator": None,
        "expected": {
            "max_net_rss_mib": report["inputs"]["max_net_rss_mib"],
            "max_ols_slope_mib_per_hour": report["inputs"]["max_ols_slope_mib_per_hour"],
            "max_peak_rss_mib": report["inputs"]["max_peak_rss_mib"],
            "max_peak_working_set_mib": report["inputs"]["max_peak_working_set_mib"],
            "max_override_growth": report["inputs"]["max_override_growth"],
            "max_task_growth": report["inputs"]["max_task_growth"],
            "oom_events": 0,
        },
        "actual": {
            "idle": {
                "status": profiles.get("idle", {}).get("status"),
                "rss": idle_eval.get("rss"),
                "cgroup_working_set": idle_eval.get("cgroup_working_set"),
                "tracemalloc_delta_kib": idle_eval.get("tracemalloc_delta_kib"),
                "max_override_growth": idle_eval.get("max_override_growth"),
                "violations": idle_eval.get("violations"),
            }
            if "idle" in profiles
            else None,
            "load": {
                "status": profiles.get("load", {}).get("status"),
                "rss": load_eval.get("rss"),
                "cgroup_working_set": load_eval.get("cgroup_working_set"),
                "tracemalloc_delta_kib": load_eval.get("tracemalloc_delta_kib"),
                "max_override_growth": load_eval.get("max_override_growth"),
                "violations": load_eval.get("violations"),
            }
            if "load" in profiles
            else None,
        },
        "status": report["status"],
        "timestamp": report["finished_at"],
    }


def _maybe_reexec_in_cgroup(args: argparse.Namespace) -> int | None:
    """Wrap execution inside a 512 MiB cgroup v2 via systemd-run when requested."""
    if os.environ.get("EQSITE_MEMORY_PROFILE_IN_CGROUP") == "1":
        return None
    if args.cgroup_wrapper == "off":
        return None

    limit_bytes = args.memory_limit_mib * MIB
    current_cg = read_cgroup_memory()
    if current_cg["available"] and current_cg["limit_bytes"] is not None and current_cg["limit_bytes"] <= limit_bytes:
        return None

    systemd_run = shutil.which("systemd-run")
    if systemd_run is None:
        if args.cgroup_wrapper == "require" or args.mode == "canonical_mm01":
            return 2
        return None

    env = dict(os.environ)
    env["EQSITE_MEMORY_PROFILE_IN_CGROUP"] = "1"
    cmd = [
        systemd_run,
        "--user",
        "--scope",
        "-p",
        f"MemoryMax={args.memory_limit_mib}M",
        "-p",
        "MemorySwapMax=0",
        "--",
        sys.executable,
        *sys.argv,
    ]
    completed = subprocess.run(cmd, env=env, check=False)
    return completed.returncode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bounded API memory profiling harness for ya-metrica-service (MM-01).",
    )
    parser.add_argument(
        "--mode",
        choices=("canonical_mm01", "short_diagnostic"),
        default="canonical_mm01",
        help="Execution mode: canonical_mm01 (30m warmup + 120m measurement per profile, 512 MiB) "
        "or short_diagnostic (explicitly marked non-canonical).",
    )
    parser.add_argument("--profile", choices=("idle", "load", "both"), default="both")
    parser.add_argument("--seed", type=int, default=20261209)
    parser.add_argument("--memory-limit-mib", type=int, default=CANONICAL_MEMORY_LIMIT_MIB)
    parser.add_argument("--warmup-seconds", type=float, default=None)
    parser.add_argument("--measurement-seconds", type=float, default=None)
    parser.add_argument("--sample-interval-seconds", type=float, default=None)
    parser.add_argument("--slope-window-seconds", type=float, default=CANONICAL_SLOPE_WINDOW_SECONDS)
    parser.add_argument("--cycles-per-sample", type=int, default=5)
    parser.add_argument("--relay-ticks-per-cycle", type=int, default=5)
    parser.add_argument("--nats-reconnect-cycles", type=int, default=2)
    parser.add_argument("--http-health-requests-per-cycle", type=int, default=2)
    parser.add_argument("--nats-fetch-timeout-seconds", type=float, default=0.2)
    parser.add_argument("--max-net-rss-mib", type=float, default=CANONICAL_MAX_NET_RSS_MIB)
    parser.add_argument("--max-ols-slope-mib-per-hour", type=float, default=CANONICAL_MAX_OLS_SLOPE_MIB_PER_HOUR)
    parser.add_argument("--max-peak-rss-mib", type=float, default=CANONICAL_MAX_PEAK_RSS_MIB)
    parser.add_argument("--max-peak-working-set-mib", type=float, default=CANONICAL_MAX_PEAK_WORKING_SET_MIB)
    parser.add_argument("--max-override-growth", type=int, default=0)
    parser.add_argument("--max-container-growth", type=int, default=0)
    parser.add_argument("--max-task-growth", type=int, default=0)
    parser.add_argument("--max-tracemalloc-delta-kib", type=float, default=None)
    parser.add_argument("--cgroup-wrapper", choices=("auto", "require", "off"), default="auto")
    parser.add_argument("--nats-url", default="nats://127.0.0.1:4222")
    parser.add_argument("--output", type=Path, required=True, help="Path to write redacted JSON report.")
    parser.add_argument("--reproducer-output", type=Path, default=None, help="Optional exact reproducer JSON path.")
    parser.add_argument("--finding-id", default="P1-API-MEMORY")
    parser.add_argument("--scenario-id", default="MM-01")
    return parser


def resolve_config(args: argparse.Namespace) -> ProfileConfig:
    if args.mode == "canonical_mm01":
        warmup = CANONICAL_WARMUP_SECONDS if args.warmup_seconds is None else args.warmup_seconds
        measurement = CANONICAL_MEASUREMENT_SECONDS if args.measurement_seconds is None else args.measurement_seconds
        interval = 30.0 if args.sample_interval_seconds is None else args.sample_interval_seconds
        if any(
            (
                args.memory_limit_mib != CANONICAL_MEMORY_LIMIT_MIB,
                warmup < CANONICAL_WARMUP_SECONDS,
                measurement < CANONICAL_MEASUREMENT_SECONDS,
            )
        ):
            raise ValueError(
                "canonical_mm01 requires memory_limit_mib=512, warmup_seconds>=1800, measurement_seconds>=7200; "
                "use --mode short_diagnostic for shorter diagnostic runs"
            )
    else:
        warmup = 2.0 if args.warmup_seconds is None else args.warmup_seconds
        measurement = 8.0 if args.measurement_seconds is None else args.measurement_seconds
        interval = 0.5 if args.sample_interval_seconds is None else args.sample_interval_seconds

    return ProfileConfig(
        mode=args.mode,
        profile=args.profile,
        seed=args.seed,
        memory_limit_mib=args.memory_limit_mib,
        warmup_seconds=warmup,
        measurement_seconds=measurement,
        sample_interval_seconds=interval,
        slope_window_seconds=args.slope_window_seconds,
        cycles_per_sample=args.cycles_per_sample,
        relay_ticks_per_cycle=args.relay_ticks_per_cycle,
        nats_reconnect_cycles=args.nats_reconnect_cycles,
        http_health_requests_per_cycle=args.http_health_requests_per_cycle,
        nats_fetch_timeout_seconds=args.nats_fetch_timeout_seconds,
        max_net_rss_mib=args.max_net_rss_mib,
        max_ols_slope_mib_per_hour=args.max_ols_slope_mib_per_hour,
        max_peak_rss_mib=args.max_peak_rss_mib,
        max_peak_working_set_mib=args.max_peak_working_set_mib,
        max_override_growth=args.max_override_growth,
        max_container_growth=args.max_container_growth,
        max_task_growth=args.max_task_growth,
        max_tracemalloc_delta_kib=(
            args.max_tracemalloc_delta_kib
            if args.max_tracemalloc_delta_kib is not None
            else (None if args.mode == "canonical_mm01" else 512.0)
        ),
        cgroup_wrapper=args.cgroup_wrapper,
        nats_url=local_nats_url(args.nats_url),
    )


async def run_harness(config: ProfileConfig) -> dict[str, Any]:
    started_at = datetime.now(UTC).isoformat()
    cgroup_dir = resolve_cgroup_v2_dir()
    cgroup_info = read_cgroup_memory(cgroup_dir)
    expected_limit_bytes = config.memory_limit_mib * MIB
    cgroup_limit_enforced = all(
        (
            bool(cgroup_info["available"]),
            cgroup_info["limit_bytes"] is not None and cgroup_info["limit_bytes"] <= expected_limit_bytes,
        )
    )

    if (config.cgroup_wrapper == "require" or config.mode == "canonical_mm01") and not cgroup_limit_enforced:
        return {
            "status": "blocked",
            "reason": "512 MiB cgroup v2 memory limit is not enforced in current execution environment",
            "mode": config.mode,
            "canonical_mm01_compliant": False,
            "revision": git_revision(),
            "code_fingerprint": code_fingerprint(),
            "environment_fingerprint": f"python={sys.version.split()[0]};cgroup_enforced={cgroup_limit_enforced}",
            "inputs": asdict(config),
            "cgroup": cgroup_info,
            "started_at": started_at,
            "finished_at": datetime.now(UTC).isoformat(),
            "profiles": {},
            "cleanup_audit": {},
        }

    # Measure instrumentation overhead of tracemalloc explicitly
    gc.collect()
    rss_before_tm = read_proc_status_memory()["rss_mib"]
    tracemalloc.start(8)
    gc.collect()
    rss_after_tm = read_proc_status_memory()["rss_mib"]
    tm_cur, tm_peak = tracemalloc.get_traced_memory()
    instrumentation_overhead = {
        "tracemalloc_nframe": 8,
        "rss_delta_mib": round(rss_after_tm - rss_before_tm, 4),
        "tracemalloc_baseline_kib": round(tm_cur / 1024.0, 2),
        "tracemalloc_baseline_peak_kib": round(tm_peak / 1024.0, 2),
    }

    _LAST_CLEANUP_AUDIT.clear()
    selected = ("idle", "load") if config.profile == "both" else (config.profile,)
    profiles_result: dict[str, Any] = {}
    status = "passed"
    reason: str | None = None

    try:
        for name in selected:
            result = await _run_single_profile(profile_name=name, config=config, cgroup_dir=cgroup_dir)
            profiles_result[name] = result
            if result["status"] != "passed":
                status = "failed"
    except Exception as exc:
        status = "blocked"
        reason = f"{type(exc).__name__}: local runtime dependency unavailable"
    finally:
        tracemalloc.stop()

    canonical_compliant = all(
        (
            config.mode == "canonical_mm01",
            cgroup_limit_enforced,
            config.profile == "both",
            config.warmup_seconds >= CANONICAL_WARMUP_SECONDS,
            config.measurement_seconds >= CANONICAL_MEASUREMENT_SECONDS,
            config.memory_limit_mib == CANONICAL_MEMORY_LIMIT_MIB,
        )
    )

    report = {
        "status": status,
        "reason": reason,
        "mode": config.mode,
        "canonical_mm01_compliant": canonical_compliant,
        "canonical_mm01_note": (
            "Canonical 150-minute MM-01 run"
            if canonical_compliant
            else "Short diagnostic run is NOT a canonical 150-minute MM-01 PASS"
        ),
        "revision": git_revision(),
        "code_fingerprint": code_fingerprint(),
        "environment_fingerprint": (
            f"python={sys.version.split()[0]};cgroup_enforced={cgroup_limit_enforced};"
            f"cgroup_limit_bytes={cgroup_info['limit_bytes']}"
        ),
        "inputs": asdict(config),
        "cgroup": cgroup_info,
        "instrumentation_overhead": instrumentation_overhead,
        "profiles": profiles_result,
        "cleanup_audit": dict(_LAST_CLEANUP_AUDIT),
        "started_at": started_at,
        "finished_at": datetime.now(UTC).isoformat(),
    }
    return report


def main_cli(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = resolve_config(args)
    except ValueError as exc:
        print(json.dumps({"status": "blocked", "reason": str(exc)}, ensure_ascii=False))
        return 2

    reexec_code = _maybe_reexec_in_cgroup(args)
    if reexec_code is not None:
        return reexec_code

    report = asyncio.run(run_harness(config))
    assert_no_secrets_in_payload(report)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    if args.reproducer_output is not None:
        reproducer = build_reproducer_payload(
            report=report,
            finding_id=args.finding_id,
            scenario_id=args.scenario_id,
        )
        assert_no_secrets_in_payload(reproducer)
        args.reproducer_output.parent.mkdir(parents=True, exist_ok=True)
        args.reproducer_output.write_text(
            json.dumps(reproducer, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )

    summary = {
        "status": report["status"],
        "mode": report["mode"],
        "canonical_mm01_compliant": report["canonical_mm01_compliant"],
        "output": str(args.output),
        "profiles": {
            name: {
                "status": p["status"],
                "net_rss_mib": p["evaluation"]["rss"]["net_mib"],
                "ols_slope_mib_per_hour": p["evaluation"]["rss"]["ols_slope_mib_per_hour"],
                "peak_rss_mib": p["evaluation"]["rss"]["peak_mib"],
                "peak_ws_mib": p["evaluation"]["cgroup_working_set"]["peak_mib"],
                "tracemalloc_delta_kib": p["evaluation"]["tracemalloc_delta_kib"],
                "max_override_growth": p["evaluation"]["max_override_growth"],
                "violations": p["evaluation"]["violations"],
            }
            for name, p in report.get("profiles", {}).items()
        },
        "cleanup_audit": report.get("cleanup_audit", {}),
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if report["status"] == "passed":
        return 0
    if report["status"] == "blocked":
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main_cli())
