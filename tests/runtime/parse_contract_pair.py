"""CT-DC (DC-04): paired producer (seo-service) -> consumer (ya-metrica-service) wire contract harness.

Runs production producer code in services/seo-service's own lockfile environment and validates the exact
wire bytes, headers, subject, and ack/nak/term outcomes using production ya-metrica-service DTO/handler/consumer
in ya-metrica-service's own lockfile environment. Never publishes to any live NATS broker.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4, uuid5

SERVICE_ROOT = Path(__file__).resolve().parents[2]
SRC_ROOT = SERVICE_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from clients.nats.consumers.parse_run import ParseRunConsumer  # noqa: E402
from clients.nats.handlers.parse_run import ParseRunHandler  # noqa: E402
from core.entities.metrica_parse import DateMode, ParseKind  # noqa: E402
from core.exceptions.parse import (  # noqa: E402
    MetricaBindingMissingError,
    ParseAlreadyActiveError,
    ParseJobAlreadyExistsError,
    ParseRangeError,
    YandexIntegrationUnavailableError,
)
from core.schemas.messaging.parse_command import (  # noqa: E402
    NAMESPACE_PARSE_COMMANDS,
    PARSE_RUN_SUBJECT,
    ParseCommand,
)
from core.schemas.parse import DateRange, ParseEnqueueOutDto, ParseTaskOutDto  # noqa: E402
from settings import NatsSettings  # noqa: E402

PRODUCER_SNIPPET = r"""
import asyncio
import json
import sys
from datetime import UTC, date, datetime
from types import SimpleNamespace
from uuid import uuid4

from clients.nats.publisher import ParseCommandPublisher
from core.entities.parse_dispatch import ParseDispatchTrigger
from core.schemas.messaging.parse_command import ParseCommand, ParseWindow, schedule_job_id
from providers.ya_metrica import YaMetricaParseProvider


class _CaptureTransport:
    def __init__(self) -> None:
        self.captured = []

    async def publish(self, *, subject: str, payload: bytes, headers: dict[str, str]):
        self.captured.append(
            {
                "subject": subject,
                "payload_json": payload.decode("utf-8"),
                "headers": dict(headers),
            }
        )
        return SimpleNamespace(duplicate=False)


async def _run() -> None:
    provider = YaMetricaParseProvider(client=SimpleNamespace())
    transport = _CaptureTransport()
    publisher = ParseCommandPublisher(client=transport)
    now = datetime(2026, 10, 26, 0, 0, 3, tzinfo=UTC)
    eq_schedule = uuid4()
    eq_manual_auto = uuid4()
    eq_manual_explicit = uuid4()

    commands = [
        (
            "schedule_auto",
            ParseCommand(
                occurred_at=now,
                job_id=schedule_job_id(provider.code, eq_schedule, date(2026, 10, 26)),
                provider=provider.code,
                equestrian_id=eq_schedule,
                trigger=ParseDispatchTrigger.SCHEDULE.value,
                window=ParseWindow(mode="auto"),
                params=provider.build_params(trigger=ParseDispatchTrigger.SCHEDULE),
            ),
        ),
        (
            "manual_auto",
            ParseCommand(
                occurred_at=now,
                job_id=uuid4(),
                provider=provider.code,
                equestrian_id=eq_manual_auto,
                trigger=ParseDispatchTrigger.MANUAL.value,
                window=ParseWindow(mode="auto"),
                params=provider.build_params(trigger=ParseDispatchTrigger.MANUAL),
            ),
        ),
        (
            "manual_explicit",
            ParseCommand(
                occurred_at=now,
                job_id=uuid4(),
                provider=provider.code,
                equestrian_id=eq_manual_explicit,
                trigger=ParseDispatchTrigger.MANUAL.value,
                window=ParseWindow(
                    mode="explicit",
                    date_from=date(2026, 10, 21),
                    date_to=date(2026, 10, 25),
                ),
                params=provider.build_params(trigger=ParseDispatchTrigger.MANUAL),
            ),
        ),
    ]

    cases = []
    for name, command in commands:
        published = await publisher.publish(command=command)
        wire = transport.captured[-1]
        cases.append(
            {
                "name": name,
                "subject": wire["subject"],
                "headers": wire["headers"],
                "payload_json": wire["payload_json"],
                "job_id": str(published.job_id),
                "message_id": str(published.message_id),
            }
        )

    print(
        json.dumps(
            {
                "pythonExecutable": sys.executable,
                "venvPrefix": sys.prefix,
                "providerCode": provider.code,
                "providerSubject": provider.subject,
                "cases": cases,
            }
        )
    )


asyncio.run(_run())
"""


class _ListLogHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(self.format(record))


def _check_asyncapi_contract(seo_dir: Path, metrica_dir: Path) -> dict[str, object]:
    seo_spec = seo_dir / "docs" / "asyncapi.yaml"
    metrica_spec = metrica_dir / "docs" / "asyncapi.yaml"
    if not seo_spec.is_file() or not metrica_spec.is_file():
        return {"ok": False, "reason": "missing_asyncapi_spec"}
    seo_text = seo_spec.read_text(encoding="utf-8")
    metrica_text = metrica_spec.read_text(encoding="utf-8")
    required_markers = (
        "commands.parse.ya_metrica.run:",
        "x-jetstream-stream: PARSE_COMMANDS",
        "durable: ya-metrica-parse-run",
        "filter-subject: commands.parse.ya_metrica.run",
        "ack-policy: explicit",
        "max-deliver: 5",
    )
    seo_missing = [m for m in required_markers if m not in seo_text]
    metrica_missing = [m for m in required_markers if m not in metrica_text]
    return {
        "ok": not seo_missing and not metrica_missing,
        "seoMissing": seo_missing,
        "metricaMissing": metrica_missing,
    }


def _produce_from_seo_env(seo_dir: Path, *, timeout_seconds: int) -> tuple[dict | None, str | None]:
    required = [
        seo_dir / "pyproject.toml",
        seo_dir / "uv.lock",
        seo_dir / "src" / "clients" / "nats" / "publisher.py",
        seo_dir / "src" / "core" / "schemas" / "messaging" / "parse_command.py",
        seo_dir / "src" / "providers" / "ya_metrica.py",
    ]
    missing = [str(p.relative_to(seo_dir)) for p in required if not p.is_file()]
    if missing:
        return None, f"missing peer files in seo-service: {', '.join(missing)}"

    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    env["PYTHONPATH"] = "src"
    try:
        proc = subprocess.run(
            ["uv", "run", "--frozen", "--offline", "python", "-c", PRODUCER_SNIPPET],
            cwd=str(seo_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, f"peer env execution blocked: {type(exc).__name__}"
    if proc.returncode != 0:
        return None, f"peer env returned exit code {proc.returncode}"
    try:
        data = json.loads(proc.stdout.strip().splitlines()[-1])
    except IndexError, json.JSONDecodeError:
        return None, "peer env output was not valid JSON"
    return data, None


async def _validate_consumer_matrix(produced: dict) -> dict[str, object]:
    log_capture = _ListLogHandler()
    root_logger = logging.getLogger()
    old_level = root_logger.level
    root_logger.setLevel(logging.INFO)
    root_logger.addHandler(log_capture)

    forbidden_account = str(uuid4())
    forbidden_token = "TOKEN_SECRET_PAIR"
    forbidden_url = "https://yandex-service.internal/api/service/metrica/secret"

    try:
        validated_cases: list[dict[str, object]] = []
        for case in produced["cases"]:
            payload_bytes = case["payload_json"].encode("utf-8")
            subject = case["subject"]
            headers = case["headers"]
            parsed = ParseCommand.model_validate_json(payload_bytes)
            expected_msg_id = str(uuid5(NAMESPACE_PARSE_COMMANDS, f"ya_metrica:{parsed.job_id}"))
            assert parsed.schema_version == 1
            assert parsed.provider == "ya_metrica"
            assert subject == PARSE_RUN_SUBJECT
            assert headers.get("Nats-Msg-Id") == expected_msg_id == case["message_id"]
            assert str(parsed.job_id) == case["job_id"]
            validated_cases.append(
                {
                    "name": case["name"],
                    "subject": subject,
                    "schemaVersion": parsed.schema_version,
                    "provider": parsed.provider,
                    "trigger": parsed.trigger,
                    "windowMode": parsed.window.mode,
                    "msgIdMatches": True,
                }
            )

        # Exercise production ParseRunConsumer + ParseRunHandler across full DC-04 ack/nak/term matrix
        sample = produced["cases"][0]
        sample_payload = sample["payload_json"].encode("utf-8")
        sample_cmd = ParseCommand.model_validate_json(sample_payload)
        run_id = uuid4()
        task_id = uuid4()
        admitted_dto = ParseEnqueueOutDto(
            run_id=run_id,
            equestrian_id=sample_cmd.equestrian_id,
            date_mode=DateMode.AUTO,
            clamped=False,
            ranges={ParseKind.PAGES: DateRange(date_from=date(2026, 10, 21), date_to=date(2026, 10, 25))},
            tasks=[
                ParseTaskOutDto(
                    id=task_id,
                    kind=ParseKind.PAGES,
                    sequence=0,
                    date_from=date(2026, 10, 21),
                    date_to=date(2026, 10, 25),
                )
            ],
        )

        async def _run_delivery(
            *,
            payload: bytes,
            subject: str,
            service_result: object = None,
            service_error: Exception | None = None,
        ) -> tuple[str, list[str], int]:
            log_capture.messages.clear()
            service = AsyncMock()
            if service_error is not None:
                service.enqueue.side_effect = service_error
            else:
                service.enqueue.return_value = service_result
            consumer = ParseRunConsumer(
                client=MagicMock(),
                settings=NatsSettings.model_validate({}),
                handler=ParseRunHandler(service=service),
            )
            msg = MagicMock(
                data=payload,
                headers={
                    "Nats-Msg-Id": sample["headers"]["Nats-Msg-Id"],
                    "Authorization": f"Bearer {forbidden_token}",
                    "X-Peer-Url": forbidden_url,
                    "X-Yandex-Account": forbidden_account,
                },
                subject=subject,
            )
            msg.ack, msg.nak, msg.term = AsyncMock(), AsyncMock(), AsyncMock()
            await consumer._process_message(msg)
            actions = [name for name in ("ack", "nak", "term") if getattr(msg, name).await_count == 1]
            assert len(actions) == 1, f"expected exactly 1 broker action, got {actions}"
            return actions[0], list(log_capture.messages), service.enqueue.await_count

        matrix_checks: dict[str, dict[str, object]] = {}
        all_logs: list[str] = []

        # 1. Valid -> enqueued -> ACK
        action, logs, calls = await _run_delivery(
            payload=sample_payload, subject=PARSE_RUN_SUBJECT, service_result=admitted_dto
        )
        all_logs.extend(logs)
        assert action == "ack" and calls == 1
        assert any(
            "outcome=enqueued" in m and str(sample_cmd.job_id) in m and str(run_id) in m and str(task_id) in m
            for m in logs
        )
        matrix_checks["valid_enqueued"] = {"action": action, "outcome": "enqueued", "enqueueCalls": calls}

        # 2. Valid maintenance wait -> waiting -> ACK
        action, logs, calls = await _run_delivery(
            payload=sample_payload, subject=PARSE_RUN_SUBJECT, service_result=None
        )
        all_logs.extend(logs)
        assert action == "ack" and calls == 1
        assert any("outcome=waiting" in m and str(sample_cmd.job_id) in m for m in logs)
        assert not any("outcome=enqueued" in m for m in logs)
        matrix_checks["valid_waiting"] = {"action": action, "outcome": "waiting", "enqueueCalls": calls}

        # 3-6. Domain ACK outcomes
        for name, exc, expected_outcome in (
            ("duplicate", ParseJobAlreadyExistsError(), "duplicate"),
            ("active_run", ParseAlreadyActiveError(), "already_active"),
            ("missing_binding", MetricaBindingMissingError(), "binding_missing"),
            ("invalid_range", ParseRangeError(), "invalid_range"),
        ):
            action, logs, calls = await _run_delivery(
                payload=sample_payload, subject=PARSE_RUN_SUBJECT, service_error=exc
            )
            all_logs.extend(logs)
            assert action == "ack" and calls == 1
            assert any(f"outcome={expected_outcome}" in m and str(sample_cmd.job_id) in m for m in logs)
            matrix_checks[name] = {"action": action, "outcome": expected_outcome, "enqueueCalls": calls}

        # 7. Transient failures -> NAK (domain unavailable + unexpected runtime error carrying secrets)
        for name, err in (
            ("transient_yandex_unavailable", YandexIntegrationUnavailableError()),
            (
                "transient_storage_or_runtime",
                RuntimeError(f"{forbidden_token} {forbidden_account} {forbidden_url}"),
            ),
        ):
            action, logs, calls = await _run_delivery(
                payload=sample_payload,
                subject=PARSE_RUN_SUBJECT,
                service_error=err,
            )
            all_logs.extend(logs)
            assert action == "nak" and calls == 1
            assert any("outcome=retry" in m and str(sample_cmd.job_id) in m for m in logs)
            matrix_checks[name] = {"action": action, "outcome": "retry", "enqueueCalls": calls}

        # 8. Invalid envelopes & subject mismatch -> TERM before storage
        base_obj = json.loads(sample["payload_json"])
        invalid_variants = [
            ("invalid_schema_version", {**base_obj, "schema_version": 2}, PARSE_RUN_SUBJECT),
            ("invalid_provider", {**base_obj, "provider": "other_provider"}, PARSE_RUN_SUBJECT),
            ("invalid_params", {**base_obj, "params": {"token": forbidden_token}}, PARSE_RUN_SUBJECT),
            ("invalid_subject", base_obj, "commands.parse.other.run"),
        ]
        for name, body_obj, subj in invalid_variants:
            action, logs, calls = await _run_delivery(payload=json.dumps(body_obj).encode("utf-8"), subject=subj)
            all_logs.extend(logs)
            assert action == "term" and calls == 0
            matrix_checks[name] = {"action": action, "enqueueCalls": calls}

        joined_logs = "\n".join(all_logs)
        leaked = [
            label
            for label, secret in (
                ("account_id", forbidden_account),
                ("token", forbidden_token),
                ("peer_url", forbidden_url),
                ("payload_window", '"window"'),
                ("payload_params", '"params"'),
                ("traceback", "Traceback"),
            )
            if secret in joined_logs
        ]
        assert not leaked, f"forbidden markers found in logs: {leaked}"

        return {
            "validatedCases": validated_cases,
            "ackNakTermMatrix": matrix_checks,
            "logRedactionClean": True,
            "checkedForbiddenCategories": ["account_id", "token", "peer_url", "payload", "traceback"],
        }
    finally:
        root_logger.removeHandler(log_capture)
        root_logger.setLevel(old_level)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="CT-DC paired wire contract harness: seo-service producer -> ya-metrica-service consumer."
    )
    parser.add_argument(
        "--seo-service-dir",
        type=Path,
        default=SERVICE_ROOT.parent / "seo-service",
        help="Path to services/seo-service checkout with its own uv.lock/.venv.",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=30,
        help="Subprocess timeout in seconds (1..120).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional JSON report path (must not contain secrets).",
    )
    args = parser.parse_args(argv)
    if not 1 <= args.timeout_seconds <= 120:
        parser.error("--timeout-seconds must be between 1 and 120")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    seo_dir = args.seo_service_dir.resolve()
    now = datetime.now(UTC).isoformat()

    produced, block_reason = _produce_from_seo_env(seo_dir, timeout_seconds=args.timeout_seconds)
    if block_reason is not None or produced is None:
        report = {
            "scenarioId": "DC-04",
            "status": "blocked",
            "reason": block_reason or "peer producer unavailable",
            "publishedToLiveBroker": False,
            "wireContractUnchanged": None,
            "externalGapBoundary": "EXT-01 (real cluster/provider end-to-end) remains unchecked",
            "timestamp": now,
        }
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        return 2

    producer_venv = Path(produced["venvPrefix"]).resolve()
    consumer_venv = Path(sys.prefix).resolve()
    separate_envs = producer_venv != consumer_venv and producer_venv == (seo_dir / ".venv").resolve()
    if not separate_envs:
        report = {
            "scenarioId": "DC-04",
            "status": "blocked",
            "reason": "producer and consumer did not run in separate service lockfile environments",
            "publishedToLiveBroker": False,
            "timestamp": now,
        }
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        return 2

    asyncapi_check = _check_asyncapi_contract(seo_dir, SERVICE_ROOT)
    try:
        consumer_result = asyncio.run(_validate_consumer_matrix(produced))
        status = "passed" if asyncapi_check["ok"] else "failed"
        error_summary = None if status == "passed" else "asyncapi contract mismatch"
    except Exception as exc:
        consumer_result = {}
        status = "failed"
        error_summary = f"{type(exc).__name__}: {exc}"

    report = {
        "scenarioId": "DC-04",
        "status": status,
        "error": error_summary,
        "publishedToLiveBroker": False,
        "wireContractUnchanged": status == "passed",
        "separateLockfileEnvs": separate_envs,
        "producerEnv": {
            "service": "seo-service",
            "venvPrefix": str(producer_venv),
            "providerCode": produced["providerCode"],
            "providerSubject": produced["providerSubject"],
        },
        "consumerEnv": {
            "service": "ya-metrica-service",
            "venvPrefix": str(consumer_venv),
            "expectedSubject": PARSE_RUN_SUBJECT,
        },
        "asyncapiInvariance": asyncapi_check,
        "pairedVerification": consumer_result,
        "externalGapBoundary": (
            "Local paired DTO/handler/ACK-map verification only; live cluster/real provider EXT-01 remains unchecked."
        ),
        "timestamp": now,
    }
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if status == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
