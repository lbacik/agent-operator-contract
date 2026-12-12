"""Producer suite: black-box scenarios against a producer container.

Runnable as a module from the installed package::

    python -m agent_operator_contract.producer_suite --harness ./harness

The suite talks to the producer only through ``agentctl`` over real
``docker exec`` and ``docker run`` (spec section 3), and to the engine only
through the Conformance Harness (spec section 15.1). A Probe (spec section
3.4) is built and run through the shared client's own Probe construction. Every producer reply is
validated in producer mode against the schemas. Scenarios have stable
identifiers; output is one line per scenario (passed, failed or not run with a
reason) plus a summary, and the exit code is non-zero when any scenario
fails. An engine can pass ``--expect-fail`` scenario IDs for known failures:
a listed scenario that fails does not fail the run, while a listed scenario
that passes (or is missing) is reported and fails the run. ``--require-all``
also fails the run when a scenario does not run (an unadvertised capability
or an unsupported harness verb).

Standard library only.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import secrets
import subprocess
import sys
import tarfile
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast

from agent_operator_contract import CONTRACT_MAJOR, client, documents

HarnessStatus = Literal["ok", "unsupported", "error"]
"""How one harness call classified: answered, not supported, or broken."""

ScenarioStatus = Literal["passed", "failed", "not_run"]
"""What one scenario did."""

AGENTCTL = "/usr/local/bin/agentctl"

DEFAULT_REPOSITORY = "example-owner/example-repo"
DEFAULT_CAPABILITIES = ("next-issue", "stop-after")

READ_BUDGET_S = 3.0
"""Spec section 3.3 budget for ``identity``, ``status`` and ``command``."""

MUTATION_BUDGET_S = 10.0
"""Spec section 3.3 budget to commit or reject a mutation."""

ATTEMPTS_BUDGET_S = 5.0
"""Spec section 3.3 budget for ``attempts list`` and ``attempts show``."""

EXPORT_FIRST_BYTE_BUDGET_S = 5.0
"""Spec section 3.3 budget for ``attempts export`` to start streaming."""

QUEUE_BUDGET_S = 20.0
"""Spec section 3.3 budget for ``queue list`` (since 1.3)."""

SNAPSHOT_MAX_BYTES = 256 * 1024
"""Spec section 9.1 bound for a Status Snapshot in compact JSON bytes."""

LOCK_HOLD_MS = 5000
"""How long ``status-during-lock`` holds the engine lock."""

LOCK_SETTLE_S = 1.0
"""How long ``status-during-lock`` waits for the hold to take effect."""

RESTART_RELEASES = 3
"""Harness ``release`` calls a restart may need: the startup hold, then recovery."""

POLL_INTERVAL_S = 0.5
"""How often a scenario re-reads ``command`` or ``status`` while it waits.

The wait itself is bounded by the suite's ``--timeout``."""

STATUS_ARGV = ("--contract", "1", "status")
"""The online ``status`` read the settle and poll helpers send."""


@dataclass(frozen=True)
class HarnessResult:
    """One harness call, classified for the suite."""

    status: HarnessStatus
    """``ok``, ``unsupported`` or ``error`` (failed, usage or a broken reply)."""

    result: dict[str, Any] | None
    detail: str


@dataclass(frozen=True)
class DockerResult:
    """One ``docker exec`` of ``agentctl``: exit code, stdout and stderr."""

    exit_code: int
    stdout: str
    stderr: str


@dataclass(frozen=True)
class SuiteContext:
    """The instance under test, as reported by harness ``setup``."""

    container: str
    exec_user: str
    repository: str
    capabilities: list[str]
    docker: str = "docker"
    timeout: float = 30.0
    image: str = ""
    volumes: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class ScenarioOutcome:
    """What one scenario did: passed, failed or not run with a reason."""

    scenario_id: str
    status: ScenarioStatus
    detail: str = ""


@dataclass(frozen=True)
class Scenario:
    """One named scenario with a stable identifier."""

    id: str
    title: str


def _call_harness(
    harness_cmd: Sequence[str], verb: str, params: dict[str, Any], timeout: float
) -> HarnessResult:
    """Invoke ``<harness> <verb> '<request-json>'`` and classify the reply."""
    request = json.dumps({"verb": verb, "params": params})
    try:
        completed = subprocess.run(
            [*harness_cmd, verb, request],
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return HarnessResult("error", None, f"harness did not run: {exc}")
    try:
        doc = json.loads(completed.stdout)
    except ValueError:
        return HarnessResult("error", None, f"harness stdout is not JSON: {completed.stdout!r}")
    errors = documents.validate_harness_reply(doc)
    if errors:
        return HarnessResult("error", None, f"harness reply is invalid: {'; '.join(errors)}")
    if not isinstance(doc, dict):
        return HarnessResult("error", None, "harness reply is not a document")
    if doc.get("ok") is True:
        if completed.returncode != 0:
            return HarnessResult("error", None, f"harness ok:true with exit {completed.returncode}")
        result = doc.get("result")
        if not isinstance(result, dict):
            return HarnessResult("error", None, "harness ok:true without a result object")
        return HarnessResult("ok", result, "")
    code = doc["error"]["code"]
    expected_exit = documents.HARNESS_EXIT_CODES.get(code)
    if completed.returncode != expected_exit:
        return HarnessResult(
            "error",
            None,
            f"harness error {code!r} with exit {completed.returncode}, expected {expected_exit}",
        )
    if code == "unsupported":
        details = doc["error"].get("details") or {}
        return HarnessResult(
            "unsupported",
            None,
            f"{details.get('what', '?')}:{details.get('name', '?')}",
        )
    message = doc["error"].get("message", "")
    return HarnessResult("error", None, f"harness answered {code}: {message}")


def _docker_exec(
    docker: str, container: str, exec_user: str, agentctl_argv: list[str], timeout: float
) -> DockerResult:
    """Run ``agentctl`` inside the container exactly as spec section 3.1 says."""
    completed = subprocess.run(
        [docker, "exec", "--user", exec_user, container, AGENTCTL, *agentctl_argv],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return DockerResult(completed.returncode, completed.stdout, completed.stderr)


def _popen_export(
    docker: str, container: str, exec_user: str, agentctl_argv: list[str]
) -> subprocess.Popen[bytes]:
    """Start ``agentctl attempts export`` streaming; the caller times first bytes.

    Unbuffered (``bufsize=0``): ``_read_first_byte`` then takes exactly one
    byte from the pipe, and ``communicate`` reads the rest from the same file
    descriptor without losing bytes to a read-ahead buffer.
    """
    return subprocess.Popen(
        [docker, "exec", "--user", exec_user, container, AGENTCTL, *agentctl_argv],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
    )


def _docker_run_argv(ctx: SuiteContext, agentctl_argv: list[str]) -> list[str]:
    """Build the ``docker run`` argv for one Offline Read (spec section 3.2).

    The stopped container's image runs removed (``--rm``) with no network,
    every volume re-mounted read-only at the same destination, and
    ``agentctl`` as the entrypoint. The caller supplies the full agentctl
    argv including ``--contract 1 --offline``.
    """
    argv: list[str] = [
        ctx.docker,
        "run",
        "--rm",
        "--network",
        "none",
        "--user",
        ctx.exec_user,
    ]
    for volume in ctx.volumes:
        name = volume.get("name")
        path = volume.get("path")
        if isinstance(name, str) and name and isinstance(path, str) and path:
            argv += [
                "--mount",
                f"type=volume,src={name},dst={path},readonly",
            ]
    argv += ["--entrypoint", AGENTCTL, ctx.image, *agentctl_argv]
    return argv


def _docker_run(
    ctx: SuiteContext, agentctl_argv: list[str], timeout: float | None = None
) -> DockerResult:
    """Run one Offline Read through ``docker run`` (spec section 3.2)."""
    argv = _docker_run_argv(ctx, agentctl_argv)
    completed = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        timeout=ctx.timeout if timeout is None else timeout,
    )
    return DockerResult(completed.returncode, completed.stdout, completed.stderr)


def _popen_run(ctx: SuiteContext, agentctl_argv: list[str]) -> subprocess.Popen[bytes]:
    """Start one offline ``attempts export`` streaming through ``docker run``.

    Unbuffered for the same reason as ``_popen_export``.
    """
    return subprocess.Popen(
        _docker_run_argv(ctx, agentctl_argv),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
    )


def _docker_inspect(ctx: SuiteContext) -> dict[str, Any]:
    """Read the instance container's ``docker inspect`` entry (spec section 3.4).

    Raises ``OSError``, ``ValueError`` or ``subprocess.TimeoutExpired`` when
    Docker cannot answer with one entry.
    """
    completed = subprocess.run(
        [ctx.docker, "inspect", ctx.container],
        capture_output=True,
        text=True,
        timeout=ctx.timeout,
    )
    if completed.returncode != 0:
        raise OSError(f"docker inspect exited {completed.returncode}: {completed.stderr.strip()}")
    entries = json.loads(completed.stdout)
    if not isinstance(entries, list) or not entries or not isinstance(entries[0], dict):
        raise ValueError("docker inspect did not answer one entry")
    entry: dict[str, Any] = entries[0]
    return entry


def _docker_probe(
    ctx: SuiteContext,
    target: client.ProbeTarget,
    agentctl_argv: list[str],
    timeout: float | None = None,
) -> DockerResult:
    """Run one Probe exactly as the shared client builds it (spec section 3.4).

    The argv comes from :func:`client.probe_docker_argv` and the environment
    values only from :func:`client.probe_environment`, never from argv.
    """
    completed = subprocess.run(
        [ctx.docker, *client.probe_docker_argv(target, agentctl_argv)],
        capture_output=True,
        text=True,
        timeout=client.QUEUE_LIST_TIMEOUT if timeout is None else timeout,
        env=client.probe_environment(target),
    )
    return DockerResult(completed.returncode, completed.stdout, completed.stderr)


def _tar_digest(data: bytes) -> str:
    """Digest every member of a tar stream: name, type, mode, mtime, size and content."""
    rows: list[list[Any]] = []
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        for member in archive.getmembers():
            content = b""
            if member.isfile():
                extracted = archive.extractfile(member)
                content = extracted.read() if extracted is not None else b""
            rows.append(
                [
                    member.name,
                    member.type.decode("ascii", "replace"),
                    member.mode,
                    member.mtime,
                    member.size,
                    member.linkname,
                    hashlib.sha256(content).hexdigest(),
                ]
            )
    rows.sort()
    return hashlib.sha256(json.dumps(rows).encode("utf-8")).hexdigest()


def _volume_digest(ctx: SuiteContext) -> str:
    """Digest the instance's state volumes, read from the stopped container.

    ``docker cp <container>:<path> -`` streams each volume's tree as a tar
    without running anything in the producer image, so the digest needs no
    tool inside it. A file whose content, mode or mtime changed, or a file
    added or removed, changes the digest. Raises ``OSError``,
    ``tarfile.TarError`` or ``subprocess.TimeoutExpired`` when a volume cannot
    be read.
    """
    digest = hashlib.sha256()
    for volume in ctx.volumes:
        path = volume.get("path")
        if not isinstance(path, str) or not path:
            continue
        completed = subprocess.run(
            [ctx.docker, "cp", f"{ctx.container}:{path}", "-"],
            capture_output=True,
            timeout=ctx.timeout,
        )
        if completed.returncode != 0:
            stderr = completed.stderr.decode("utf-8", "replace").strip()
            raise OSError(f"docker cp of {path} exited {completed.returncode}: {stderr}")
        digest.update(f"{path}\0{_tar_digest(completed.stdout)}\0".encode())
    return digest.hexdigest()


def _read_first_byte(proc: subprocess.Popen[bytes], budget_s: float) -> tuple[bytes, float]:
    """Read one byte of a streaming export; empty when nothing arrives in budget."""
    chunk: list[bytes] = []

    def _read() -> None:
        try:
            data = proc.stdout.read(1) if proc.stdout is not None else b""
        except (OSError, ValueError):
            data = b""
        chunk.append(data)

    started = time.monotonic()
    reader = threading.Thread(target=_read, daemon=True)
    reader.start()
    reader.join(budget_s)
    return (chunk[0] if chunk else b""), time.monotonic() - started


def _read_export_ready(proc: subprocess.Popen[bytes], budget_s: float) -> tuple[bool, float]:
    """Wait for a held export's ``export-manifest-ready`` stderr line.

    While ``during-export`` is held the producer determines its manifest,
    writes this single line to stderr (flushed) and pauses before reading
    file entries, so the suite can run ``grow-archive`` deterministically
    after the manifest snapshot and before that file is streamed.
    """
    chunk: list[bytes] = []

    def _read() -> None:
        try:
            data = proc.stderr.readline() if proc.stderr is not None else b""
        except (OSError, ValueError):
            data = b""
        chunk.append(data)

    started = time.monotonic()
    reader = threading.Thread(target=_read, daemon=True)
    reader.start()
    reader.join(budget_s)
    line = chunk[0] if chunk else b""
    return b"export-manifest-ready" in line, time.monotonic() - started


def _stop_export(proc: subprocess.Popen[bytes]) -> None:
    """Terminate a streaming export after its first bytes were measured."""
    with contextlib.suppress(OSError, ValueError):
        proc.kill()
    with contextlib.suppress(OSError, ValueError, subprocess.TimeoutExpired):
        proc.wait(timeout=10.0)


def _check_export_stream(data: bytes, attempt_id: str) -> list[str]:
    """Check a drained export tar: manifest first, entries matching their hashes."""
    members: dict[str, bytes] = {}
    order: list[str] = []
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            for member in archive:
                extracted = archive.extractfile(member)
                order.append(member.name)
                members[member.name] = extracted.read() if extracted is not None else b""
    except (tarfile.TarError, OSError) as exc:
        return [f"export is not a readable tar stream: {exc}"]
    if not order or order[0] != "manifest.json":
        return [f"export must start with manifest.json, got {order[:1]!r}"]
    try:
        manifest = json.loads(members["manifest.json"])
    except ValueError:
        return ["export manifest.json is not valid JSON"]
    if not isinstance(manifest, dict):
        return ["export manifest.json must be an object"]
    manifest_problems = documents.validate_export_manifest(manifest)
    if manifest_problems:
        return [f"export manifest.json is invalid: {manifest_problems[0]}"]
    attempt = manifest.get("attempt")
    if not isinstance(attempt, dict) or attempt.get("attempt_id") != attempt_id:
        return [f"export manifest is not for attempt {attempt_id!r}"]
    entries = manifest.get("files")
    if not isinstance(entries, list):
        return ["export manifest files must be an array"]
    for entry in entries:
        if not isinstance(entry, dict):
            return ["export manifest entries must be objects"]
        for key in ("path", "size", "sha256"):
            if entry.get(key) is None:
                return [f"export manifest entry is missing {key!r}"]
        content = members.get(str(entry["path"]))
        if content is None:
            return [f"export manifest lists {entry['path']!r} but the tar lacks it"]
        if len(content) != entry["size"]:
            return [f"export file {entry['path']!r} is {len(content)} bytes, not {entry['size']}"]
        if hashlib.sha256(content).hexdigest() != entry["sha256"]:
            return [f"export file {entry['path']!r} does not match its manifest sha256"]
    return []


def _check_ok_result(stdout: str, exit_code: int) -> list[str]:
    """Check a read reply in producer mode: envelope valid, ok:true, object result."""
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"read answered ok:false: {stdout.strip()}"]
    if not isinstance(doc.get("result"), dict):
        return ["read result must be an object"]
    return []


def _exec(
    scenario_id: str, agentctl_argv: list[str], ctx: SuiteContext
) -> DockerResult | ScenarioOutcome:
    """Run ``agentctl`` in the container; a transport failure is already an outcome."""
    try:
        return _docker_exec(ctx.docker, ctx.container, ctx.exec_user, agentctl_argv, ctx.timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"docker exec failed: {exc}")


def _producer_problems(stdout: str, exit_code: int) -> list[str]:
    """Check a producer reply in producer mode: shape, envelope and exit code."""
    if not stdout.endswith("\n") or stdout.count("\n") != 1:
        return ["stdout must be exactly one JSON document followed by a newline"]
    try:
        doc = json.loads(stdout)
    except ValueError:
        return ["stdout is not valid JSON"]
    errors = documents.validate_envelope(doc)
    if errors:
        return errors
    if not isinstance(doc, dict):
        return ["envelope must be an object"]
    if doc.get("ok") is True:
        if exit_code != 0:
            return [f"ok:true with exit {exit_code}, expected 0"]
        return []
    code = doc["error"]["code"]
    expected = documents.error_table().get(code, {}).get("exit_code")
    if exit_code != expected:
        return [f"error {code!r} with exit {exit_code}, expected {expected}"]
    return []


def _check_identity(stdout: str, exit_code: int, ctx: SuiteContext) -> list[str]:
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"identity answered ok:false: {stdout.strip()}"]
    identity = doc.get("result")
    if not isinstance(identity, dict):
        return ["identity result must be an object"]
    problems = documents.validate_identity(identity)
    if problems:
        return problems
    mismatches = []
    if identity.get("repository") != ctx.repository:
        mismatches.append(f"repository {identity.get('repository')!r} != {ctx.repository!r}")
    if identity.get("mode") != "online":
        mismatches.append(f"mode {identity.get('mode')!r} != 'online'")
    contract = identity.get("contract")
    if not isinstance(contract, dict) or contract.get("major") != CONTRACT_MAJOR:
        mismatches.append(f"contract {contract!r} is not major {CONTRACT_MAJOR}")
    capabilities = identity.get("capabilities")
    if not isinstance(capabilities, list) or capabilities != sorted(capabilities):
        mismatches.append(f"capabilities {capabilities!r} are not sorted")
    elif capabilities != sorted(ctx.capabilities):
        mismatches.append(f"capabilities {capabilities!r} != {sorted(ctx.capabilities)!r}")
    return mismatches


def _check_status(stdout: str, exit_code: int, ctx: SuiteContext) -> list[str]:
    """Check an online ``status`` reply: envelope, snapshot and harness setup."""
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"status answered ok:false: {stdout.strip()}"]
    snapshot = doc.get("result")
    if not isinstance(snapshot, dict):
        return ["status result must be an object"]
    problems = documents.validate_status(snapshot)
    if problems:
        return problems
    mismatches = []
    identity = snapshot.get("identity")
    if not isinstance(identity, dict):
        return ["status identity must be an object"]
    if identity.get("repository") != ctx.repository:
        mismatches.append(f"repository {identity.get('repository')!r} != {ctx.repository!r}")
    if identity.get("mode") != "online":
        mismatches.append(f"mode {identity.get('mode')!r} != 'online'")
    contract = identity.get("contract")
    if not isinstance(contract, dict) or contract.get("major") != CONTRACT_MAJOR:
        mismatches.append(f"contract {contract!r} is not major {CONTRACT_MAJOR}")
    capabilities = identity.get("capabilities")
    if not isinstance(capabilities, list) or capabilities != sorted(capabilities):
        mismatches.append(f"capabilities {capabilities!r} are not sorted")
    elif capabilities != sorted(ctx.capabilities):
        mismatches.append(f"capabilities {capabilities!r} != {sorted(ctx.capabilities)!r}")
    return mismatches


def _check_offline_identity(stdout: str, exit_code: int, ctx: SuiteContext) -> list[str]:
    """Check an offline ``identity`` reply: envelope, offline mode, harness setup."""
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"identity answered ok:false: {stdout.strip()}"]
    identity = doc.get("result")
    if not isinstance(identity, dict):
        return ["identity result must be an object"]
    problems = documents.validate_identity(identity)
    if problems:
        return problems
    mismatches = []
    if identity.get("repository") != ctx.repository:
        mismatches.append(f"repository {identity.get('repository')!r} != {ctx.repository!r}")
    if identity.get("mode") != "offline":
        mismatches.append(f"mode {identity.get('mode')!r} != 'offline'")
    if identity.get("process_started_at") is not None:
        mismatches.append("process_started_at must be null offline")
    contract = identity.get("contract")
    if not isinstance(contract, dict) or contract.get("major") != CONTRACT_MAJOR:
        mismatches.append(f"contract {contract!r} is not major {CONTRACT_MAJOR}")
    capabilities = identity.get("capabilities")
    if not isinstance(capabilities, list) or capabilities != sorted(capabilities):
        mismatches.append(f"capabilities {capabilities!r} are not sorted")
    elif capabilities != sorted(ctx.capabilities):
        mismatches.append(f"capabilities {capabilities!r} != {sorted(ctx.capabilities)!r}")
    return mismatches


def _check_offline_status(stdout: str, exit_code: int, ctx: SuiteContext) -> list[str]:
    """Check an offline ``status`` reply: stopped instance, offline identity."""
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"status answered ok:false: {stdout.strip()}"]
    snapshot = doc.get("result")
    if not isinstance(snapshot, dict):
        return ["status result must be an object"]
    problems = documents.validate_status(snapshot)
    if problems:
        return problems
    mismatches = []
    identity = snapshot.get("identity")
    if not isinstance(identity, dict):
        return ["status identity must be an object"]
    if identity.get("repository") != ctx.repository:
        mismatches.append(f"repository {identity.get('repository')!r} != {ctx.repository!r}")
    if identity.get("mode") != "offline":
        mismatches.append(f"mode {identity.get('mode')!r} != 'offline'")
    if identity.get("process_started_at") is not None:
        mismatches.append("process_started_at must be null offline")
    contract = identity.get("contract")
    if not isinstance(contract, dict) or contract.get("major") != CONTRACT_MAJOR:
        mismatches.append(f"contract {contract!r} is not major {CONTRACT_MAJOR}")
    capabilities = identity.get("capabilities")
    if not isinstance(capabilities, list) or capabilities != sorted(capabilities):
        mismatches.append(f"capabilities {capabilities!r} are not sorted")
    elif capabilities != sorted(ctx.capabilities):
        mismatches.append(f"capabilities {capabilities!r} != {sorted(ctx.capabilities)!r}")
    instance = snapshot.get("instance")
    if not isinstance(instance, dict):
        return [*mismatches, "status instance must be an object"]
    if instance.get("state") != "stopped":
        mismatches.append(f"instance state {instance.get('state')!r} != 'stopped'")
    if snapshot.get("current_attempt") is not None:
        mismatches.append("offline status must carry no current_attempt")
    return mismatches


def _check_error(stdout: str, exit_code: int, code: str) -> list[str]:
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not False or not isinstance(doc.get("error"), dict):
        return [f"expected error {code!r}, got ok:true: {stdout.strip()}"]
    actual = doc["error"]["code"]
    if actual != code:
        return [f"expected error {code!r}, got {actual!r}: {stdout.strip()}"]
    if documents.contract_major_of(doc.get("contract")) != str(CONTRACT_MAJOR):
        return [f"envelope contract {doc.get('contract')!r} is not major {CONTRACT_MAJOR}"]
    expected_retryable = documents.error_table()[code]["retryable"]
    if doc["error"].get("retryable") is not expected_retryable:
        return [
            f"error {code!r} retryable {doc['error'].get('retryable')!r}, "
            f"expected {expected_retryable!r}"
        ]
    details = doc["error"].get("details")
    if details is not None and not isinstance(details, dict):
        return [f"error {code!r} details must be an object"]
    return []


def _new_request_id() -> str:
    return f"req-{secrets.token_hex(8)}"


def _check_mutation(stdout: str, exit_code: int, *, replayed: bool) -> list[str]:
    """Check a committed mutation reply: envelope, result shape and replay flag."""
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"mutation answered ok:false: {stdout.strip()}"]
    result = doc.get("result")
    if not isinstance(result, dict):
        return ["mutation result must be an object"]
    problems = documents.validate_mutation_result(result)
    if problems:
        return problems
    if result.get("replayed") is not replayed:
        return [f"replayed is {result.get('replayed')!r}, expected {replayed!r}"]
    return []


def _check_command(
    stdout: str,
    exit_code: int,
    *,
    request_id: str | None = None,
    kind: str | None = None,
) -> list[str]:
    """Check a ``command`` read reply: envelope, record shape and identity."""
    problems = _producer_problems(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc.get("ok") is not True:
        return [f"command answered ok:false: {stdout.strip()}"]
    result = doc.get("result")
    if not isinstance(result, dict):
        return ["command result must be an object"]
    problems = documents.validate_command_result(result)
    if problems:
        return problems
    record = result.get("command")
    assert isinstance(record, dict)
    if request_id is not None and record.get("request_id") != request_id:
        return [f"command request_id is {record.get('request_id')!r}, expected {request_id!r}"]
    if kind is not None and record.get("kind") != kind:
        return [f"command kind is {record.get('kind')!r}, expected {kind!r}"]
    return []


def _check_error_request(stdout: str, exit_code: int, code: str, request_id: str) -> list[str]:
    """Check an ``ok:false`` mutation reply and its echoed request ID."""
    problems = _check_error(stdout, exit_code, code)
    if problems:
        return problems
    doc = json.loads(stdout)
    if doc["error"].get("request_id") != request_id:
        return [f"error request_id is {doc['error'].get('request_id')!r}, expected {request_id!r}"]
    return []


def _intake_state(ctx: SuiteContext, scenario_id: str) -> tuple[str | None, ScenarioOutcome | None]:
    """Read the current Intake state, or a failed outcome when unreadable."""
    answered = _exec(scenario_id, ["--contract", "1", "status"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    problems = _check_status(answered.stdout, answered.exit_code, ctx)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    doc = json.loads(answered.stdout)
    return str(doc["result"]["intake"]["state"]), None


def _require_capability(
    ctx: SuiteContext, scenario_id: str, capability: str
) -> ScenarioOutcome | None:
    """Skip a scenario whose Operator Capability the producer does not advertise.

    The ``unsupported-capability`` scenario covers the unadvertised side; the
    capability's own scenario runs only where the capability is advertised.
    """
    if capability in ctx.capabilities:
        return None
    return ScenarioOutcome(scenario_id, "not_run", f"capability {capability!r} is not advertised")


def _ensure_intake(ctx: SuiteContext, scenario_id: str, want: str) -> ScenarioOutcome | None:
    """Steer Intake to ``want`` (``open`` or ``closed``) for one scenario.

    Each mutation scenario sets its own precondition through the contract
    itself, so scenarios stay independent of the order they run in.
    """
    state, outcome = _intake_state(ctx, scenario_id)
    if outcome is not None:
        return outcome
    if state == want:
        return None
    operation = "resume" if want == "open" else "stop"
    answered = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            operation,
            "--request-id",
            _new_request_id(),
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_mutation(answered.stdout, answered.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"could not steer intake {state} -> {want}: {'; '.join(problems)}",
        )
    return None


def scenario_identity(ctx: SuiteContext) -> ScenarioOutcome:
    """Online ``identity`` matches the harness setup."""
    answered = _exec("identity", ["--contract", "1", "identity"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_identity(answered.stdout, answered.exit_code, ctx)
    if problems:
        return ScenarioOutcome("identity", "failed", "; ".join(problems))
    return ScenarioOutcome("identity", "passed")


def scenario_status(ctx: SuiteContext) -> ScenarioOutcome:
    """Online ``status`` validates and matches the harness setup."""
    answered = _exec("status", ["--contract", "1", "status"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_status(answered.stdout, answered.exit_code, ctx)
    if problems:
        return ScenarioOutcome("status", "failed", "; ".join(problems))
    return ScenarioOutcome("status", "passed")


def scenario_argv_usage(ctx: SuiteContext) -> ScenarioOutcome:
    """Malformed argv answers ``usage`` with exit 2."""
    answered = _exec("argv-usage", ["--contract", "1", "stop", "--after"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error(answered.stdout, answered.exit_code, "usage")
    if problems:
        return ScenarioOutcome("argv-usage", "failed", "; ".join(problems))
    return ScenarioOutcome("argv-usage", "passed")


def scenario_contract_mismatch(ctx: SuiteContext) -> ScenarioOutcome:
    """``--contract 2`` answers ``contract_mismatch`` and executes nothing."""
    answered = _exec("contract-mismatch", ["--contract", "2", "status"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error(answered.stdout, answered.exit_code, "contract_mismatch")
    if problems:
        return ScenarioOutcome("contract-mismatch", "failed", "; ".join(problems))
    try:
        doc = json.loads(answered.stdout)
    except ValueError:
        return ScenarioOutcome("contract-mismatch", "failed", "stdout is not valid JSON")
    if doc["error"].get("details", {}).get("supported") != [CONTRACT_MAJOR]:
        return ScenarioOutcome(
            "contract-mismatch",
            "failed",
            f"details.supported is not [{CONTRACT_MAJOR}]: {answered.stdout.strip()}",
        )
    identity = _exec("contract-mismatch", ["--contract", "1", "identity"], ctx)
    if isinstance(identity, ScenarioOutcome):
        return ScenarioOutcome(
            "contract-mismatch", "failed", f"identity after the mismatch: {identity.detail}"
        )
    follow_up = _check_identity(identity.stdout, identity.exit_code, ctx)
    if follow_up:
        return ScenarioOutcome(
            "contract-mismatch", "failed", f"identity after the mismatch: {'; '.join(follow_up)}"
        )
    return ScenarioOutcome("contract-mismatch", "passed")


_CAPABILITY_PROBES: dict[str, list[str]] = {
    "stop-after": ["stop", "--after", "2"],
    "next-issue": ["next", "issue", "7"],
    "operator-handoff": ["handoff", "now"],
    "recovery-retry": ["recovery", "retry", "attempt-1"],
    "recovery-release": ["recovery", "release", "attempt-1", "--saved-at", "somewhere"],
    "errors-reset": ["errors", "reset"],
}
"""One probe argv per optional capability with a mutation.

``pool`` is a declaration without an operation, so there is nothing to
invoke for it, and ``queue`` is a read, probed by ``_READ_CAPABILITY_PROBES``.
Every probe carries a valid value: the failure must be the missing capability
(``unsupported``), never the value (``invalid_argument``).
"""

_READ_CAPABILITY_PROBES: dict[str, list[str]] = {
    "queue": ["queue", "list", "--limit", "1"],
}
"""One probe argv per optional capability with a read; a read carries no request ID."""


def _unsupported_read_checks(ctx: SuiteContext, scenario_id: str) -> ScenarioOutcome | None:
    """Every unadvertised read capability answers ``unsupported`` naming it."""
    for capability, probe in _READ_CAPABILITY_PROBES.items():
        if capability in ctx.capabilities:
            continue
        answered = _exec(scenario_id, ["--contract", "1", *probe], ctx)
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_error(answered.stdout, answered.exit_code, "unsupported")
        if problems:
            return ScenarioOutcome(scenario_id, "failed", f"{capability}: {'; '.join(problems)}")
        details = json.loads(answered.stdout)["error"].get("details")
        if not isinstance(details, dict) or details.get("capability") != capability:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"details.capability is not {capability!r}: {answered.stdout.strip()}",
            )
    return None


def scenario_unsupported_capability(ctx: SuiteContext) -> ScenarioOutcome:
    """Every unadvertised capability answers ``unsupported`` with exit 3.

    Each mutation probe commits nothing (``command`` is ``not_found``) and
    the request ID stays reusable for a supported operation; a read probe
    (``queue list``) names the missing capability.
    """
    scenario_id = "unsupported-capability"
    reads = _unsupported_read_checks(ctx, scenario_id)
    if reads is not None:
        return reads
    missing = [
        capability for capability in _CAPABILITY_PROBES if capability not in ctx.capabilities
    ]
    if not missing:
        return ScenarioOutcome(scenario_id, "passed")
    for capability in missing:
        request_id = _new_request_id()
        answered = _exec(
            scenario_id,
            [
                "--contract",
                "1",
                *_CAPABILITY_PROBES[capability],
                "--request-id",
                request_id,
                "--expect-repo",
                ctx.repository,
            ],
            ctx,
        )
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_error_request(
            answered.stdout, answered.exit_code, "unsupported", request_id
        )
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        try:
            doc = json.loads(answered.stdout)
        except ValueError:
            return ScenarioOutcome(scenario_id, "failed", "unsupported is not JSON")
        if doc["error"].get("details", {}).get("capability") != capability:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"details.capability is not {capability!r}: {answered.stdout.strip()}",
            )
        stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
        if isinstance(stored, ScenarioOutcome):
            return stored
        nothing = _check_error(stored.stdout, stored.exit_code, "not_found")
        if nothing:
            return ScenarioOutcome(
                scenario_id, "failed", f"unsupported {capability} stored {request_id}"
            )
        steer = _ensure_intake(ctx, scenario_id, "open")
        if steer is not None:
            return steer
        reuse = _exec(
            scenario_id,
            [
                "--contract",
                "1",
                "stop",
                "--request-id",
                request_id,
                "--expect-repo",
                ctx.repository,
            ],
            ctx,
        )
        if isinstance(reuse, ScenarioOutcome):
            return reuse
        problems = _check_mutation(reuse.stdout, reuse.exit_code, replayed=False)
        if problems:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"request ID of unsupported {capability} is not reusable: " + "; ".join(problems),
            )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_hold_lock(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """The ``hold-lock`` harness verb holds the engine lock for the duration."""
    duration_ms = 100
    result = _call_harness(harness_cmd, "hold-lock", {"duration_ms": duration_ms}, ctx.timeout)
    if result.status == "unsupported":
        return ScenarioOutcome(
            "hold-lock", "not_run", f"harness verb is not supported ({result.detail})"
        )
    if result.status != "ok" or result.result is None:
        return ScenarioOutcome("hold-lock", "failed", result.detail)
    held_ms = result.result.get("held_ms")
    if not isinstance(held_ms, int) or held_ms < duration_ms:
        return ScenarioOutcome("hold-lock", "failed", f"invalid held_ms: {held_ms!r}")
    return ScenarioOutcome("hold-lock", "passed")


def _measure(
    ctx: SuiteContext, scenario_id: str, agentctl_argv: list[str]
) -> tuple[float, DockerResult | ScenarioOutcome]:
    """Run ``agentctl`` in the container and measure its wall-clock seconds."""
    started = time.monotonic()
    answered = _exec(scenario_id, agentctl_argv, ctx)
    return time.monotonic() - started, answered


def scenario_status_during_lock(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    *,
    duration_ms: int = LOCK_HOLD_MS,
    budget_s: float = READ_BUDGET_S,
    settle_s: float = LOCK_SETTLE_S,
) -> ScenarioOutcome:
    """``status`` answers within 3 s with prepared state while the lock is held.

    The harness holds the engine lock for ``duration_ms``; a concurrent
    ``status`` must answer within ``budget_s`` with the last prepared state
    (the baseline sections) and section ``observed_at`` values older than a
    read taken after the hold ends.
    """
    scenario_id = "status-during-lock"
    before, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or before is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no baseline status")
    held: list[HarnessResult] = []

    def _hold() -> None:
        held.append(
            _call_harness(harness_cmd, "hold-lock", {"duration_ms": duration_ms}, ctx.timeout)
        )

    holder = threading.Thread(target=_hold, daemon=True)
    holder.start()
    time.sleep(min(settle_s, duration_ms / 1000.0 / 4))
    elapsed, answered = _measure(ctx, scenario_id, ["--contract", "1", "status"])
    still_held = holder.is_alive()
    holder.join(timeout=max(ctx.timeout, duration_ms / 1000.0 + 5.0))
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_status(answered.stdout, answered.exit_code, ctx)
    if not held:
        return ScenarioOutcome(scenario_id, "failed", "hold-lock never answered")
    if held[0].status == "unsupported":
        return ScenarioOutcome(
            scenario_id, "not_run", f"harness verb is not supported ({held[0].detail})"
        )
    if held[0].status != "ok":
        return ScenarioOutcome(scenario_id, "failed", f"harness hold-lock failed: {held[0].detail}")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if elapsed > budget_s:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"status took {elapsed:.2f}s while the engine lock was held (budget {budget_s:.2f}s)",
        )
    if not still_held:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "hold-lock finished before status answered; the lock was not held during the read",
        )
    during = json.loads(answered.stdout)["result"]
    after, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or after is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after the hold")
    for section in ("instance", "intake"):
        if during[section]["state"] != before[section]["state"]:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"status during the hold is not the last prepared state: "
                f"{section} is {during[section]['state']!r}, "
                f"was {before[section]['state']!r}",
            )
        if not during[section]["observed_at"] <= before[section]["observed_at"]:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"status during the hold re-read {section} instead of serving "
                f"prepared state: {during[section]['observed_at']!r} is newer than "
                f"the baseline {before[section]['observed_at']!r}",
            )
        if not during[section]["observed_at"] < after[section]["observed_at"]:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"status during the hold has no older {section} observed_at: "
                f"{during[section]['observed_at']!r} vs {after[section]['observed_at']!r}",
            )
    current_before = before.get("current_attempt")
    current_during = during.get("current_attempt")
    current_after = after.get("current_attempt")
    if (
        isinstance(current_before, dict)
        and isinstance(current_during, dict)
        and current_during.get("attempt_id") == current_before.get("attempt_id")
        and not current_during["observed_at"] <= current_before["observed_at"]
    ):
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "status during the hold re-read current_attempt instead of serving prepared state",
        )
    if (
        isinstance(current_during, dict)
        and isinstance(current_after, dict)
        and current_during.get("attempt_id") == current_after.get("attempt_id")
        and not current_during["observed_at"] < current_after["observed_at"]
    ):
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "status during the hold has no older current_attempt observed_at",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_budget_reads(ctx: SuiteContext, *, budget_s: float = READ_BUDGET_S) -> ScenarioOutcome:
    """``identity``, ``status`` and ``command`` each answer within 3 s."""
    scenario_id = "budget-reads"
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    setup_id = _new_request_id()
    setup = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            setup_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(setup, ScenarioOutcome):
        return setup
    problems = _check_mutation(setup.stdout, setup.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    request_id = json.loads(setup.stdout)["result"]["command"]["request_id"]
    reads = [
        ("identity", ["--contract", "1", "identity"], _check_identity),
        ("status", ["--contract", "1", "status"], _check_status),
    ]
    for operation, argv, check in reads:
        elapsed, answered = _measure(ctx, scenario_id, argv)
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = check(answered.stdout, answered.exit_code, ctx)
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        if elapsed > budget_s:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"{operation} took {elapsed:.2f}s (budget {budget_s:.2f}s)",
            )
    elapsed, stored = _measure(ctx, scenario_id, ["--contract", "1", "command", request_id])
    if isinstance(stored, ScenarioOutcome):
        return stored
    problems = _check_command(stored.stdout, stored.exit_code, request_id=request_id, kind="stop")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if elapsed > budget_s:
        return ScenarioOutcome(
            scenario_id, "failed", f"command took {elapsed:.2f}s (budget {budget_s:.2f}s)"
        )
    reopened = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            _new_request_id(),
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(reopened, ScenarioOutcome):
        return reopened
    problems = _check_mutation(reopened.stdout, reopened.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(
            scenario_id, "failed", f"could not reopen intake: {'; '.join(problems)}"
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_budget_mutations(
    ctx: SuiteContext, *, budget_s: float = MUTATION_BUDGET_S
) -> ScenarioOutcome:
    """``stop`` and ``resume`` each commit within 10 s."""
    scenario_id = "budget-mutations"
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    for operation in ("stop", "resume"):
        elapsed, answered = _measure(
            ctx,
            scenario_id,
            [
                "--contract",
                "1",
                operation,
                "--request-id",
                _new_request_id(),
                "--expect-repo",
                ctx.repository,
            ],
        )
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_mutation(answered.stdout, answered.exit_code, replayed=False)
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        if elapsed > budget_s:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"{operation} took {elapsed:.2f}s (budget {budget_s:.2f}s)",
            )
    return ScenarioOutcome(scenario_id, "passed")


def _attempt_id_for_reads(
    ctx: SuiteContext, harness_cmd: Sequence[str], scenario_id: str, issue: int
) -> tuple[str | None, ScenarioOutcome | None, bool]:
    """Find an attempt to read: current, last finished, or a fresh harness claim.

    Returns the attempt id, a not-run/failed outcome when there is nothing to
    read, and whether the caller must mark ``issue`` ineligible afterwards.
    """
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return None, outcome, False
    current = snapshot.get("current_attempt")
    if isinstance(current, dict) and isinstance(current.get("attempt_id"), str):
        return str(current["attempt_id"]), None, False
    finished = snapshot.get("last_finished")
    if isinstance(finished, dict) and isinstance(finished.get("attempt_id"), str):
        return str(finished["attempt_id"]), None, False
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return None, settled, False
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": True}
    )
    if outcome is not None:
        return None, outcome, False
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return None, outcome, False
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return None, outcome, False
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return (
            None,
            ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim"),
            False,
        )
    return str(current["attempt_id"]), None, True


def _drop_issue(
    ctx: SuiteContext, harness_cmd: Sequence[str], scenario_id: str, issue: int
) -> ScenarioOutcome | None:
    """Mark a scenario-created issue ineligible; best-effort finalization first."""
    _harness(ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"})
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": False}
    )
    return outcome


def scenario_budget_attempts(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    *,
    budget_s: float = ATTEMPTS_BUDGET_S,
) -> ScenarioOutcome:
    """``attempts list`` and ``attempts show`` each answer within 5 s."""
    scenario_id = "budget-attempts"
    issue = 107
    attempt_id, outcome, created = _attempt_id_for_reads(ctx, harness_cmd, scenario_id, issue)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to read")
    elapsed, listed = _measure(ctx, scenario_id, ["--contract", "1", "attempts", "list"])
    if isinstance(listed, ScenarioOutcome):
        result: ScenarioOutcome = listed
    else:
        problems = _check_ok_result(listed.stdout, listed.exit_code)
        if problems:
            result = ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        elif elapsed > budget_s:
            result = ScenarioOutcome(
                scenario_id,
                "failed",
                f"attempts list took {elapsed:.2f}s (budget {budget_s:.2f}s)",
            )
        else:
            elapsed, shown = _measure(
                ctx, scenario_id, ["--contract", "1", "attempts", "show", attempt_id]
            )
            if isinstance(shown, ScenarioOutcome):
                result = shown
            else:
                problems = _check_ok_result(shown.stdout, shown.exit_code)
                if problems:
                    result = ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
                elif elapsed > budget_s:
                    result = ScenarioOutcome(
                        scenario_id,
                        "failed",
                        f"attempts show took {elapsed:.2f}s (budget {budget_s:.2f}s)",
                    )
                else:
                    result = ScenarioOutcome(scenario_id, "passed")
    if created:
        cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
        if result.status == "passed" and cleanup is not None:
            return cleanup
    return result


def _check_attempts_list_result(stdout: str, exit_code: int) -> list[str]:
    """Validate an ``attempts list`` result: envelope, shape and newest-first order."""
    problems = _check_ok_result(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    result = doc.get("result")
    if not isinstance(result, dict):
        return ["attempts list result must be an object"]
    problems = documents.validate_attempts_list(result)
    if problems:
        return problems
    attempts = result.get("attempts")
    assert isinstance(attempts, list)
    started = [entry.get("started_at") for entry in attempts if isinstance(entry, dict)]
    if any(not isinstance(value, str) for value in started):
        return ["attempts list entries must carry started_at timestamps"]
    ordered = cast("list[str]", started)
    if ordered != sorted(ordered, reverse=True):
        # The active attempt is newest; allow it first even when its timestamp
        # ties the newest finished one.
        return ["attempts list must be newest first"]
    return []


def _check_attempts_show_result(stdout: str, exit_code: int, attempt_id: str) -> list[str]:
    """Validate an ``attempts show`` result for one attempt."""
    problems = _check_ok_result(stdout, exit_code)
    if problems:
        return problems
    doc = json.loads(stdout)
    result = doc.get("result")
    if not isinstance(result, dict):
        return ["attempts show result must be an object"]
    problems = documents.validate_attempts_show(result)
    if problems:
        return problems
    attempt = result.get("attempt")
    assert isinstance(attempt, dict)
    if attempt.get("attempt_id") != attempt_id:
        return [f"attempts show is for {attempt.get('attempt_id')!r}, not {attempt_id!r}"]
    manifest = result.get("manifest")
    assert isinstance(manifest, list)
    payloads = [
        entry
        for entry in manifest
        if isinstance(entry, dict) and entry.get("path") == "events.jsonl"
    ]
    if not payloads:
        return ["attempts show manifest must include events.jsonl"]
    if any(entry.get("kind") != "events" for entry in payloads):
        return ["attempts show manifest events.jsonl must have kind events"]
    return []


def _paging_checks(ctx: SuiteContext, scenario_id: str) -> ScenarioOutcome:
    """Run the ``attempts list`` paging checks; the caller handles harness cleanup."""
    listed = _exec(scenario_id, ["--contract", "1", "attempts", "list"], ctx)
    if isinstance(listed, ScenarioOutcome):
        return listed
    problems = _check_attempts_list_result(listed.stdout, listed.exit_code)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    default_doc = json.loads(listed.stdout)["result"]
    default_attempts = default_doc["attempts"]
    if len(default_attempts) > 20:
        return ScenarioOutcome(
            scenario_id, "failed", "the default attempts list page holds at most 20"
        )
    first_page = _exec(scenario_id, ["--contract", "1", "attempts", "list", "--limit", "1"], ctx)
    if isinstance(first_page, ScenarioOutcome):
        return first_page
    problems = _check_attempts_list_result(first_page.stdout, first_page.exit_code)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    first_doc = json.loads(first_page.stdout)["result"]
    if len(first_doc["attempts"]) != 1:
        return ScenarioOutcome(scenario_id, "failed", "--limit 1 must return one attempt")
    if first_doc["attempts"][0] != default_attempts[0]:
        return ScenarioOutcome(
            scenario_id, "failed", "the first page must start with the newest attempt"
        )
    cursor = first_doc.get("next_cursor")
    total = len(default_attempts)
    if total > 1:
        if not isinstance(cursor, str) or not cursor:
            return ScenarioOutcome(
                scenario_id, "failed", "a partial page must carry an opaque next_cursor"
            )
        if cursor in ("0", "1"):
            return ScenarioOutcome(
                scenario_id, "failed", "the cursor must be opaque, not a plain offset"
            )
        second_page = _exec(
            scenario_id,
            ["--contract", "1", "attempts", "list", "--limit", "1", "--before", cursor],
            ctx,
        )
        if isinstance(second_page, ScenarioOutcome):
            return second_page
        problems = _check_attempts_list_result(second_page.stdout, second_page.exit_code)
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        second_doc = json.loads(second_page.stdout)["result"]
        if not second_doc["attempts"]:
            return ScenarioOutcome(
                scenario_id, "failed", "following next_cursor must return more attempts"
            )
        if second_doc["attempts"][0] == first_doc["attempts"][0]:
            return ScenarioOutcome(
                scenario_id, "failed", "pages must not repeat the cursor boundary"
            )
    rejected = _exec(
        scenario_id,
        ["--contract", "1", "attempts", "list", "--limit", "101"],
        ctx,
    )
    if isinstance(rejected, ScenarioOutcome):
        return rejected
    problems = _check_error(rejected.stdout, rejected.exit_code, "invalid_argument")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    bad_cursor = _exec(
        scenario_id,
        ["--contract", "1", "attempts", "list", "--before", "not-a-cursor"],
        ctx,
    )
    if isinstance(bad_cursor, ScenarioOutcome):
        return bad_cursor
    problems = _check_error(bad_cursor.stdout, bad_cursor.exit_code, "invalid_argument")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return ScenarioOutcome(scenario_id, "passed")


def scenario_attempts_list_paging(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``attempts list`` pages newest first with a default of 20, max 100, opaque cursor."""
    scenario_id = "attempts-list-paging"
    issue = 109
    attempt_id, outcome, created = _attempt_id_for_reads(ctx, harness_cmd, scenario_id, issue)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to read")
    result = _paging_checks(ctx, scenario_id)
    if created:
        cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
        if result.status == "passed" and cleanup is not None:
            return cleanup
    return result


def scenario_attempts_show(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``attempts show`` returns the archive with its manifest for a known attempt."""
    scenario_id = "attempts-show"
    issue = 110
    attempt_id, outcome, created = _attempt_id_for_reads(ctx, harness_cmd, scenario_id, issue)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to read")
    answered = _exec(scenario_id, ["--contract", "1", "attempts", "show", attempt_id], ctx)
    if isinstance(answered, ScenarioOutcome):
        result: ScenarioOutcome = answered
    else:
        problems = _check_attempts_show_result(answered.stdout, answered.exit_code, attempt_id)
        if problems:
            result = ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        else:
            result = ScenarioOutcome(scenario_id, "passed")
    if created:
        cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
        if result.status == "passed" and cleanup is not None:
            return cleanup
    return result


def scenario_attempts_not_found(ctx: SuiteContext) -> ScenarioOutcome:
    """``attempts show`` of an unknown attempt answers ``not_found``."""
    scenario_id = "attempts-not-found"
    answered = _exec(scenario_id, ["--contract", "1", "attempts", "show", "no-such-attempt"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error(answered.stdout, answered.exit_code, "not_found")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return ScenarioOutcome(scenario_id, "passed")


def _export_events_payload(
    ctx: SuiteContext, scenario_id: str, attempt_id: str
) -> tuple[bytes | None, ScenarioOutcome | None]:
    """Stream one export and return its raw tar bytes."""
    try:
        proc = _popen_export(
            ctx.docker,
            ctx.container,
            ctx.exec_user,
            ["--contract", "1", "attempts", "export", attempt_id],
        )
    except OSError as exc:
        return None, ScenarioOutcome(scenario_id, "failed", f"export did not start: {exc}")
    try:
        data, _ = proc.communicate(timeout=ctx.timeout)
    except subprocess.TimeoutExpired:
        _stop_export(proc)
        return None, ScenarioOutcome(scenario_id, "failed", "export did not finish")
    if proc.returncode != 0:
        return None, ScenarioOutcome(scenario_id, "failed", f"export exited {proc.returncode}")
    return data, None


def _contract_events_checks(
    ctx: SuiteContext, scenario_id: str, attempt_id: str
) -> ScenarioOutcome:
    """Check ``recent_events`` and the exported ``events.jsonl``; caller cleans up."""
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status snapshot")
    events = snapshot.get("recent_events")
    if not isinstance(events, list):
        return ScenarioOutcome(scenario_id, "failed", "recent_events must be an array")
    for index, entry in enumerate(events):
        problems = documents.validate_contract_event(entry)
        if problems:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"recent_events[{index}] is not a Contract Event: {'; '.join(problems)}",
            )
    data, outcome = _export_events_payload(ctx, scenario_id, attempt_id)
    if outcome is not None or data is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no export stream")
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            try:
                member = archive.getmember("events.jsonl")
            except KeyError:
                return ScenarioOutcome(scenario_id, "failed", "the export lacks events.jsonl")
            extracted = archive.extractfile(member)
            payload = extracted.read() if extracted is not None else b""
    except (tarfile.TarError, OSError) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"export is not a tar: {exc}")
    for number, line in enumerate(payload.decode("utf-8").splitlines()):
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            return ScenarioOutcome(scenario_id, "failed", f"events.jsonl line {number} is not JSON")
        problems = documents.validate_contract_event(entry)
        if problems:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"events.jsonl line {number} is not a Contract Event: {'; '.join(problems)}",
            )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_contract_events(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """Every ``recent_events`` entry and every ``events.jsonl`` line is a Contract Event."""
    scenario_id = "contract-events"
    issue = 111
    attempt_id, outcome, created = _attempt_id_for_reads(ctx, harness_cmd, scenario_id, issue)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to read")
    result = _contract_events_checks(ctx, scenario_id, attempt_id)
    if created:
        cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
        if result.status == "passed" and cleanup is not None:
            return cleanup
    return result


def scenario_budget_export(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    *,
    budget_s: float = EXPORT_FIRST_BYTE_BUDGET_S,
) -> ScenarioOutcome:
    """``attempts export`` starts streaming within 5 s."""
    scenario_id = "budget-export"
    issue = 108
    attempt_id, outcome, created = _attempt_id_for_reads(ctx, harness_cmd, scenario_id, issue)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to export")
    argv = ["--contract", "1", "attempts", "export", attempt_id]
    try:
        proc = _popen_export(ctx.docker, ctx.container, ctx.exec_user, argv)
    except OSError as exc:
        result = ScenarioOutcome(scenario_id, "failed", f"export did not start: {exc}")
    else:
        first, elapsed = _read_first_byte(proc, budget_s)
        if not first:
            _stop_export(proc)
            result = ScenarioOutcome(
                scenario_id,
                "failed",
                f"export sent no bytes within {budget_s:.2f}s",
            )
        elif elapsed > budget_s:
            _stop_export(proc)
            result = ScenarioOutcome(
                scenario_id,
                "failed",
                f"export started after {elapsed:.2f}s (budget {budget_s:.2f}s)",
            )
        else:
            try:
                rest, _ = proc.communicate(timeout=ctx.timeout)
            except subprocess.TimeoutExpired:
                _stop_export(proc)
                result = ScenarioOutcome(scenario_id, "failed", "export did not finish")
            else:
                if proc.returncode != 0:
                    result = ScenarioOutcome(
                        scenario_id,
                        "failed",
                        f"export exited {proc.returncode}: {rest[:200]!r}",
                    )
                else:
                    problems = _check_export_stream(first + rest, attempt_id)
                    if problems:
                        result = ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
                    else:
                        result = ScenarioOutcome(scenario_id, "passed")
    if created:
        cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
        if result.status == "passed" and cleanup is not None:
            return cleanup
    return result


def _drain_export(
    ctx: SuiteContext, scenario_id: str, attempt_id: str, paths: Sequence[str] = ()
) -> tuple[bytes | None, ScenarioOutcome | None]:
    """Drain one ``attempts export`` tar stream, optionally narrowed by ``paths``."""
    argv = ["--contract", "1", "attempts", "export", attempt_id]
    for path in paths:
        argv += ["--path", path]
    try:
        proc = _popen_export(ctx.docker, ctx.container, ctx.exec_user, argv)
    except OSError as exc:
        return None, ScenarioOutcome(scenario_id, "failed", f"export did not start: {exc}")
    try:
        data, _ = proc.communicate(timeout=ctx.timeout)
    except subprocess.TimeoutExpired:
        _stop_export(proc)
        return None, ScenarioOutcome(scenario_id, "failed", "export did not finish")
    if proc.returncode != 0:
        return None, ScenarioOutcome(scenario_id, "failed", f"export exited {proc.returncode}")
    return data, None


def _drain_export_offline(
    ctx: SuiteContext, scenario_id: str, attempt_id: str, paths: Sequence[str] = ()
) -> tuple[bytes | None, ScenarioOutcome | None]:
    """Drain one offline ``attempts export`` tar through ``docker run``."""
    argv = ["--contract", "1", "--offline", "attempts", "export", attempt_id]
    for path in paths:
        argv += ["--path", path]
    if not ctx.image:
        return None, ScenarioOutcome(scenario_id, "failed", "no image for the offline read")
    try:
        proc = _popen_run(ctx, argv)
    except OSError as exc:
        return None, ScenarioOutcome(scenario_id, "failed", f"export did not start: {exc}")
    try:
        data, _ = proc.communicate(timeout=ctx.timeout)
    except subprocess.TimeoutExpired:
        _stop_export(proc)
        return None, ScenarioOutcome(scenario_id, "failed", "export did not finish")
    if proc.returncode != 0:
        return None, ScenarioOutcome(scenario_id, "failed", f"export exited {proc.returncode}")
    return data, None


def _read_attempts_show(
    stdout: str, exit_code: int, attempt_id: str
) -> tuple[dict[str, Any] | None, list[str]]:
    """Check an ``attempts show`` read in producer mode; return its result."""
    problems = _check_ok_result(stdout, exit_code)
    if problems:
        return None, problems
    try:
        doc = json.loads(stdout)
    except ValueError:
        return None, ["attempts show is not valid JSON"]
    result = doc.get("result")
    if not isinstance(result, dict):
        return None, ["attempts show result must be an object"]
    problems = documents.validate_attempts_show(result)
    if problems:
        return None, [f"attempts show result is invalid: {problems[0]}"]
    attempt = result.get("attempt")
    if not isinstance(attempt, dict) or attempt.get("attempt_id") != attempt_id:
        return None, [f"attempts show is not for attempt {attempt_id!r}"]
    return result, []


def scenario_sealed_after_outcome(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """Outcome recorded while finalization is still writing (spec section 14).

    The archive reports ``sealed: false`` with its outcome after the hold,
    then a ``sealed`` event follows the release and the manifest stays
    immutable across two sealed reads.
    """
    scenario_id = "sealed-after-outcome"
    issue = 113
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status snapshot")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    attempt_id = str(current["attempt_id"])
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "hold", {"point": "after-outcome", "scope": "active"}
    )
    if outcome is not None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome
    answered = _exec(scenario_id, ["--contract", "1", "attempts", "show", attempt_id], ctx)
    if isinstance(answered, ScenarioOutcome):
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return answered
    result, problems = _read_attempts_show(answered.stdout, answered.exit_code, attempt_id)
    if problems or result is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    attempt = result["attempt"]
    assert isinstance(attempt, dict)
    if attempt.get("sealed") is not False:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "archive must stay unsealed while held")
    if not isinstance(attempt.get("outcome"), dict):
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "the outcome must be recorded while held")
    data, outcome = _drain_export(ctx, scenario_id, attempt_id)
    if outcome is not None or data is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome or ScenarioOutcome(scenario_id, "failed", "no export stream")
    problems = _check_export_stream(data, attempt_id)
    if problems:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status snapshot")
    sealed_events = [
        event
        for event in snapshot.get("recent_events", [])
        if isinstance(event, dict)
        and event.get("event") == "sealed"
        and event.get("attempt_id") == attempt_id
    ]
    if not sealed_events:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "no sealed event follows the release")
    answered = _exec(scenario_id, ["--contract", "1", "attempts", "show", attempt_id], ctx)
    if isinstance(answered, ScenarioOutcome):
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return answered
    sealed_result, problems = _read_attempts_show(answered.stdout, answered.exit_code, attempt_id)
    if problems or sealed_result is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    sealed_attempt = sealed_result["attempt"]
    assert isinstance(sealed_attempt, dict)
    if sealed_attempt.get("sealed") is not True or sealed_attempt.get("sealed_at") is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "the archive must be sealed after release")
    repeat = _exec(scenario_id, ["--contract", "1", "attempts", "show", attempt_id], ctx)
    if isinstance(repeat, ScenarioOutcome):
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return repeat
    repeat_result, problems = _read_attempts_show(repeat.stdout, repeat.exit_code, attempt_id)
    if problems or repeat_result is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if repeat_result.get("manifest") != sealed_result.get("manifest"):
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "the sealed manifest must be immutable")
    first, outcome = _drain_export(ctx, scenario_id, attempt_id)
    if outcome is not None or first is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome or ScenarioOutcome(scenario_id, "failed", "no export stream")
    second, outcome = _drain_export(ctx, scenario_id, attempt_id)
    if outcome is not None or second is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome or ScenarioOutcome(scenario_id, "failed", "no export stream")
    if first != second:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "the sealed export must be byte-identical")
    cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
    if cleanup is not None:
        return cleanup
    return ScenarioOutcome(scenario_id, "passed")


def scenario_export_torn_read(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """Export of an unsealed archive while a file grows (spec section 14).

    The first export validates. The second export is paused by a
    ``during-export`` hold after its manifest is determined: the suite waits
    for the ``export-manifest-ready`` stderr line (which proves the manifest
    snapshot is taken),
    runs ``grow-archive`` while the export is paused, releases and
    expects the torn read in the same export: streamed file bytes that no
    longer match the manifest entry by size or ``sha256``. The growth lands
    after the manifest snapshot and before that file is streamed, so the
    mismatch holds even for an exporter that builds the unsealed manifest on
    demand.
    """
    scenario_id = "export-torn-read"
    issue = 114
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status snapshot")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    attempt_id = str(current["attempt_id"])
    data, outcome = _drain_export(ctx, scenario_id, attempt_id)
    if outcome is not None or data is None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome or ScenarioOutcome(scenario_id, "failed", "no export stream")
    problems = _check_export_stream(data, attempt_id)
    if problems:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    _, outcome = _harness(
        ctx,
        harness_cmd,
        scenario_id,
        "hold",
        {"point": "during-export", "scope": "active"},
    )
    if outcome is not None:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome
    try:
        proc = _popen_export(
            ctx.docker,
            ctx.container,
            ctx.exec_user,
            ["--contract", "1", "attempts", "export", attempt_id],
        )
    except OSError as exc:
        _harness(ctx, harness_cmd, scenario_id, "release", {})
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", f"export did not start: {exc}")
    ready, elapsed = _read_export_ready(proc, EXPORT_FIRST_BYTE_BUDGET_S)
    if not ready:
        _stop_export(proc)
        _harness(ctx, harness_cmd, scenario_id, "release", {})
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"export did not signal its manifest snapshot after {elapsed:.2f}s",
        )
    _, outcome = _harness(
        ctx,
        harness_cmd,
        scenario_id,
        "grow-archive",
        {"attempt_id": attempt_id, "append_bytes": 64},
    )
    if outcome is not None:
        _stop_export(proc)
        _harness(ctx, harness_cmd, scenario_id, "release", {})
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        _stop_export(proc)
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return outcome
    try:
        grown, _ = proc.communicate(timeout=ctx.timeout)
    except subprocess.TimeoutExpired:
        _stop_export(proc)
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "export did not finish")
    if proc.returncode != 0:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", f"export exited {proc.returncode}")
    problems = _check_export_stream(grown, attempt_id)
    if not problems:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "expected a torn read after the archive grew")
    # A grown file tears the read either by size or by hash: both mean the
    # streamed bytes no longer match the manifest entry of the same export.
    torn = any("sha256" in problem or "bytes, not" in problem for problem in problems)
    if not torn:
        _drop_issue(ctx, harness_cmd, scenario_id, issue)
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    cleanup = _drop_issue(ctx, harness_cmd, scenario_id, issue)
    if cleanup is not None:
        return cleanup
    return ScenarioOutcome(scenario_id, "passed")


def _snapshot_size_bytes(snapshot: dict[str, Any]) -> int:
    """Measure a snapshot the way spec section 9.1 bounds it: compact JSON."""
    return len(json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode("utf-8"))


def scenario_snapshot_bounds(ctx: SuiteContext) -> ScenarioOutcome:
    """The snapshot fits 256 KiB with oldest-first truncation and sorted order."""
    scenario_id = "snapshot-bounds"
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status snapshot")
    size = _snapshot_size_bytes(snapshot)
    if size > SNAPSHOT_MAX_BYTES:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"snapshot is {size} bytes (bound {SNAPSHOT_MAX_BYTES})",
        )
    recent_commands = snapshot.get("recent_commands")
    if not isinstance(recent_commands, list) or len(recent_commands) > 20:
        return ScenarioOutcome(scenario_id, "failed", "recent_commands holds at most 20 records")
    recent_events = snapshot.get("recent_events")
    if not isinstance(recent_events, list) or len(recent_events) > 50:
        return ScenarioOutcome(scenario_id, "failed", "recent_events holds at most 50 events")
    capabilities = snapshot["identity"].get("capabilities")
    if not isinstance(capabilities, list) or capabilities != sorted(capabilities):
        return ScenarioOutcome(
            scenario_id, "failed", f"capabilities {capabilities!r} are not sorted"
        )
    sequences = [record.get("sequence") for record in recent_commands if isinstance(record, dict)]
    if any(not isinstance(sequence, int) for sequence in sequences):
        return ScenarioOutcome(
            scenario_id, "failed", "recent_commands are not oldest-first (newest last)"
        )
    if sequences != sorted(cast("list[int]", sequences)):
        return ScenarioOutcome(
            scenario_id, "failed", "recent_commands are not oldest-first (newest last)"
        )
    stamped = [event.get("at") for event in recent_events if isinstance(event, dict)]
    if any(not isinstance(at, str) for at in stamped):
        return ScenarioOutcome(
            scenario_id, "failed", "recent_events are not oldest-first (newest last)"
        )
    if stamped != sorted(cast("list[str]", stamped)):
        return ScenarioOutcome(
            scenario_id, "failed", "recent_events are not oldest-first (newest last)"
        )
    if snapshot.get("truncated") is True and recent_events:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "a truncated snapshot must drop the oldest recent_events first",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_command_not_found(ctx: SuiteContext) -> ScenarioOutcome:
    """``command`` of an unknown request ID answers ``not_found``."""
    scenario_id = "command-not-found"
    answered = _exec(scenario_id, ["--contract", "1", "command", _new_request_id()], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error(answered.stdout, answered.exit_code, "not_found")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return ScenarioOutcome(scenario_id, "passed")


def scenario_repository_mismatch(ctx: SuiteContext) -> ScenarioOutcome:
    """A wrong ``--expect-repo`` on any mutation is rejected and stores nothing."""
    scenario_id = "repository-mismatch"
    wrong = f"{ctx.repository}-wrong"
    for operation in ("stop", "resume"):
        request_id = _new_request_id()
        answered = _exec(
            scenario_id,
            [
                "--contract",
                "1",
                operation,
                "--request-id",
                request_id,
                "--expect-repo",
                wrong,
            ],
            ctx,
        )
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_error_request(
            answered.stdout, answered.exit_code, "repository_mismatch", request_id
        )
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        try:
            doc = json.loads(answered.stdout)
        except ValueError:
            return ScenarioOutcome(scenario_id, "failed", "repository_mismatch is not JSON")
        if doc["error"].get("details", {}).get("repository") != ctx.repository:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"details.repository is not {ctx.repository!r}: {answered.stdout.strip()}",
            )
        stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
        if isinstance(stored, ScenarioOutcome):
            return stored
        nothing = _check_error(stored.stdout, stored.exit_code, "not_found")
        if nothing:
            return ScenarioOutcome(
                scenario_id, "failed", f"rejected {operation} stored {request_id}"
            )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_stop_replay(ctx: SuiteContext) -> ScenarioOutcome:
    """An identical resend replays the stored record with ``replayed: true``."""
    scenario_id = "stop-replay"
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    request_id = _new_request_id()
    argv = [
        "--contract",
        "1",
        "stop",
        "--request-id",
        request_id,
        "--expect-repo",
        ctx.repository,
    ]
    first = _exec(scenario_id, argv, ctx)
    if isinstance(first, ScenarioOutcome):
        return first
    problems = _check_mutation(first.stdout, first.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    committed = json.loads(first.stdout)["result"]["command"]
    if committed.get("kind") != "stop" or committed.get("request_id") != request_id:
        return ScenarioOutcome(
            scenario_id, "failed", f"committed record is not this stop: {first.stdout.strip()}"
        )
    second = _exec(scenario_id, argv, ctx)
    if isinstance(second, ScenarioOutcome):
        return second
    problems = _check_mutation(second.stdout, second.exit_code, replayed=True)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    replayed_record = json.loads(second.stdout)["result"]["command"]
    if replayed_record != committed:
        return ScenarioOutcome(scenario_id, "failed", "the replay changed the stored record")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_payload_mismatch(ctx: SuiteContext) -> ScenarioOutcome:
    """The same request ID with a different payload is rejected; nothing stored."""
    scenario_id = "payload-mismatch"
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    request_id = _new_request_id()
    committed = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(committed, ScenarioOutcome):
        return committed
    problems = _check_mutation(committed.stdout, committed.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    record = json.loads(committed.stdout)["result"]["command"]
    different = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(different, ScenarioOutcome):
        return different
    problems = _check_error_request(
        different.stdout, different.exit_code, "payload_mismatch", request_id
    )
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    problems = _check_command(stored.stdout, stored.exit_code, request_id=request_id, kind="stop")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if json.loads(stored.stdout)["result"]["command"] != record:
        return ScenarioOutcome(scenario_id, "failed", "the mismatched payload changed the record")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_resume(ctx: SuiteContext) -> ScenarioOutcome:
    """``resume`` reopens closed Intake; a second ``resume`` is ``rejected``."""
    scenario_id = "resume"
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    request_id = _new_request_id()
    reopened = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(reopened, ScenarioOutcome):
        return reopened
    problems = _check_mutation(reopened.stdout, reopened.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    record = json.loads(reopened.stdout)["result"]["command"]
    if record.get("kind") != "resume" or record.get("request_id") != request_id:
        return ScenarioOutcome(
            scenario_id, "failed", f"committed record is not this resume: {reopened.stdout.strip()}"
        )
    state, outcome = _intake_state(ctx, scenario_id)
    if outcome is not None:
        return outcome
    if state != "open":
        return ScenarioOutcome(scenario_id, "failed", f"intake is {state!r} after resume")
    refused_id = _new_request_id()
    refused = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            refused_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(refused, ScenarioOutcome):
        return refused
    problems = _check_error_request(refused.stdout, refused.exit_code, "rejected", refused_id)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    stored = _exec(scenario_id, ["--contract", "1", "command", refused_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    nothing = _check_error(stored.stdout, stored.exit_code, "not_found")
    if nothing:
        return ScenarioOutcome(scenario_id, "failed", f"rejected resume stored {refused_id}")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_crash_between_commit_and_reply(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """Mutation commits, the process dies before replying, the retry replays it.

    The harness arms a one-shot crash between commit and reply; the first
    mutation gets no reply. The suite restarts the instance (spec section 14:
    the consumer retries "after restart"), and the retry with the same
    request ID returns the stored record with ``replayed: true`` while the
    command store shows the single committed effect.
    """
    scenario_id = "crash-between-commit-and-reply"
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    armed = _call_harness(harness_cmd, "crash", {"point": "between-commit-and-reply"}, ctx.timeout)
    if armed.status == "unsupported":
        return ScenarioOutcome(scenario_id, "not_run", f"harness cannot crash ({armed.detail})")
    if armed.status != "ok" or armed.result is None:
        return ScenarioOutcome(scenario_id, "failed", armed.detail)
    request_id = _new_request_id()
    argv = [
        "--contract",
        "1",
        "stop",
        "--request-id",
        request_id,
        "--expect-repo",
        ctx.repository,
    ]
    first = _exec(scenario_id, argv, ctx)
    if isinstance(first, ScenarioOutcome):
        return first
    try:
        doc = json.loads(first.stdout)
    except ValueError:
        doc = None
    if isinstance(doc, dict) and doc.get("ok") is True:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected no reply to the crash, got: {first.stdout.strip()}",
        )
    restarted = _restart_after_crash(ctx, harness_cmd, scenario_id)
    if restarted is not None:
        return restarted
    second = _exec(scenario_id, argv, ctx)
    if isinstance(second, ScenarioOutcome):
        return second
    problems = _check_mutation(second.stdout, second.exit_code, replayed=True)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    committed = json.loads(second.stdout)["result"]["command"]
    if committed.get("request_id") != request_id or committed.get("kind") != "stop":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the replay is not this stop: {second.stdout.strip()}",
        )
    stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    problems = _check_command(stored.stdout, stored.exit_code, request_id=request_id, kind="stop")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if json.loads(stored.stdout)["result"]["command"] != committed:
        return ScenarioOutcome(scenario_id, "failed", "the crash committed more than one effect")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_command_found(ctx: SuiteContext) -> ScenarioOutcome:
    """``command`` of a known request ID returns the stored record."""
    scenario_id = "command-found"
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    request_id = _new_request_id()
    committed = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(committed, ScenarioOutcome):
        return committed
    problems = _check_mutation(committed.stdout, committed.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    record = json.loads(committed.stdout)["result"]["command"]
    stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    problems = _check_command(stored.stdout, stored.exit_code, request_id=request_id, kind="stop")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if json.loads(stored.stdout)["result"]["command"] != record:
        return ScenarioOutcome(scenario_id, "failed", "command read differs from the commit")
    return ScenarioOutcome(scenario_id, "passed")


def _harness(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    scenario_id: str,
    verb: str,
    params: dict[str, Any],
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Call one harness verb; an unsupported verb becomes a not-run outcome."""
    result = _call_harness(harness_cmd, verb, params, ctx.timeout)
    if result.status == "unsupported":
        return None, ScenarioOutcome(
            scenario_id, "not_run", f"harness {verb} is not supported ({result.detail})"
        )
    if result.status != "ok" or result.result is None:
        return None, ScenarioOutcome(
            scenario_id, "failed", f"harness {verb} failed: {result.detail}"
        )
    return result.result, None


def _snapshot(
    ctx: SuiteContext, scenario_id: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Read and validate one online ``status`` snapshot."""
    answered = _exec(scenario_id, list(STATUS_ARGV), ctx)
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    return _parse_snapshot(ctx, scenario_id, answered)


def _is_unreachable(answered: DockerResult) -> bool:
    """Whether a reply is a valid ``agent_unreachable`` error (the engine is down)."""
    return not _check_error(answered.stdout, answered.exit_code, "agent_unreachable")


def _parse_snapshot(
    ctx: SuiteContext, scenario_id: str, answered: DockerResult
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Validate one online ``status`` reply and return its snapshot."""
    problems = _check_status(answered.stdout, answered.exit_code, ctx)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    try:
        doc = json.loads(answered.stdout)
    except ValueError:
        return None, ScenarioOutcome(scenario_id, "failed", "status is not valid JSON")
    return doc["result"], None


def _read_command(
    ctx: SuiteContext, scenario_id: str, request_id: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Read and validate one ``command`` record."""
    answered = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    problems = _check_command(answered.stdout, answered.exit_code, request_id=request_id)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return json.loads(answered.stdout)["result"]["command"], None


def _submit(
    ctx: SuiteContext, scenario_id: str, operation: str, request_id: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Commit one ``stop`` or ``resume`` and validate the mutation reply."""
    answered = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            operation,
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    problems = _check_mutation(answered.stdout, answered.exit_code, replayed=False)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return json.loads(answered.stdout)["result"]["command"], None


def _restart_after_crash(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    scenario_id: str,
    *,
    wait_for_recovery: bool = True,
) -> ScenarioOutcome | None:
    """Start the crashed instance again and wait until it is ready (spec 2.3).

    Releases the startup hold the harness may keep after a start, so the next
    call reaches a ready engine and later scenarios inherit a live instance.
    ``_settle`` handles recovery itself, including Retained Attempts, and
    passes ``wait_for_recovery=False`` to regain control after startup.
    """
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    for _ in range(RESTART_RELEASES):
        snapshot, outcome = _snapshot(ctx, scenario_id)
        if outcome is not None or snapshot is None:
            return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
        state = snapshot["instance"]["state"]
        if state != "starting" and (state != "recovering" or not wait_for_recovery):
            return None
        _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
        if outcome is not None:
            return outcome
    return ScenarioOutcome(scenario_id, "failed", "the instance did not become ready after restart")


def _attempt_summary(
    ctx: SuiteContext, scenario_id: str, attempt_id: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Read and validate one Attempt through ``attempts show``; return its summary."""
    answered = _exec(scenario_id, ["--contract", "1", "attempts", "show", attempt_id], ctx)
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    problems = _check_attempts_show_result(answered.stdout, answered.exit_code, attempt_id)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    summary: dict[str, Any] = json.loads(answered.stdout)["result"]["attempt"]
    return summary, None


def _recovery_argv(
    ctx: SuiteContext,
    operation: str,
    attempt_id: str,
    request_id: str,
    saved_at: str | None = None,
) -> list[str]:
    """The ``recovery retry`` or ``recovery release`` argv for one Attempt."""
    argv = ["--contract", "1", "recovery", operation, attempt_id]
    if saved_at is not None:
        argv.extend(["--saved-at", saved_at])
    argv.extend(["--request-id", request_id, "--expect-repo", ctx.repository])
    return argv


def _clear_retained_attempt(ctx: SuiteContext, scenario_id: str) -> ScenarioOutcome | None:
    """Clear a Retained Attempt an earlier scenario left behind (spec 8.3, 14).

    A harness ``release`` never clears a Retained Attempt: an operator
    decides. When the instance is still ``recovering`` and its
    ``current_attempt`` needs attention, release it with ``recovery release``,
    or retry it when only ``recovery retry`` is advertised. Fails, naming the
    Retained Attempt, when neither is advertised or the Attempt stays. Returns
    None when nothing is retained.
    """
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome
    current = snapshot["current_attempt"]
    if snapshot["instance"]["state"] != "recovering" or not isinstance(current, dict):
        return None
    attempt_id = str(current["attempt_id"])
    summary, outcome = _attempt_summary(ctx, scenario_id, attempt_id)
    if outcome is not None or summary is None:
        return outcome
    if summary.get("attention_required") is not True:
        return None
    if "recovery-release" in ctx.capabilities:
        argv = _recovery_argv(ctx, "release", attempt_id, _new_request_id(), "suite-settle")
    elif "recovery-retry" in ctx.capabilities:
        argv = _recovery_argv(ctx, "retry", attempt_id, _new_request_id())
    else:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"Retained Attempt {attempt_id} from an earlier scenario blocks every Claim and"
            " neither recovery-release nor recovery-retry is advertised to clear it",
        )
    record, outcome = _submit_operation(ctx, scenario_id, argv)
    if outcome is None and record is not None and record.get("acknowledgement") == "accepted":
        record, outcome = _await_final(ctx, scenario_id, str(record["request_id"]))
    if outcome is not None or record is None:
        detail = outcome.detail if outcome is not None else "committed nothing"
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"Retained Attempt {attempt_id} from an earlier scenario was not cleared: {detail}",
        )
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome
    current = snapshot["current_attempt"]
    if isinstance(current, dict) and current.get("attempt_id") == attempt_id:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"Retained Attempt {attempt_id} from an earlier scenario is still the"
            f" current_attempt after {argv[3]}",
        )
    return None


def _settle(
    ctx: SuiteContext, harness_cmd: Sequence[str], scenario_id: str
) -> ScenarioOutcome | None:
    """Settle to intake open with no active Attempt and no holds or recovery.

    Each harness-driven scenario starts here so scenarios stay independent of
    the order they run in. An unsupported harness verb becomes not-run. When
    ``status`` answers ``agent_unreachable`` (an earlier scenario left a
    one-shot crash armed, and settling fired it), the instance is restarted
    once; an instance still unreachable after that fails the scenario. A
    Retained Attempt left by an earlier scenario survives the harness
    ``release``, so it is cleared with the recovery commands.
    """
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    restarted = False
    for _ in range(7):  # six settle passes, plus one when a restart is needed
        answered = _exec(scenario_id, list(STATUS_ARGV), ctx)
        if isinstance(answered, ScenarioOutcome):
            return answered
        if not restarted and _is_unreachable(answered):
            restarted = True
            outcome = _restart_after_crash(ctx, harness_cmd, scenario_id, wait_for_recovery=False)
            if outcome is not None:
                return outcome
            continue
        snapshot, outcome = _parse_snapshot(ctx, scenario_id, answered)
        if outcome is not None or snapshot is None:
            return outcome
        state = snapshot["instance"]["state"]
        if state == "starting":
            _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
            if outcome is not None:
                return outcome
            continue
        if state == "recovering":
            _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
            if outcome is not None:
                return outcome
            outcome = _clear_retained_attempt(ctx, scenario_id)
            if outcome is not None:
                return outcome
            continue
        if snapshot["current_attempt"] is not None:
            _, outcome = _harness(
                ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
            )
            if outcome is not None:
                return outcome
            continue
        break
    return _ensure_intake(ctx, scenario_id, "open")


def scenario_stop_before_claim_crash(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """``stop`` before the Claim boundary, then a crash: Intake stays closed."""
    scenario_id = "stop-before-claim-crash"
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 101, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "hold", {"point": "before-claim", "scope": "next"}
    )
    if outcome is not None:
        return outcome
    stop_id = _new_request_id()
    record, outcome = _submit(ctx, scenario_id, "stop", stop_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop committed nothing")
    if record.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop before the claim must complete at once, got {record.get('acknowledgement')!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "crash", {"point": "now"})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    if snapshot["instance"]["startup_check"] is None:
        return ScenarioOutcome(scenario_id, "failed", "starting must name its startup_check")
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after recovery")
    if snapshot["intake"]["state"] != "closed":
        return ScenarioOutcome(
            scenario_id, "failed", f"intake must stay closed, got {snapshot['intake']['state']!r}"
        )
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "no claim may open after the stop")
    stored, outcome = _read_command(ctx, scenario_id, stop_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop record is missing")
    if stored.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop must stay completed, got {stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 101, "eligible": False}
    )
    if outcome is not None:
        return outcome
    resume_id = _new_request_id()
    _, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None:
        return outcome
    return ScenarioOutcome(scenario_id, "passed")


def scenario_stop_after_claim_sigterm(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """``stop`` after the Claim boundary, then SIGTERM: recovery settles any remaining effects."""
    scenario_id = "stop-after-claim-sigterm"
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 102, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    if snapshot["current_attempt"] is None:
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    if snapshot["instance"]["state"] != "active":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected active with an attempt, got {snapshot['instance']['state']!r}",
        )
    attempt_id = str(snapshot["current_attempt"]["attempt_id"])
    stop_id = _new_request_id()
    record, outcome = _submit(ctx, scenario_id, "stop", stop_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop committed nothing")
    if record.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop after the claim must be accepted, got {record.get('acknowledgement')!r}",
        )
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status while draining")
    if snapshot["instance"]["state"] != "draining":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected draining after the stop, got {snapshot['instance']['state']!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "terminate", {})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after startup")
    state = snapshot["instance"]["state"]
    if state == "recovering":
        deadline = time.monotonic() + ctx.timeout
        while True:
            _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
            if outcome is not None:
                return outcome
            snapshot, outcome = _snapshot(ctx, scenario_id)
            if outcome is not None or snapshot is None:
                return outcome or ScenarioOutcome(
                    scenario_id, "failed", "no status while recovery settles"
                )
            state = snapshot["instance"]["state"]
            if state != "recovering":
                break
            if time.monotonic() >= deadline:
                return ScenarioOutcome(
                    scenario_id,
                    "failed",
                    f"recovery did not settle within {ctx.timeout:g}s;"
                    f" last seen 'recovering' for attempt {attempt_id}",
                )
            time.sleep(POLL_INTERVAL_S)
    elif state != "paused":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "expected paused when the SIGTERM finalized the attempt"
            f" or recovering when effects remain, got {state!r}",
        )
    if snapshot["instance"]["state"] != "paused":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected paused once the attempt finishes, got {snapshot['instance']['state']!r}",
        )
    if snapshot["intake"]["state"] != "closed":
        return ScenarioOutcome(
            scenario_id, "failed", f"intake must stay closed, got {snapshot['intake']['state']!r}"
        )
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "the interrupted attempt must finish")
    finished = snapshot["last_finished"]
    if not isinstance(finished, dict) or finished.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", f"attempt {attempt_id} must reach its final lifecycle state"
        )
    stored, outcome = _read_command(ctx, scenario_id, stop_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop record is missing")
    if stored.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop must complete when the attempt finishes, got {stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 102, "eligible": False}
    )
    if outcome is not None:
        return outcome
    resume_id = _new_request_id()
    _, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None:
        return outcome
    return ScenarioOutcome(scenario_id, "passed")


def scenario_stop_during_starting(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``stop`` during ``starting``: the first Claim never opens."""
    scenario_id = "stop-during-starting"
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    before, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or before is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status before restart")
    last_before = before["last_finished"]
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    # The issue becomes eligible only once the instance is starting, so a
    # running engine cannot open a Claim before the restart.
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 103, "eligible": True}
    )
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status while starting")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    stop_id = _new_request_id()
    record, outcome = _submit(ctx, scenario_id, "stop", stop_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop committed nothing")
    if record.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop with no active attempt must complete, got {record.get('acknowledgement')!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after startup")
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "the first claim must never open")
    if snapshot["intake"]["state"] != "closed":
        return ScenarioOutcome(scenario_id, "failed", "intake must stay closed after the stop")
    if snapshot["last_finished"] != last_before:
        return ScenarioOutcome(scenario_id, "failed", "no attempt may finish without a claim")
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 103, "eligible": False}
    )
    if outcome is not None:
        return outcome
    resume_id = _new_request_id()
    _, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None:
        return outcome
    return ScenarioOutcome(scenario_id, "passed")


def scenario_resume_supersedes_stop(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """``resume`` while a stop is ``accepted``: the stop is ``superseded``."""
    scenario_id = "resume-supersedes-stop"
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 104, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    if snapshot["current_attempt"] is None:
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    # Ineligible again at once, so finishing this Attempt opens no next Claim.
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 104, "eligible": False}
    )
    if outcome is not None:
        return outcome
    stop_id = _new_request_id()
    record, outcome = _submit(ctx, scenario_id, "stop", stop_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop committed nothing")
    if record.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop with an active attempt must be accepted, got {record.get('acknowledgement')!r}",
        )
    resume_id = _new_request_id()
    reopened, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None or reopened is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "resume committed nothing")
    if reopened.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"resume must complete, got {reopened.get('acknowledgement')!r}",
        )
    stored, outcome = _read_command(ctx, scenario_id, stop_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop record is missing")
    if stored.get("acknowledgement") != "superseded":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the accepted stop must be superseded, got {stored.get('acknowledgement')!r}",
        )
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after resume")
    if snapshot["intake"]["state"] != "open":
        return ScenarioOutcome(scenario_id, "failed", "intake must stay open after resume")
    if snapshot["instance"]["state"] != "active":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected active after resume, got {snapshot['instance']['state']!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after finishing")
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "the attempt must finish")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_stop_after_invalid(ctx: SuiteContext) -> ScenarioOutcome:
    """``stop --after 0`` is ``invalid_argument``; nothing stored, ID reusable."""
    scenario_id = "stop-after-invalid"
    gated = _require_capability(ctx, scenario_id, "stop-after")
    if gated is not None:
        return gated
    steer = _ensure_intake(ctx, scenario_id, "open")
    if steer is not None:
        return steer
    request_id = _new_request_id()
    answered = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "stop",
            "--after",
            "0",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error_request(
        answered.stdout, answered.exit_code, "invalid_argument", request_id
    )
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    nothing = _check_error(stored.stdout, stored.exit_code, "not_found")
    if nothing:
        return ScenarioOutcome(scenario_id, "failed", f"invalid --after stored {request_id}")
    reuse = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(reuse, ScenarioOutcome):
        return reuse
    problems = _check_mutation(reuse.stdout, reuse.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "the request ID of an invalid --after is not reusable: " + "; ".join(problems),
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_stop_after_restart(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``stop --after N`` in progress, restart: the counter survives and continues."""
    scenario_id = "stop-after-restart"
    gated = _require_capability(ctx, scenario_id, "stop-after")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 111, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    if snapshot["current_attempt"] is None:
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    plan_id = _new_request_id()
    planned = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "stop",
            "--after",
            "2",
            "--request-id",
            plan_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(planned, ScenarioOutcome):
        return planned
    problems = _check_mutation(planned.stdout, planned.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    record = json.loads(planned.stdout)["result"]["command"]
    if record.get("kind") != "stop_after" or record.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop --after with an active attempt must be accepted, got: {planned.stdout.strip()}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 111, "eligible": False}
    )
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after finalizing")
    plan = snapshot["intake"]["stop_plan"]
    if not isinstance(plan, dict) or plan.get("remaining") != 1 or plan.get("counted") != 1:
        return ScenarioOutcome(
            scenario_id, "failed", f"the plan must count one of two, got {plan!r}"
        )
    if snapshot["intake"]["state"] != "open":
        return ScenarioOutcome(
            scenario_id, "failed", "intake must stay open until the plan completes"
        )
    stored, outcome = _read_command(ctx, scenario_id, plan_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop plan record is missing")
    if stored.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the plan must stay accepted, got {stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after startup")
    plan = snapshot["intake"]["stop_plan"]
    if not isinstance(plan, dict) or plan.get("remaining") != 1 or plan.get("counted") != 1:
        return ScenarioOutcome(
            scenario_id, "failed", f"the counter must survive the restart, got {plan!r}"
        )
    stored, outcome = _read_command(ctx, scenario_id, plan_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop plan record is missing")
    if stored.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the plan must stay accepted across the restart, got "
            f"{stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 112, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the next claim")
    if snapshot["current_attempt"] is None:
        return ScenarioOutcome(scenario_id, "failed", "a second eligible issue must open a claim")
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after the plan")
    if snapshot["intake"]["stop_plan"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "the completed plan must clear from intake")
    if snapshot["intake"]["state"] != "closed":
        return ScenarioOutcome(scenario_id, "failed", "intake must close when the plan completes")
    stored, outcome = _read_command(ctx, scenario_id, plan_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop plan record is missing")
    if stored.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the plan must complete, got {stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 112, "eligible": False}
    )
    if outcome is not None:
        return outcome
    resume_id = _new_request_id()
    _, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None:
        return outcome
    return ScenarioOutcome(scenario_id, "passed")


def scenario_next_issue_restart(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``next issue N`` committed, restart before Claim: priority survives and applies."""
    scenario_id = "next-issue-restart"
    gated = _require_capability(ctx, scenario_id, "next-issue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "hold", {"point": "before-claim", "scope": "next"}
    )
    if outcome is not None:
        return outcome
    for issue in (121, 122):
        _, outcome = _harness(
            ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": True}
        )
        if outcome is not None:
            return outcome
    priority_id = _new_request_id()
    prioritized = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "next",
            "issue",
            "122",
            "--request-id",
            priority_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(prioritized, ScenarioOutcome):
        return prioritized
    problems = _check_mutation(prioritized.stdout, prioritized.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    record = json.loads(prioritized.stdout)["result"]["command"]
    if record.get("kind") != "next_issue" or record.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"next issue must be accepted while held, got: {prioritized.stdout.strip()}",
        )
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status while held")
    priority = snapshot["intake"]["priority"]
    if (
        not isinstance(priority, dict)
        or priority.get("request_id") != priority_id
        or priority.get("issue") != 122
    ):
        return ScenarioOutcome(
            scenario_id, "failed", f"the priority must wait while held, got {priority!r}"
        )
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "no claim may open while held")
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after startup")
    current = snapshot["current_attempt"]
    if not isinstance(current, dict) or current.get("issue", {}).get("number") != 122:
        return ScenarioOutcome(
            scenario_id, "failed", "the priority must still apply after the restart"
        )
    if snapshot["intake"]["priority"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "a consumed priority must clear from intake")
    stored, outcome = _read_command(ctx, scenario_id, priority_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "priority record is missing")
    if stored.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the applied priority must complete, got {stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None:
        return outcome
    for issue in (121, 122):
        _, outcome = _harness(
            ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": False}
        )
        if outcome is not None:
            return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "hold", {"point": "before-claim", "scope": "next"}
    )
    if outcome is not None:
        return outcome
    for issue in (123, 124):
        _, outcome = _harness(
            ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": True}
        )
        if outcome is not None:
            return outcome
    stale_id = _new_request_id()
    stale = _exec(
        scenario_id,
        [
            "--contract",
            "1",
            "next",
            "issue",
            "124",
            "--request-id",
            stale_id,
            "--expect-repo",
            ctx.repository,
        ],
        ctx,
    )
    if isinstance(stale, ScenarioOutcome):
        return stale
    problems = _check_mutation(stale.stdout, stale.exit_code, replayed=False)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 124, "eligible": False}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    current = snapshot["current_attempt"]
    if not isinstance(current, dict) or current.get("issue", {}).get("number") != 123:
        return ScenarioOutcome(
            scenario_id, "failed", "normal selection must proceed past an ineligible priority"
        )
    stored, outcome = _read_command(ctx, scenario_id, stale_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "priority record is missing")
    if stored.get("acknowledgement") != "not_fulfilled":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"an ineligible priority must be not_fulfilled, got {stored.get('acknowledgement')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None:
        return outcome
    for issue in (123, 124):
        _, outcome = _harness(
            ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": False}
        )
        if outcome is not None:
            return outcome
    return ScenarioOutcome(scenario_id, "passed")


def scenario_halt_records_last_halt(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """Halt: a ``halted`` event is recorded and the next start reports it."""
    scenario_id = "halt-records-last-halt"
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 105, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "halt", {"reason": "stub-halt-test"})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    halt = snapshot["instance"]["last_halt"]
    if not isinstance(halt, dict) or halt.get("reason") != "stub-halt-test":
        return ScenarioOutcome(
            scenario_id, "failed", f"the next start must report last_halt, got {halt!r}"
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after startup")
    halt = snapshot["instance"]["last_halt"]
    if not isinstance(halt, dict) or halt.get("reason") != "stub-halt-test":
        return ScenarioOutcome(scenario_id, "failed", "last_halt must survive startup")
    halted = [
        event
        for event in snapshot["recent_events"]
        if isinstance(event, dict) and event.get("event") == "halted"
    ]
    if not halted or halted[-1].get("reason") != "stub-halt-test":
        return ScenarioOutcome(scenario_id, "failed", "a halted event must be recorded")
    if ctx.image:
        _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
        if outcome is not None:
            return outcome
        answered = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "status"])
        if isinstance(answered, ScenarioOutcome):
            _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
            if restart_outcome is not None:
                return restart_outcome
            return answered
        problems = _check_offline_status(answered.stdout, answered.exit_code, ctx)
        if problems:
            _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
            if restart_outcome is not None:
                return restart_outcome
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        try:
            offline_snapshot = json.loads(answered.stdout)["result"]
        except ValueError:
            _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
            if restart_outcome is not None:
                return restart_outcome
            return ScenarioOutcome(scenario_id, "failed", "offline status is not valid JSON")
        offline_halt = offline_snapshot["instance"]["last_halt"]
        if not isinstance(offline_halt, dict) or offline_halt.get("reason") != "stub-halt-test":
            _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
            if restart_outcome is not None:
                return restart_outcome
            return ScenarioOutcome(
                scenario_id, "failed", f"offline read must report last_halt, got {offline_halt!r}"
            )
        _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if outcome is not None:
            return outcome
        _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
        if outcome is not None:
            return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 105, "eligible": False}
    )
    if outcome is not None:
        return outcome
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    return ScenarioOutcome(scenario_id, "passed")


def _exec_offline(
    ctx: SuiteContext, scenario_id: str, agentctl_argv: list[str]
) -> DockerResult | ScenarioOutcome:
    """Run one Offline Read through ``docker run``; transport failure is an outcome.

    Binary stdout (a tar where one JSON document was due) is a failure too.
    """
    if not ctx.image:
        return ScenarioOutcome(scenario_id, "failed", "no image for the offline read")
    try:
        return _docker_run(ctx, agentctl_argv)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"docker run failed: {exc}")
    except UnicodeDecodeError:
        return ScenarioOutcome(
            scenario_id, "failed", f"{' '.join(agentctl_argv)} wrote binary stdout"
        )


def _offline_unsupported_checks(
    ctx: SuiteContext, scenario_id: str
) -> tuple[ScenarioOutcome | None, list[str]]:
    """Check every mutation answers ``unsupported`` offline; return their IDs.

    Storage is checked after the restart (``docker exec`` cannot reach a
    stopped container), so the caller verifies each returned request ID is
    still ``not_found`` online.
    """
    mutations: list[list[str]] = [
        ["stop"],
        ["resume"],
        ["stop", "--after", "2"],
        ["next", "issue", "7"],
        ["handoff", "now"],
        ["recovery", "retry", "attempt-1"],
        ["recovery", "release", "attempt-1", "--saved-at", "somewhere"],
        ["errors", "reset"],
    ]
    request_ids: list[str] = []
    for operation in mutations:
        request_id = _new_request_id()
        argv = ["--contract", "1", "--offline", *operation]
        argv += ["--request-id", request_id, "--expect-repo", ctx.repository]
        answered = _exec_offline(ctx, scenario_id, argv)
        if isinstance(answered, ScenarioOutcome):
            return answered, []
        problems = _check_error(answered.stdout, answered.exit_code, "unsupported")
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems)), []
        try:
            doc = json.loads(answered.stdout)
        except ValueError:
            return ScenarioOutcome(scenario_id, "failed", "unsupported is not JSON"), []
        details = doc.get("error", {}).get("details")
        if details != {"mode": "offline"}:
            return (
                ScenarioOutcome(
                    scenario_id,
                    "failed",
                    f"offline details must be mode offline, got {details!r}",
                ),
                [],
            )
        if doc.get("error", {}).get("request_id") != request_id:
            return (
                ScenarioOutcome(
                    scenario_id, "failed", "offline unsupported must echo the request ID"
                ),
                [],
            )
        request_ids.append(request_id)
    return None, request_ids


def scenario_offline_reads(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """Offline Read of a stopped instance serves every read and refuses mutations.

    The container is stopped, then every read of section 6 (``identity``,
    ``status``, ``command``, ``attempts list|show|export``) is served offline
    from the volume with ``instance.state`` stopped; mutations offline answer
    ``unsupported`` and store nothing. Restart recovers the interrupted
    Attempt and completes the stop before ``resume`` reopens Intake.
    """
    scenario_id = "offline-reads"
    if not ctx.image:
        return ScenarioOutcome(scenario_id, "not_run", "harness setup did not report an image")
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 115, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    attempt_id = str(current["attempt_id"])
    stop_id = _new_request_id()
    record, outcome = _submit(ctx, scenario_id, "stop", stop_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop committed nothing")
    if record.get("acknowledgement") != "accepted":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"stop with an active attempt must be accepted, got {record.get('acknowledgement')!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    # Every read offline, from the stopped volume.
    answered = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "identity"])
    if isinstance(answered, ScenarioOutcome):
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return answered
    problems = _check_offline_identity(answered.stdout, answered.exit_code, ctx)
    if problems:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    answered = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "status"])
    if isinstance(answered, ScenarioOutcome):
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return answered
    problems = _check_offline_status(answered.stdout, answered.exit_code, ctx)
    if problems:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    answered = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "command", stop_id])
    if isinstance(answered, ScenarioOutcome):
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return answered
    problems = _check_command(answered.stdout, answered.exit_code, request_id=stop_id, kind="stop")
    if problems:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    listed = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "attempts", "list"])
    if isinstance(listed, ScenarioOutcome):
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return listed
    problems = _check_attempts_list_result(listed.stdout, listed.exit_code)
    if problems:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    shown = _exec_offline(
        ctx, scenario_id, ["--contract", "1", "--offline", "attempts", "show", attempt_id]
    )
    if isinstance(shown, ScenarioOutcome):
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return shown
    problems = _check_attempts_show_result(shown.stdout, shown.exit_code, attempt_id)
    if problems:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    data, outcome = _drain_export_offline(ctx, scenario_id, attempt_id)
    if outcome is not None or data is None:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return outcome or ScenarioOutcome(scenario_id, "failed", "no export stream")
    problems = _check_export_stream(data, attempt_id)
    if problems:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    unsupported, offline_ids = _offline_unsupported_checks(ctx, scenario_id)
    if unsupported is not None:
        _, restart_outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
        if restart_outcome is not None:
            return restart_outcome
        return unsupported
    outcome = _restart_after_crash(ctx, harness_cmd, scenario_id)
    if outcome is not None:
        return outcome
    for offline_id in offline_ids:
        stored_check = _exec(scenario_id, ["--contract", "1", "command", offline_id], ctx)
        if isinstance(stored_check, ScenarioOutcome):
            return stored_check
        nothing = _check_error(stored_check.stdout, stored_check.exit_code, "not_found")
        if nothing:
            return ScenarioOutcome(scenario_id, "failed", f"offline mutation stored {offline_id}")
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after recovery")
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "the interrupted attempt must finish")
    if snapshot["intake"]["state"] != "closed":
        return ScenarioOutcome(scenario_id, "failed", "intake must stay closed after recovery")
    summary, outcome = _attempt_summary(ctx, scenario_id, attempt_id)
    if outcome is not None or summary is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "the recovered attempt is missing")
    if summary.get("finished_at") is None or summary.get("outcome") is None:
        return ScenarioOutcome(
            scenario_id, "failed", "the recovered attempt must be finalized with a recorded outcome"
        )
    stored, outcome = _read_command(ctx, scenario_id, stop_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "stop record is missing")
    if stored.get("acknowledgement") != "completed":
        return ScenarioOutcome(scenario_id, "failed", "stop must complete after recovery")
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 115, "eligible": False}
    )
    if outcome is not None:
        return outcome
    resume_id = _new_request_id()
    record, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "resume committed nothing")
    if record.get("acknowledgement") == "accepted":
        record, outcome = _await_final(ctx, scenario_id, resume_id)
        if outcome is not None or record is None:
            return outcome or ScenarioOutcome(scenario_id, "failed", "resume record is missing")
    if record.get("acknowledgement") != "completed":
        return ScenarioOutcome(scenario_id, "failed", "resume must complete after recovery")
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after resume")
    if snapshot["intake"]["state"] != "open":
        return ScenarioOutcome(scenario_id, "failed", "resume must reopen intake after recovery")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_offline_while_running(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    *,
    duration_ms: int = 5000,
    settle_s: float = 1.0,
) -> ScenarioOutcome:
    """Offline Read while the container runs is refused with ``instance_running``.

    The harness holds the engine lock while an offline ``identity`` (and
    ``status``) read is attempted; the producer must answer ``rejected`` with
    ``details.reason`` ``instance_running`` instead of serving the volume.
    """
    scenario_id = "offline-while-running"
    if not ctx.image:
        return ScenarioOutcome(scenario_id, "not_run", "harness setup did not report an image")
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    held: list[HarnessResult] = []

    def _hold() -> None:
        held.append(
            _call_harness(harness_cmd, "hold-lock", {"duration_ms": duration_ms}, ctx.timeout)
        )

    holder = threading.Thread(target=_hold, daemon=True)
    holder.start()
    time.sleep(min(settle_s, duration_ms / 1000.0 / 4))
    refused = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "identity"])
    still_held = holder.is_alive()
    holder.join(timeout=max(ctx.timeout, duration_ms / 1000.0 + 5.0))
    if isinstance(refused, ScenarioOutcome):
        return refused
    if not held:
        return ScenarioOutcome(scenario_id, "failed", "hold-lock never answered")
    if held[0].status == "unsupported":
        return ScenarioOutcome(
            scenario_id, "not_run", f"harness verb is not supported ({held[0].detail})"
        )
    if held[0].status != "ok":
        return ScenarioOutcome(scenario_id, "failed", f"harness hold-lock failed: {held[0].detail}")
    problems = _check_error(refused.stdout, refused.exit_code, "rejected")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    try:
        doc = json.loads(refused.stdout)
    except ValueError:
        return ScenarioOutcome(scenario_id, "failed", "rejected is not JSON")
    if doc.get("error", {}).get("details", {}).get("reason") != "instance_running":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"details.reason must be instance_running: {refused.stdout.strip()}",
        )
    if not still_held:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "hold-lock finished before the offline read; the lock was not held during the read",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_publication_pending_recovery(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """A pending publication recovers before new Claims; the verdict sticks."""
    scenario_id = "publication-pending-recovery"
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 106, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    if snapshot["current_attempt"] is None:
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    attempt_id = str(snapshot["current_attempt"]["attempt_id"])
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "defer-publication", {})
    if outcome is not None:
        return outcome
    finished, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None or finished is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "finish-attempt recorded nothing")
    if finished.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "finish-attempt must finish the active attempt"
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status while recovering")
    if snapshot["instance"]["state"] != "recovering":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected recovering until recovery finishes, got {snapshot['instance']['state']!r}",
        )
    current = snapshot["current_attempt"]
    if not isinstance(current, dict) or current.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "recovery must finish the pending attempt before new claims"
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after recovery")
    finished_doc = snapshot["last_finished"]
    if not isinstance(finished_doc, dict) or finished_doc.get("attempt_id") != attempt_id:
        return ScenarioOutcome(scenario_id, "failed", "recovery must finalize the attempt")
    outcome_doc = finished_doc.get("outcome")
    if not isinstance(outcome_doc, dict) or outcome_doc.get("native") != "complete":
        return ScenarioOutcome(
            scenario_id, "failed", f"no command may change the recorded verdict: {outcome_doc!r}"
        )
    stop_id = _new_request_id()
    _, outcome = _submit(ctx, scenario_id, "stop", stop_id)
    if outcome is not None:
        return outcome
    resume_id = _new_request_id()
    _, outcome = _submit(ctx, scenario_id, "resume", resume_id)
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after commands")
    finished_doc = snapshot["last_finished"]
    if not isinstance(finished_doc, dict):
        return ScenarioOutcome(scenario_id, "failed", "the finished attempt is missing")
    outcome_doc = finished_doc.get("outcome")
    if not isinstance(outcome_doc, dict) or outcome_doc.get("native") != "complete":
        return ScenarioOutcome(scenario_id, "failed", "commands must not change a recorded verdict")
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 106, "eligible": False}
    )
    if outcome is not None:
        return outcome
    return ScenarioOutcome(scenario_id, "passed")


def _submit_operation(
    ctx: SuiteContext, scenario_id: str, argv: list[str]
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Commit one arbitrary mutation and validate the mutation reply."""
    answered = _exec(scenario_id, argv, ctx)
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    problems = _check_mutation(answered.stdout, answered.exit_code, replayed=False)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return json.loads(answered.stdout)["result"]["command"], None


def _expect_rejection(
    ctx: SuiteContext, scenario_id: str, argv: list[str], code: str, request_id: str
) -> ScenarioOutcome | None:
    """Submit a mutation that must fail with ``code`` and store nothing."""
    answered = _exec(scenario_id, argv, ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error_request(answered.stdout, answered.exit_code, code, request_id)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    nothing = _check_error(stored.stdout, stored.exit_code, "not_found")
    if nothing:
        return ScenarioOutcome(scenario_id, "failed", f"rejected call stored {request_id}")
    return None


def _handoff_argv(ctx: SuiteContext, request_id: str) -> list[str]:
    """The ``handoff now`` argv for one request ID against the instance under test."""
    return [
        "--contract",
        "1",
        "handoff",
        "now",
        "--request-id",
        request_id,
        "--expect-repo",
        ctx.repository,
    ]


def _check_handoff_record(
    scenario_id: str, record: dict[str, Any], label: str, allowed: tuple[str, ...]
) -> ScenarioOutcome | None:
    """A ``handoff`` record with empty arguments and an allowed acknowledgement."""
    if record.get("kind") != "handoff":
        return ScenarioOutcome(
            scenario_id, "failed", f"{label} kind must be handoff, got {record.get('kind')!r}"
        )
    if record.get("arguments") != {}:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"{label} arguments must be empty, got {record.get('arguments')!r}",
        )
    acknowledgement = record.get("acknowledgement")
    if acknowledgement not in allowed:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"{label} must be {' or '.join(allowed)}, got {acknowledgement!r}",
        )
    return None


def _await_final(
    ctx: SuiteContext, scenario_id: str, request_id: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Poll ``command`` until the record leaves ``accepted`` (spec 8.1), bounded.

    A mutation's reply means committed, not done: the final acknowledgement is
    read from the stored record. Times out after the suite's ``--timeout``,
    naming the last acknowledgement seen.
    """
    deadline = time.monotonic() + ctx.timeout
    while True:
        record, outcome = _read_command(ctx, scenario_id, request_id)
        if outcome is not None or record is None:
            return None, outcome or ScenarioOutcome(scenario_id, "failed", "the record is missing")
        acknowledgement = record.get("acknowledgement")
        if acknowledgement != "accepted":
            return record, None
        if time.monotonic() >= deadline:
            return None, ScenarioOutcome(
                scenario_id,
                "failed",
                f"{request_id} reached no final acknowledgement within {ctx.timeout:g}s;"
                f" last seen {acknowledgement!r}",
            )
        time.sleep(POLL_INTERVAL_S)


def _await_unreachable(ctx: SuiteContext, scenario_id: str) -> ScenarioOutcome | None:
    """Poll ``status`` until it answers ``agent_unreachable``, bounded by ``--timeout``.

    Proves an armed crash fired. Every reply before that must still be a valid
    snapshot.
    """
    deadline = time.monotonic() + ctx.timeout
    while True:
        answered = _exec(scenario_id, list(STATUS_ARGV), ctx)
        if isinstance(answered, ScenarioOutcome):
            return answered
        if _is_unreachable(answered):
            return None
        _, outcome = _parse_snapshot(ctx, scenario_id, answered)
        if outcome is not None:
            return outcome
        if time.monotonic() >= deadline:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"the armed crash did not fire: status still answers after {ctx.timeout:g}s",
            )
        time.sleep(POLL_INTERVAL_S)


def scenario_handoff(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``handoff now`` completes the active Attempt and seals it as handoff.

    The reply commits the handoff (``accepted`` or already ``completed``); the
    suite then polls ``command`` until the final acknowledgement, which must be
    ``completed``.
    """
    scenario_id = "handoff"
    gated = _require_capability(ctx, scenario_id, "operator-handoff")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    idle_id = _new_request_id()
    idle = _expect_rejection(
        ctx,
        scenario_id,
        [
            "--contract",
            "1",
            "handoff",
            "now",
            "--request-id",
            idle_id,
            "--expect-repo",
            ctx.repository,
        ],
        "rejected",
        idle_id,
    )
    if idle is not None:
        return idle
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 201, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    attempt_id = str(current["attempt_id"])
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 201, "eligible": False}
    )
    if outcome is not None:
        return outcome
    request_id = _new_request_id()
    reply, outcome = _submit_operation(ctx, scenario_id, _handoff_argv(ctx, request_id))
    if outcome is not None or reply is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "handoff committed nothing")
    wrong = _check_handoff_record(
        scenario_id, reply, "the handoff reply", ("accepted", "completed")
    )
    if wrong is not None:
        return wrong
    record, outcome = _await_final(ctx, scenario_id, request_id)
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "handoff record is missing")
    wrong = _check_handoff_record(scenario_id, record, "the final handoff", ("completed",))
    if wrong is not None:
        return wrong
    replayed = _exec(scenario_id, _handoff_argv(ctx, request_id), ctx)
    if isinstance(replayed, ScenarioOutcome):
        return replayed
    problems = _check_mutation(replayed.stdout, replayed.exit_code, replayed=True)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if json.loads(replayed.stdout)["result"]["command"] != record:
        return ScenarioOutcome(scenario_id, "failed", "the replay is not the stored record")
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after handoff")
    if snapshot["current_attempt"] is not None:
        return ScenarioOutcome(scenario_id, "failed", "the handoff must clear the active attempt")
    finished = snapshot["last_finished"]
    if not isinstance(finished, dict) or finished.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", f"attempt {attempt_id} must reach its final lifecycle state"
        )
    outcome_doc = finished.get("outcome")
    if not isinstance(outcome_doc, dict) or outcome_doc.get("native") != "handoff":
        return ScenarioOutcome(
            scenario_id, "failed", f"the handoff verdict must be handoff: {outcome_doc!r}"
        )
    if finished.get("sealed") is not True:
        return ScenarioOutcome(scenario_id, "failed", "the handoff must seal its attempt")
    stored, outcome = _read_command(ctx, scenario_id, request_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "handoff record is missing")
    if stored.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"handoff must stay completed, got {stored.get('acknowledgement')!r}",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_handoff_crash(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``handoff now`` in progress, crash: ``not_fulfilled``, partial work retained.

    The reply is the commit (``accepted`` or ``not_fulfilled``) or, when the
    engine dies before replying, an ambiguous ``agent_unreachable``. The suite
    waits for ``status`` to answer ``agent_unreachable``, restarts the
    instance, and checks that the record is never ``completed`` and ends
    ``not_fulfilled`` once recovery finalizes the interrupted Attempt.
    """
    scenario_id = "handoff-crash"
    gated = _require_capability(ctx, scenario_id, "operator-handoff")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 202, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    attempt_id = str(current["attempt_id"])
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "crash", {"point": "during-finalization"})
    if outcome is not None:
        return outcome
    request_id = _new_request_id()
    answered = _exec(scenario_id, _handoff_argv(ctx, request_id), ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    # An agent_unreachable reply is ambiguous (spec 8.4): the request ID is
    # resolved below with ``command``. Anything else must be the commit.
    if not _is_unreachable(answered):
        problems = _check_mutation(answered.stdout, answered.exit_code, replayed=False)
        if problems:
            return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        wrong = _check_handoff_record(
            scenario_id,
            json.loads(answered.stdout)["result"]["command"],
            "an interrupted handoff reply",
            ("accepted", "not_fulfilled"),
        )
        if wrong is not None:
            return wrong
    outcome = _await_unreachable(ctx, scenario_id)
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after restart")
    if snapshot["instance"]["state"] != "starting":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected starting after restart, got {snapshot['instance']['state']!r}",
        )
    stored, outcome = _read_command(ctx, scenario_id, request_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "handoff record is missing")
    wrong = _check_handoff_record(
        scenario_id,
        stored,
        "an interrupted handoff before recovery",
        ("accepted", "not_fulfilled"),
    )
    if wrong is not None:
        return wrong
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status while recovering")
    if snapshot["instance"]["state"] != "recovering":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"expected recovering after startup, got {snapshot['instance']['state']!r}",
        )
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or current.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "recovery must retain the interrupted attempt"
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 202, "eligible": False}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after recovery")
    finished = snapshot["last_finished"]
    if not isinstance(finished, dict) or finished.get("attempt_id") != attempt_id:
        return ScenarioOutcome(scenario_id, "failed", "recovery must finalize the attempt")
    stored, outcome = _read_command(ctx, scenario_id, request_id)
    if outcome is not None or stored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "handoff record is missing")
    wrong = _check_handoff_record(
        scenario_id, stored, "an interrupted handoff after recovery", ("not_fulfilled",)
    )
    if wrong is not None:
        return wrong
    return ScenarioOutcome(scenario_id, "passed")


def _claim_active_attempt(
    ctx: SuiteContext, harness_cmd: Sequence[str], scenario_id: str, issue: int
) -> tuple[str | None, ScenarioOutcome | None]:
    """Open a Claim for ``issue`` and return its Attempt ID; the issue is then ineligible."""
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": True}
    )
    if outcome is not None:
        return None, outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return None, outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return None, outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("attempt_id"), str):
        return None, ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": False}
    )
    if outcome is not None:
        return None, outcome
    return str(current["attempt_id"]), None


def _expect_active_untouched(
    ctx: SuiteContext, scenario_id: str, attempt_id: str, label: str
) -> ScenarioOutcome | None:
    """After a refused recovery command, the Attempt must still be the active one."""
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", f"no status after {label}")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or current.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", f"{label} must leave attempt {attempt_id} active"
        )
    if snapshot["instance"]["state"] != "active":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"{label} must leave the instance active, got {snapshot['instance']['state']!r}",
        )
    return None


def _retain_attempt(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    scenario_id: str,
    attempt_id: str,
    probe_issue: int,
) -> ScenarioOutcome | None:
    """Fail the finalization of the active Attempt and check the Retained Attempt (spec 14).

    ``fail-finalization`` arms a one-shot, ``finish-attempt`` then ends the
    Attempt with ``complete``. The Attempt must become a Retained Attempt:
    the ``current_attempt`` of a ``recovering`` instance, with
    ``attention_required: true`` and ``sealed: false``, and no Claim opens
    for an eligible issue while it exists, even after a ``release``
    (``probe_issue``, made ineligible again afterwards).
    """
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "fail-finalization", {})
    if outcome is not None:
        return outcome
    finished, outcome = _harness(
        ctx, harness_cmd, scenario_id, "finish-attempt", {"native_outcome": "complete"}
    )
    if outcome is not None or finished is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "finish-attempt recorded nothing")
    if finished.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "finish-attempt must finish the active attempt"
        )
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after the failure")
    if snapshot["instance"]["state"] != "recovering":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "a failed finalization must leave the instance recovering,"
            f" got {snapshot['instance']['state']!r}",
        )
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or current.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "a Retained Attempt must stay the current_attempt"
        )
    last_finished = snapshot["last_finished"]
    if isinstance(last_finished, dict) and last_finished.get("attempt_id") == attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "a Retained Attempt must not appear in last_finished"
        )
    summary, outcome = _attempt_summary(ctx, scenario_id, attempt_id)
    if outcome is not None or summary is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no summary for the attempt")
    if summary.get("attention_required") is not True or summary.get("sealed") is not False:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "a Retained Attempt must have attention_required true and sealed false,"
            f" got {summary.get('attention_required')!r} and {summary.get('sealed')!r}",
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": probe_issue, "eligible": True}
    )
    if outcome is not None:
        return outcome
    # The engine gets its chance to claim only on ``release`` (spec 15.1).
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status while retained")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or current.get("attempt_id") != attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "no Claim may open while a Retained Attempt exists"
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": probe_issue, "eligible": False}
    )
    return outcome


def _check_recovery_completed(
    scenario_id: str,
    record: dict[str, Any],
    kind: str,
    arguments: dict[str, str],
    label: str,
) -> ScenarioOutcome | None:
    """A recovery record that is ``completed`` and echoes its arguments."""
    if record.get("kind") != kind or record.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"{label} must complete, got {record.get('kind')!r} {record.get('acknowledgement')!r}",
        )
    if record.get("arguments") != arguments:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"{label} arguments must echo the request, got {record.get('arguments')!r}",
        )
    return None


def _check_finalized_complete(
    ctx: SuiteContext, scenario_id: str, attempt_id: str, label: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """After a recovery command: no ``current_attempt``; the Attempt is finalized.

    Returns the ``last_finished`` summary, which must be ``attempt_id``,
    sealed, with the recorded verdict ``complete`` kept.
    """
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return None, outcome or ScenarioOutcome(scenario_id, "failed", f"no status after {label}")
    if snapshot["current_attempt"] is not None:
        return None, ScenarioOutcome(
            scenario_id, "failed", f"{label} must clear the Retained Attempt"
        )
    finished = snapshot["last_finished"]
    if not isinstance(finished, dict) or finished.get("attempt_id") != attempt_id:
        return None, ScenarioOutcome(scenario_id, "failed", f"{label} must finalize the attempt")
    if finished.get("sealed") is not True:
        return None, ScenarioOutcome(scenario_id, "failed", f"{label} must seal its attempt")
    outcome_doc = finished.get("outcome")
    if not isinstance(outcome_doc, dict) or outcome_doc.get("native") != "complete":
        return None, ScenarioOutcome(
            scenario_id, "failed", f"no command may change the recorded verdict: {outcome_doc!r}"
        )
    return finished, None


def scenario_recovery_retry(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``recovery retry`` finalizes a Retained Attempt and never touches the verdict.

    An active Attempt answers ``rejected`` and stores nothing. Retrying a
    finalized Attempt is a no-op ``completed``, and an unknown ID is
    ``not_found``.
    """
    scenario_id = "recovery-retry"
    gated = _require_capability(ctx, scenario_id, "recovery-retry")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    attempt_id, outcome = _claim_active_attempt(ctx, harness_cmd, scenario_id, 203)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to recover")
    active_id = _new_request_id()
    refused = _expect_rejection(
        ctx, scenario_id, _recovery_argv(ctx, "retry", attempt_id, active_id), "rejected", active_id
    )
    if refused is not None:
        return refused
    untouched = _expect_active_untouched(ctx, scenario_id, attempt_id, "retrying an active attempt")
    if untouched is not None:
        return untouched
    retained = _retain_attempt(ctx, harness_cmd, scenario_id, attempt_id, 207)
    if retained is not None:
        return retained
    request_id = _new_request_id()
    record, outcome = _submit_operation(
        ctx, scenario_id, _recovery_argv(ctx, "retry", attempt_id, request_id)
    )
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "recovery retry committed nothing")
    wrong = _check_recovery_completed(
        scenario_id, record, "recovery_retry", {"attempt_id": attempt_id}, "recovery retry"
    )
    if wrong is not None:
        return wrong
    finished, outcome = _check_finalized_complete(ctx, scenario_id, attempt_id, "the retry")
    if outcome is not None or finished is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "the retry finalized nothing")
    again_id = _new_request_id()
    again, outcome = _submit_operation(
        ctx, scenario_id, _recovery_argv(ctx, "retry", attempt_id, again_id)
    )
    if outcome is not None or again is None:
        return outcome or ScenarioOutcome(
            scenario_id, "failed", "retrying a finalized attempt committed nothing"
        )
    wrong = _check_recovery_completed(
        scenario_id,
        again,
        "recovery_retry",
        {"attempt_id": attempt_id},
        "retrying a finalized attempt",
    )
    if wrong is not None:
        return wrong
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status after the second retry")
    if snapshot["last_finished"] != finished or snapshot["current_attempt"] is not None:
        return ScenarioOutcome(
            scenario_id, "failed", "retrying a finalized attempt must change nothing"
        )
    unknown_id = _new_request_id()
    unknown = _expect_rejection(
        ctx,
        scenario_id,
        _recovery_argv(ctx, "retry", "no-such-attempt", unknown_id),
        "not_found",
        unknown_id,
    )
    if unknown is not None:
        return unknown
    return ScenarioOutcome(scenario_id, "passed")


def scenario_recovery_release(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``recovery release`` records ``--saved-at``, releases and finalizes a Retained Attempt.

    An active Attempt answers ``rejected`` and stores nothing, as does an
    Attempt that is already finalized. An unknown ID is ``not_found``, and a
    later eligible issue opens a Claim again.
    """
    scenario_id = "recovery-release"
    gated = _require_capability(ctx, scenario_id, "recovery-release")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    attempt_id, outcome = _claim_active_attempt(ctx, harness_cmd, scenario_id, 204)
    if outcome is not None or attempt_id is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no attempt to recover")
    active_id = _new_request_id()
    refused = _expect_rejection(
        ctx,
        scenario_id,
        _recovery_argv(ctx, "release", attempt_id, active_id, "shelf-204-active"),
        "rejected",
        active_id,
    )
    if refused is not None:
        return refused
    untouched = _expect_active_untouched(
        ctx, scenario_id, attempt_id, "releasing an active attempt"
    )
    if untouched is not None:
        return untouched
    retained = _retain_attempt(ctx, harness_cmd, scenario_id, attempt_id, 205)
    if retained is not None:
        return retained
    request_id = _new_request_id()
    record, outcome = _submit_operation(
        ctx, scenario_id, _recovery_argv(ctx, "release", attempt_id, request_id, "shelf-204")
    )
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(
            scenario_id, "failed", "recovery release committed nothing"
        )
    wrong = _check_recovery_completed(
        scenario_id,
        record,
        "recovery_release",
        {"attempt_id": attempt_id, "saved_at": "shelf-204"},
        "recovery release",
    )
    if wrong is not None:
        return wrong
    finished, outcome = _check_finalized_complete(ctx, scenario_id, attempt_id, "the release")
    if outcome is not None or finished is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "the release finalized nothing")
    if finished.get("lifecycle_state") != "released":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the released attempt must be released, got {finished.get('lifecycle_state')!r}",
        )
    again_id = _new_request_id()
    finalized = _expect_rejection(
        ctx,
        scenario_id,
        _recovery_argv(ctx, "release", attempt_id, again_id, "shelf-204-again"),
        "rejected",
        again_id,
    )
    if finalized is not None:
        return finalized
    unknown_id = _new_request_id()
    unknown = _expect_rejection(
        ctx,
        scenario_id,
        _recovery_argv(ctx, "release", "no-such-attempt", unknown_id, "shelf-999"),
        "not_found",
        unknown_id,
    )
    if unknown is not None:
        return unknown
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 205, "eligible": True}
    )
    if outcome is not None:
        return outcome
    # Like _claim_active_attempt: the later Claim opens on ``release`` (spec 15.1).
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the next claim")
    next_claim = snapshot.get("current_attempt")
    if not isinstance(next_claim, dict) or next_claim.get("attempt_id") == attempt_id:
        return ScenarioOutcome(
            scenario_id, "failed", "a later eligible issue must open a claim after the release"
        )
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 205, "eligible": False}
    )
    if outcome is not None:
        return outcome
    return ScenarioOutcome(scenario_id, "passed")


def scenario_errors_reset(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``errors reset`` resets the durable infrastructure-error guard."""
    scenario_id = "errors-reset"
    gated = _require_capability(ctx, scenario_id, "errors-reset")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    clear_id = _new_request_id()
    clear = _expect_rejection(
        ctx,
        scenario_id,
        [
            "--contract",
            "1",
            "errors",
            "reset",
            "--request-id",
            clear_id,
            "--expect-repo",
            ctx.repository,
        ],
        "rejected",
        clear_id,
    )
    if clear is not None:
        return clear
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 206, "eligible": True}
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    if snapshot.get("current_attempt") is None:
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    _, outcome = _harness(
        ctx,
        harness_cmd,
        scenario_id,
        "finish-attempt",
        {"native_outcome": "infrastructure_error", "reason": "boom"},
    )
    if outcome is not None:
        return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-issue", {"issue": 206, "eligible": False}
    )
    if outcome is not None:
        return outcome
    request_id = _new_request_id()
    record, outcome = _submit_operation(
        ctx,
        scenario_id,
        [
            "--contract",
            "1",
            "errors",
            "reset",
            "--request-id",
            request_id,
            "--expect-repo",
            ctx.repository,
        ],
    )
    if outcome is not None or record is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "errors reset committed nothing")
    if record.get("kind") != "errors_reset" or record.get("acknowledgement") != "completed":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"errors reset must complete, got {record.get('acknowledgement')!r}",
        )
    spent_id = _new_request_id()
    spent = _expect_rejection(
        ctx,
        scenario_id,
        [
            "--contract",
            "1",
            "errors",
            "reset",
            "--request-id",
            spent_id,
            "--expect-repo",
            ctx.repository,
        ],
        "rejected",
        spent_id,
    )
    if spent is not None:
        return spent
    return ScenarioOutcome(scenario_id, "passed")


QUEUE_ARGV = ("--contract", "1", "queue", "list")
"""The ``queue list`` read (spec section 6.1, capability ``queue``)."""


def _check_queue_list(stdout: str, exit_code: int, ctx: SuiteContext) -> list[str]:
    """Check a ``queue list`` reply: envelope, QueueList shape, Target Repository."""
    problems = _check_ok_result(stdout, exit_code)
    if problems:
        return problems
    result = json.loads(stdout)["result"]
    problems = documents.validate_queue_list(result)
    if problems:
        return problems
    for item in result["items"]:
        if str(item["repository"]).casefold() != ctx.repository.casefold():
            return [f"queue item repository {item['repository']!r} is not {ctx.repository!r}"]
    return []


def _read_queue(
    ctx: SuiteContext, scenario_id: str, *extra: str
) -> tuple[dict[str, Any] | None, ScenarioOutcome | None]:
    """Read and validate one ``queue list`` result within its 20 s budget (spec 3.3)."""
    elapsed, answered = _measure(ctx, scenario_id, [*QUEUE_ARGV, *extra])
    if isinstance(answered, ScenarioOutcome):
        return None, answered
    problems = _check_queue_list(answered.stdout, answered.exit_code, ctx)
    if problems:
        return None, ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    if elapsed > QUEUE_BUDGET_S:
        return None, ScenarioOutcome(
            scenario_id,
            "failed",
            f"queue list took {elapsed:.2f}s (budget {QUEUE_BUDGET_S:.2f}s)",
        )
    result: dict[str, Any] = json.loads(answered.stdout)["result"]
    return result, None


def _queued_numbers(result: dict[str, Any]) -> list[int]:
    """The issue numbers a ``queue list`` result lists, in its order."""
    return [int(item["number"]) for item in result["items"] if item.get("kind") == "issue"]


def _set_issues(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    scenario_id: str,
    issues: Sequence[int],
    eligible: bool,
) -> ScenarioOutcome | None:
    """Mark each of ``issues`` eligible or ineligible through the harness."""
    for issue in issues:
        _, outcome = _harness(
            ctx, harness_cmd, scenario_id, "set-issue", {"issue": issue, "eligible": eligible}
        )
        if outcome is not None:
            return outcome
    return None


def _queue_cleanup(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    scenario_id: str,
    issues: Sequence[int],
    result: ScenarioOutcome,
    *,
    reset_tracker: bool = False,
) -> ScenarioOutcome:
    """Leave the instance as found: issues ineligible, tracker whole, Intake open.

    Cleanup runs whatever the scenario's verdict; a cleanup failure replaces
    only a passing verdict, so the first real problem stays the reported one.
    ``reset_tracker`` restores whole tracker reads for a scenario that used
    ``set-tracker``, unless the harness did not support it.
    """
    problems: list[ScenarioOutcome | None] = [
        _set_issues(ctx, harness_cmd, scenario_id, issues, False)
    ]
    if reset_tracker and result.status != "not_run":
        tracker = _call_harness(harness_cmd, "set-tracker", {"state": "ok"}, ctx.timeout)
        if tracker.status == "error":
            problems.append(
                ScenarioOutcome(scenario_id, "failed", f"set-tracker ok failed: {tracker.detail}")
            )
    problems.append(_settle(ctx, harness_cmd, scenario_id))
    for problem in problems:
        if problem is not None and result.status == "passed":
            return problem
    return result


def scenario_queue_list(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """Eligible issues are listed and counted; the claimed one is not (spec 7.7).

    Three issues become eligible and a ``release`` lets the engine claim one.
    ``queue list`` must then list and count the two unclaimed ones, never the
    issue the active Attempt holds, within the 20 s budget.
    """
    scenario_id = "queue-list"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    issues = (301, 302, 303)
    return _queue_cleanup(
        ctx, harness_cmd, scenario_id, issues, _queue_list_checks(ctx, harness_cmd, issues)
    )


def _queue_list_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "queue-list"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "release", {})
    if outcome is not None:
        return outcome
    snapshot, outcome = _snapshot(ctx, scenario_id)
    if outcome is not None or snapshot is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no status for the claim")
    current = snapshot.get("current_attempt")
    if not isinstance(current, dict) or not isinstance(current.get("issue"), dict):
        return ScenarioOutcome(scenario_id, "failed", "an eligible issue must open a claim")
    claimed = current["issue"].get("number")
    result, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or result is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list")
    listed = _queued_numbers(result)
    if claimed in listed:
        return ScenarioOutcome(
            scenario_id, "failed", f"the claimed issue {claimed} must not be listed: {listed}"
        )
    missing = [issue for issue in issues if issue != claimed and issue not in listed]
    if missing:
        return ScenarioOutcome(
            scenario_id, "failed", f"eligible issues {missing} are not listed: {listed}"
        )
    count = result["count"]["value"]
    expected = min(count, documents.QUEUE_LIST_MAX_ITEMS)
    if result["complete"] is True and len(result["items"]) != expected:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"a whole read under the default limit lists every counted item up to"
            f" {documents.QUEUE_LIST_MAX_ITEMS}: count {count}, {len(result['items'])} items",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_queue_list_intake_closed(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """Closing Intake leaves the Queue Count unchanged (spec 7.7).

    A ``before-claim`` hold keeps the engine from claiming, so the only
    difference between the two reads is Intake.
    """
    scenario_id = "queue-list-intake-closed"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    issues = (311, 312)
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "hold", {"point": "before-claim"})
    if outcome is not None:
        return outcome
    return _queue_cleanup(
        ctx, harness_cmd, scenario_id, issues, _intake_closed_checks(ctx, harness_cmd, issues)
    )


def _intake_closed_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "queue-list-intake-closed"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    opened, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or opened is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list")
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    closed, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or closed is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list")
    for label, result in (("open", opened), ("closed", closed)):
        missing = [issue for issue in issues if issue not in _queued_numbers(result)]
        if missing:
            return ScenarioOutcome(
                scenario_id, "failed", f"with Intake {label}, eligible issues {missing} are missing"
            )
    if closed["count"]["value"] != opened["count"]["value"]:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"closing Intake changed the Queue Count from {opened['count']['value']}"
            f" to {closed['count']['value']}",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_queue_list_limit(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """``--limit`` caps ``items`` but never ``count`` (spec 7.7).

    Intake is closed first so no Claim changes the listed items between the reads.
    """
    scenario_id = "queue-list-limit"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    issues = (321, 322, 323)
    return _queue_cleanup(
        ctx, harness_cmd, scenario_id, issues, _limit_checks(ctx, harness_cmd, issues)
    )


def _limit_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "queue-list-limit"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    whole, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or whole is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list")
    capped, outcome = _read_queue(ctx, scenario_id, "--limit", "1")
    if outcome is not None or capped is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list --limit 1")
    if len(capped["items"]) != 1:
        return ScenarioOutcome(
            scenario_id, "failed", f"--limit 1 listed {len(capped['items'])} items"
        )
    if capped["count"]["value"] != whole["count"]["value"]:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"--limit 1 changed the Queue Count from {whole['count']['value']}"
            f" to {capped['count']['value']}",
        )
    if capped["count"]["value"] < len(issues):
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"the Queue Count {capped['count']['value']} misses eligible issues {list(issues)}",
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_queue_list_invalid_limit(ctx: SuiteContext) -> ScenarioOutcome:
    """``--limit 0`` and ``--limit 101`` answer ``invalid_argument`` (spec 6.1)."""
    scenario_id = "queue-list-invalid-limit"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    for limit in ("0", "101"):
        answered = _exec(scenario_id, [*QUEUE_ARGV, "--limit", limit], ctx)
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_error(answered.stdout, answered.exit_code, "invalid_argument")
        if problems:
            return ScenarioOutcome(scenario_id, "failed", f"--limit {limit}: {'; '.join(problems)}")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_queue_list_offline(ctx: SuiteContext) -> ScenarioOutcome:
    """``queue list`` with ``--offline`` answers ``unsupported`` (spec 6.1 and 12)."""
    scenario_id = "queue-list-offline"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    answered = _exec(scenario_id, ["--contract", "1", "--offline", "queue", "list"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_error(answered.stdout, answered.exit_code, "unsupported")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return ScenarioOutcome(scenario_id, "passed")


def scenario_queue_list_unavailable(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """An unreadable tracker answers ``unavailable`` with its reason, never a zero count.

    ``set-tracker`` makes the tracker unreadable while an eligible issue
    waits; every following read answers ``unavailable`` (exit 8, retryable)
    with the reason the harness set, until ``set-tracker ok`` restores it.
    """
    scenario_id = "queue-list-unavailable"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    issues = (331,)
    return _queue_cleanup(
        ctx,
        harness_cmd,
        scenario_id,
        issues,
        _unavailable_checks(ctx, harness_cmd, issues),
        reset_tracker=True,
    )


def _unavailable_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "queue-list-unavailable"
    reason = "tracker_unreachable"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    _, outcome = _harness(
        ctx, harness_cmd, scenario_id, "set-tracker", {"state": "unavailable", "reason": reason}
    )
    if outcome is not None:
        return outcome
    for read in ("first", "second"):
        answered = _exec(scenario_id, list(QUEUE_ARGV), ctx)
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_error(answered.stdout, answered.exit_code, "unavailable")
        if problems:
            return ScenarioOutcome(
                scenario_id,
                "failed",
                f"the {read} read of an unreadable tracker: {'; '.join(problems)}"
                " (a zero count is never an answer for an unknown Queue Count)",
            )
        details = json.loads(answered.stdout)["error"].get("details")
        if not isinstance(details, dict) or details.get("reason") != reason:
            return ScenarioOutcome(
                scenario_id, "failed", f"unavailable must carry reason {reason!r}, got {details!r}"
            )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "set-tracker", {"state": "ok"})
    if outcome is not None:
        return outcome
    result, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or result is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list after recovery")
    if not set(issues) <= set(_queued_numbers(result)):
        return ScenarioOutcome(
            scenario_id, "failed", "a readable tracker again must list the eligible issue"
        )
    return ScenarioOutcome(scenario_id, "passed")


def scenario_queue_list_partial(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """A tracker read cut short answers ``complete: false`` with a lower bound (spec 7.7)."""
    scenario_id = "queue-list-partial"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    issues = (341, 342, 343, 344)
    return _queue_cleanup(
        ctx,
        harness_cmd,
        scenario_id,
        issues,
        _partial_checks(ctx, harness_cmd, issues),
        reset_tracker=True,
    )


def _partial_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "queue-list-partial"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    whole, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or whole is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no whole read of queue list")
    if whole["complete"] is not True:
        return ScenarioOutcome(scenario_id, "failed", "a whole tracker read must be complete")
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "set-tracker", {"state": "partial"})
    if outcome is not None:
        return outcome
    cut, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or cut is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no partial queue list")
    if cut["complete"] is not False:
        return ScenarioOutcome(
            scenario_id, "failed", "a tracker read cut short must answer complete: false"
        )
    if cut["count"]["value"] > whole["count"]["value"]:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"a partial count {cut['count']['value']} must be a lower bound of"
            f" {whole['count']['value']}",
        )
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "set-tracker", {"state": "ok"})
    if outcome is not None:
        return outcome
    restored, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or restored is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no queue list after ok")
    if restored["complete"] is not True:
        return ScenarioOutcome(scenario_id, "failed", "set-tracker ok must restore whole reads")
    return ScenarioOutcome(scenario_id, "passed")


PROBE_QUEUE_ARGV = ("queue", "list")
"""The agentctl operation of a Probe; the client adds ``--contract 1 --probe`` and ``--``."""


def _probe_target(
    ctx: SuiteContext, scenario_id: str
) -> tuple[client.ProbeTarget | None, ScenarioOutcome | None]:
    """Build the Probe target from ``docker inspect`` through the shared client."""
    try:
        entry = _docker_inspect(ctx)
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        return None, ScenarioOutcome(scenario_id, "failed", f"docker inspect failed: {exc}")
    try:
        target = client.probe_target_from_inspect(
            entry, name=ctx.container, exec_user=ctx.exec_user
        )
    except client.ClientError as exc:
        return None, ScenarioOutcome(scenario_id, "failed", f"no probe target: {exc.message}")
    return target, None


def _probe(
    ctx: SuiteContext, scenario_id: str, target: client.ProbeTarget, agentctl_argv: Sequence[str]
) -> DockerResult | ScenarioOutcome:
    """Run one Probe; a transport failure is an outcome."""
    try:
        return _docker_probe(ctx, target, list(agentctl_argv))
    except (OSError, subprocess.TimeoutExpired) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"docker run of the probe failed: {exc}")


def _while_stopped(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    scenario_id: str,
    checks: Callable[[], ScenarioOutcome],
) -> ScenarioOutcome:
    """Stop the container, run ``checks`` and start it again whatever they found.

    A restart failure replaces only a passing verdict, so the first real
    problem stays the reported one.
    """
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "stop-container", {})
    if outcome is not None:
        return outcome
    result = checks()
    restarted = _restart_after_crash(ctx, harness_cmd, scenario_id)
    if restarted is not None and result.status == "passed":
        return restarted
    return result


def _probe_queue_problems(
    ctx: SuiteContext, answered: DockerResult, expected: dict[str, Any], label: str
) -> list[str]:
    """Compare a probed ``queue list`` with the online read before the stop."""
    problems = _check_queue_list(answered.stdout, answered.exit_code, ctx)
    if problems:
        return [f"{label}: {problem}" for problem in problems]
    result = json.loads(answered.stdout)["result"]
    for key in ("items", "count", "complete"):
        if result[key] != expected[key]:
            return [
                f"{label}: {key} differs from the online read before the stop:"
                f" {result[key]!r} != {expected[key]!r}"
            ]
    return []


def scenario_probe_queue_list(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """A Probe of the stopped instance answers what ``queue list`` answered online.

    Intake is closed so no Claim changes the items; three issues become
    eligible and are read online, whole and with ``--limit 1``. After
    ``stop-container`` the same two reads through a Probe built by the shared
    client must answer the same ``items``, ``count`` and ``complete`` (spec
    sections 3.4 and 12.2).
    """
    scenario_id = "probe-queue-list"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    issues = (351, 352, 353)
    return _queue_cleanup(
        ctx, harness_cmd, scenario_id, issues, _probe_queue_checks(ctx, harness_cmd, issues)
    )


def _probe_queue_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "probe-queue-list"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    whole, outcome = _read_queue(ctx, scenario_id)
    if outcome is not None or whole is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no online queue list")
    capped, outcome = _read_queue(ctx, scenario_id, "--limit", "1")
    if outcome is not None or capped is None:
        return outcome or ScenarioOutcome(scenario_id, "failed", "no online queue list --limit 1")

    def probed() -> ScenarioOutcome:
        target, problem = _probe_target(ctx, scenario_id)
        if problem is not None or target is None:
            return problem or ScenarioOutcome(scenario_id, "failed", "no probe target")
        for extra, expected in (((), whole), (("--limit", "1"), capped)):
            answered = _probe(ctx, scenario_id, target, [*PROBE_QUEUE_ARGV, *extra])
            if isinstance(answered, ScenarioOutcome):
                return answered
            label = " ".join(["probe", *PROBE_QUEUE_ARGV, *extra])
            problems = _probe_queue_problems(ctx, answered, expected, label)
            if problems:
                return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
        return ScenarioOutcome(scenario_id, "passed")

    return _while_stopped(ctx, harness_cmd, scenario_id, probed)


PROBE_REFUSED_OPERATIONS: tuple[tuple[str, ...], ...] = (
    ("identity",),
    ("status",),
    ("attempts", "list"),
    ("command", "req-probe-unknown"),
)
"""Reads a Probe must refuse with ``unsupported`` (spec section 12.2); a mutation is added."""


def scenario_probe_unsupported(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """A Probe of any operation other than ``queue list`` answers ``unsupported``.

    Every read and a ``stop`` sent through a Probe of the stopped instance
    must answer ``unsupported`` (exit 3) with ``details.mode: "probe"``; the
    ``stop`` echoes its request ID and, checked online after the restart,
    stored nothing (spec sections 4.1 and 12.2).
    """
    scenario_id = "probe-unsupported"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    request_id = _new_request_id()
    stop = ("stop", "--request-id", request_id, "--expect-repo", ctx.repository)

    def probed() -> ScenarioOutcome:
        target, problem = _probe_target(ctx, scenario_id)
        if problem is not None or target is None:
            return problem or ScenarioOutcome(scenario_id, "failed", "no probe target")
        for operation in (*PROBE_REFUSED_OPERATIONS, stop):
            answered = _probe(ctx, scenario_id, target, operation)
            if isinstance(answered, ScenarioOutcome):
                return answered
            label = f"probe {operation[0]}"
            problems = _check_error(answered.stdout, answered.exit_code, "unsupported")
            if problems:
                return ScenarioOutcome(scenario_id, "failed", f"{label}: {'; '.join(problems)}")
            error = json.loads(answered.stdout)["error"]
            if error.get("details") != {"mode": "probe"}:
                return ScenarioOutcome(
                    scenario_id,
                    "failed",
                    f"{label}: details must be mode probe, got {error.get('details')!r}",
                )
            if operation is stop and error.get("request_id") != request_id:
                return ScenarioOutcome(
                    scenario_id, "failed", "probe stop: unsupported must echo the request ID"
                )
        return ScenarioOutcome(scenario_id, "passed")

    result = _while_stopped(ctx, harness_cmd, scenario_id, probed)
    if result.status != "passed":
        return result
    stored = _exec(scenario_id, ["--contract", "1", "command", request_id], ctx)
    if isinstance(stored, ScenarioOutcome):
        return stored
    if _check_error(stored.stdout, stored.exit_code, "not_found"):
        return ScenarioOutcome(scenario_id, "failed", f"a probed stop stored {request_id}")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_probe_writes_nothing(ctx: SuiteContext, harness_cmd: Sequence[str]) -> ScenarioOutcome:
    """A Probe leaves the stopped instance's state volume unchanged (spec 12.2 and 13).

    The volumes are digested from the stopped container with ``docker cp``
    before and after a probed ``queue list`` and a probed ``identity``. The
    tracker is made unreadable first, when the harness can, so the probed
    read must answer ``unavailable`` with the harness's reason, never a zero
    count; otherwise it must answer a QueueList.
    """
    scenario_id = "probe-writes-nothing"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    if not ctx.volumes:
        return ScenarioOutcome(scenario_id, "not_run", "harness setup did not report volumes")
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    steer = _ensure_intake(ctx, scenario_id, "closed")
    if steer is not None:
        return steer
    issues = (361,)
    return _queue_cleanup(
        ctx,
        harness_cmd,
        scenario_id,
        issues,
        _writes_nothing_checks(ctx, harness_cmd, issues),
        reset_tracker=True,
    )


def _writes_nothing_checks(
    ctx: SuiteContext, harness_cmd: Sequence[str], issues: Sequence[int]
) -> ScenarioOutcome:
    scenario_id = "probe-writes-nothing"
    reason = "rate_limited"
    outcome = _set_issues(ctx, harness_cmd, scenario_id, issues, True)
    if outcome is not None:
        return outcome
    tracker = _call_harness(
        harness_cmd, "set-tracker", {"state": "unavailable", "reason": reason}, ctx.timeout
    )
    if tracker.status == "error":
        return ScenarioOutcome(
            scenario_id, "failed", f"harness set-tracker failed: {tracker.detail}"
        )
    unreadable = tracker.status == "ok"

    def probed() -> ScenarioOutcome:
        target, problem = _probe_target(ctx, scenario_id)
        if problem is not None or target is None:
            return problem or ScenarioOutcome(scenario_id, "failed", "no probe target")
        try:
            before = _volume_digest(ctx)
        except (OSError, tarfile.TarError, subprocess.TimeoutExpired) as exc:
            return ScenarioOutcome(scenario_id, "failed", f"cannot read the volumes: {exc}")
        answered = _probe(ctx, scenario_id, target, PROBE_QUEUE_ARGV)
        if isinstance(answered, ScenarioOutcome):
            return answered
        if unreadable:
            problems = _check_error(answered.stdout, answered.exit_code, "unavailable")
            if not problems:
                details = json.loads(answered.stdout)["error"].get("details")
                if not isinstance(details, dict) or details.get("reason") != reason:
                    problems = [f"unavailable must carry reason {reason!r}, got {details!r}"]
        else:
            problems = _check_queue_list(answered.stdout, answered.exit_code, ctx)
        if problems:
            return ScenarioOutcome(
                scenario_id, "failed", f"probe queue list: {'; '.join(problems)}"
            )
        refused = _probe(ctx, scenario_id, target, ("identity",))
        if isinstance(refused, ScenarioOutcome):
            return refused
        problems = _check_error(refused.stdout, refused.exit_code, "unsupported")
        if problems:
            return ScenarioOutcome(scenario_id, "failed", f"probe identity: {'; '.join(problems)}")
        try:
            after = _volume_digest(ctx)
        except (OSError, tarfile.TarError, subprocess.TimeoutExpired) as exc:
            return ScenarioOutcome(scenario_id, "failed", f"cannot read the volumes: {exc}")
        if after != before:
            return ScenarioOutcome(scenario_id, "failed", "the probe changed the state volume")
        return ScenarioOutcome(scenario_id, "passed")

    return _while_stopped(ctx, harness_cmd, scenario_id, probed)


def scenario_probe_while_running(
    ctx: SuiteContext,
    harness_cmd: Sequence[str],
    *,
    duration_ms: int = 5000,
    settle_s: float = 1.0,
) -> ScenarioOutcome:
    """A Probe while the container runs: the consumer refuses, the producer too.

    The shared client must refuse to build a Probe target from the running
    container's ``docker inspect``. Built anyway, the Probe runs while the
    harness holds the engine lock, and the producer must answer ``rejected``
    with ``details.reason: "instance_running"`` (spec section 12.2).
    """
    scenario_id = "probe-while-running"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    settled = _settle(ctx, harness_cmd, scenario_id)
    if settled is not None:
        return settled
    try:
        entry = _docker_inspect(ctx)
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"docker inspect failed: {exc}")
    try:
        client.probe_target_from_inspect(entry, name=ctx.container, exec_user=ctx.exec_user)
    except client.InstanceRunningError:
        pass
    except client.ClientError as exc:
        return ScenarioOutcome(scenario_id, "failed", f"no probe target: {exc.message}")
    else:
        return ScenarioOutcome(
            scenario_id, "failed", "the client must refuse to probe a running container"
        )
    try:
        target = client.probe_target_from_inspect(
            entry, name=ctx.container, exec_user=ctx.exec_user, allow_running=True
        )
    except client.ClientError as exc:
        return ScenarioOutcome(scenario_id, "failed", f"no probe target: {exc.message}")
    held: list[HarnessResult] = []

    def _hold() -> None:
        held.append(
            _call_harness(harness_cmd, "hold-lock", {"duration_ms": duration_ms}, ctx.timeout)
        )

    holder = threading.Thread(target=_hold, daemon=True)
    holder.start()
    time.sleep(min(settle_s, duration_ms / 1000.0 / 4))
    refused = _probe(ctx, scenario_id, target, PROBE_QUEUE_ARGV)
    still_held = holder.is_alive()
    holder.join(timeout=max(ctx.timeout, duration_ms / 1000.0 + 5.0))
    if isinstance(refused, ScenarioOutcome):
        return refused
    if not held:
        return ScenarioOutcome(scenario_id, "failed", "hold-lock never answered")
    if held[0].status == "unsupported":
        return ScenarioOutcome(
            scenario_id, "not_run", f"harness verb is not supported ({held[0].detail})"
        )
    if held[0].status != "ok":
        return ScenarioOutcome(scenario_id, "failed", f"harness hold-lock failed: {held[0].detail}")
    problems = _check_error(refused.stdout, refused.exit_code, "rejected")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    details = json.loads(refused.stdout)["error"].get("details")
    if not isinstance(details, dict) or details.get("reason") != "instance_running":
        return ScenarioOutcome(
            scenario_id,
            "failed",
            f"details.reason must be instance_running: {refused.stdout.strip()}",
        )
    if not still_held:
        return ScenarioOutcome(
            scenario_id,
            "failed",
            "hold-lock finished before the probe; the lock was not held during the probe",
        )
    return ScenarioOutcome(scenario_id, "passed")


UNSTARTED_MINOR = 4
"""The contract minor that introduced ``repository: null`` (spec sections 5.2 and 12.1)."""

UNSTARTED_ATTEMPT_ID = "attempt-unstarted-unknown"
"""An Attempt ID no Unstarted Instance can know: its volume records no Attempt."""


def _check_unstarted_identity(identity: object, ctx: SuiteContext, label: str) -> list[str]:
    """Check the offline ``identity`` of an Unstarted Instance (spec section 12.1, 1.4).

    ``backend`` and ``agent_version`` come from the image, ``repository`` is
    null because the volume records none, and ``capabilities`` are those the
    producer would advertise online, possibly without any that depend on
    configuration it cannot read offline: a subset of the setup's set.
    """
    if not isinstance(identity, dict):
        return [f"{label} must be an object"]
    problems = documents.validate_identity(identity)
    if problems:
        return [f"{label}: {problem}" for problem in problems]
    mismatches = []
    if identity.get("mode") != "offline":
        mismatches.append(f"{label} mode {identity.get('mode')!r} != 'offline'")
    if identity.get("repository") is not None:
        mismatches.append(
            f"{label} repository must be null for an Unstarted Instance, got"
            f" {identity.get('repository')!r}: its volume records no Target Repository"
        )
    contract = identity.get("contract")
    if not isinstance(contract, dict) or contract.get("major") != CONTRACT_MAJOR:
        mismatches.append(f"{label} contract {contract!r} is not major {CONTRACT_MAJOR}")
    elif identity.get("repository") is None and contract.get("minor", 0) < UNSTARTED_MINOR:
        mismatches.append(
            f"{label} answers repository null under contract minor {contract.get('minor')!r};"
            f" null needs minor {UNSTARTED_MINOR} or later"
        )
    capabilities = identity.get("capabilities")
    if not isinstance(capabilities, list) or capabilities != sorted(capabilities):
        mismatches.append(f"{label} capabilities {capabilities!r} are not sorted")
    elif not set(capabilities) <= set(ctx.capabilities):
        extra = sorted(set(capabilities) - set(ctx.capabilities))
        mismatches.append(f"{label} advertises {extra!r}, which the instance does not advertise")
    return mismatches


def _check_unstarted_status(stdout: str, exit_code: int, ctx: SuiteContext) -> list[str]:
    """Check the offline ``status`` of an Unstarted Instance (spec section 12.1, 1.4)."""
    problems = _check_ok_result(stdout, exit_code)
    if problems:
        return [f"status: {problem}" for problem in problems]
    snapshot = json.loads(stdout)["result"]
    problems = documents.validate_status(snapshot)
    if problems:
        return [f"status: {problem}" for problem in problems]
    mismatches = _check_unstarted_identity(snapshot["identity"], ctx, "status identity")
    expected_instance = {"state": "stopped", "startup_check": None, "last_halt": None}
    for key, want in expected_instance.items():
        if snapshot["instance"].get(key) != want:
            mismatches.append(
                f"status instance.{key} {snapshot['instance'].get(key)!r} != {want!r}"
            )
    expected_intake = {"state": "open", "pending_stop": None, "stop_plan": None, "priority": None}
    for key, want in expected_intake.items():
        if snapshot["intake"].get(key) != want:
            mismatches.append(f"status intake.{key} {snapshot['intake'].get(key)!r} != {want!r}")
    expected_top: dict[str, Any] = {
        "current_attempt": None,
        "last_finished": None,
        "recent_commands": [],
        "recent_events": [],
        "truncated": False,
    }
    for key, want in expected_top.items():
        if snapshot.get(key) != want:
            mismatches.append(f"status {key} {snapshot.get(key)!r} != {want!r}")
    return mismatches


def scenario_unstarted_offline_reads(ctx: SuiteContext) -> ScenarioOutcome:
    """Offline Read of an Unstarted Instance gives the normative answers (spec 12.1, 1.4).

    The instance was created by ``setup`` with ``started: false``, so its
    engine never ran on its fresh volume. ``identity`` answers
    ``repository: null``, ``status`` a stopped snapshot with nothing
    recorded, ``attempts list`` no Attempts, and ``command``, ``attempts
    show`` and ``attempts export`` answer ``not_found``. Every reply is
    validated against the schemas.
    """
    scenario_id = "unstarted-offline-reads"
    if not ctx.image:
        return ScenarioOutcome(scenario_id, "not_run", "harness setup did not report an image")
    offline = ["--contract", "1", "--offline"]
    answered = _exec_offline(ctx, scenario_id, [*offline, "identity"])
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_ok_result(answered.stdout, answered.exit_code)
    if not problems:
        identity = json.loads(answered.stdout)["result"]
        problems = _check_unstarted_identity(identity, ctx, "identity")
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    answered = _exec_offline(ctx, scenario_id, [*offline, "status"])
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_unstarted_status(answered.stdout, answered.exit_code, ctx)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    answered = _exec_offline(ctx, scenario_id, [*offline, "attempts", "list"])
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_attempts_list_result(answered.stdout, answered.exit_code)
    if not problems:
        listed = json.loads(answered.stdout)["result"]
        if listed != {"attempts": [], "next_cursor": None}:
            problems = [f"attempts list must be empty with no cursor, got {listed!r}"]
    if problems:
        return ScenarioOutcome(scenario_id, "failed", f"attempts list: {'; '.join(problems)}")
    for operation in (
        ["command", _new_request_id()],
        ["attempts", "show", UNSTARTED_ATTEMPT_ID],
        ["attempts", "export", UNSTARTED_ATTEMPT_ID],
    ):
        answered = _exec_offline(ctx, scenario_id, [*offline, *operation])
        if isinstance(answered, ScenarioOutcome):
            return answered
        problems = _check_error(answered.stdout, answered.exit_code, "not_found")
        if problems:
            label = " ".join(operation[:2] if operation[0] == "attempts" else operation[:1])
            return ScenarioOutcome(scenario_id, "failed", f"{label}: {'; '.join(problems)}")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_unstarted_probe_queue_list(ctx: SuiteContext) -> ScenarioOutcome:
    """A Probe of an Unstarted Instance answers ``queue list`` and writes nothing.

    As for any stopped instance (spec section 12.2), the consumer reads
    ``identity`` offline first and probes only when it lists ``queue``; it
    does not need the Target Repository to do so. The probed ``queue list``
    must be a valid QueueList whose items name the configured Target
    Repository, and the volumes must be unchanged afterwards.
    """
    scenario_id = "unstarted-probe-queue-list"
    gated = _require_capability(ctx, scenario_id, "queue")
    if gated is not None:
        return gated
    if not ctx.image:
        return ScenarioOutcome(scenario_id, "not_run", "harness setup did not report an image")
    if not ctx.volumes:
        return ScenarioOutcome(scenario_id, "not_run", "harness setup did not report volumes")
    answered = _exec_offline(ctx, scenario_id, ["--contract", "1", "--offline", "identity"])
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_ok_result(answered.stdout, answered.exit_code)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", f"offline identity: {'; '.join(problems)}")
    if "queue" not in json.loads(answered.stdout)["result"].get("capabilities", []):
        return ScenarioOutcome(
            scenario_id,
            "not_run",
            "the offline identity of the Unstarted Instance does not advertise 'queue'",
        )
    target, problem = _probe_target(ctx, scenario_id)
    if problem is not None or target is None:
        return problem or ScenarioOutcome(scenario_id, "failed", "no probe target")
    try:
        before = _volume_digest(ctx)
    except (OSError, tarfile.TarError, subprocess.TimeoutExpired) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"cannot read the volumes: {exc}")
    probed = _probe(ctx, scenario_id, target, PROBE_QUEUE_ARGV)
    if isinstance(probed, ScenarioOutcome):
        return probed
    problems = _check_queue_list(probed.stdout, probed.exit_code, ctx)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", f"probe queue list: {'; '.join(problems)}")
    try:
        after = _volume_digest(ctx)
    except (OSError, tarfile.TarError, subprocess.TimeoutExpired) as exc:
        return ScenarioOutcome(scenario_id, "failed", f"cannot read the volumes: {exc}")
    if after != before:
        return ScenarioOutcome(scenario_id, "failed", "the probe changed the state volume")
    return ScenarioOutcome(scenario_id, "passed")


def scenario_unstarted_start_identity(
    ctx: SuiteContext, harness_cmd: Sequence[str]
) -> ScenarioOutcome:
    """Once started, an Unstarted Instance names its Target Repository online.

    ``start-container`` runs the engine for the first time; the online
    ``identity`` must name the Target Repository the harness configured,
    like any running instance (spec sections 7.1 and 12.1).
    """
    scenario_id = "unstarted-start-identity"
    _, outcome = _harness(ctx, harness_cmd, scenario_id, "start-container", {})
    if outcome is not None:
        return outcome
    answered = _exec(scenario_id, ["--contract", "1", "identity"], ctx)
    if isinstance(answered, ScenarioOutcome):
        return answered
    problems = _check_identity(answered.stdout, answered.exit_code, ctx)
    if problems:
        return ScenarioOutcome(scenario_id, "failed", "; ".join(problems))
    return ScenarioOutcome(scenario_id, "passed")


SCENARIOS: tuple[Scenario, ...] = (
    Scenario("identity", "online identity matches the harness setup"),
    Scenario("status", "online status validates and matches the harness setup"),
    Scenario("argv-usage", "malformed argv answers usage with exit 2"),
    Scenario("contract-mismatch", "--contract 2 answers contract_mismatch and executes nothing"),
    Scenario("unsupported-capability", "an unadvertised capability answers unsupported"),
    Scenario("command-not-found", "command of an unknown request ID answers not_found"),
    Scenario(
        "repository-mismatch",
        "a wrong --expect-repo on any mutation is rejected and stores nothing",
    ),
    Scenario("stop-replay", "an identical resend replays the stored record"),
    Scenario(
        "payload-mismatch",
        "the same request ID with a different payload is rejected and stores nothing",
    ),
    Scenario("resume", "resume reopens closed intake and a second resume is rejected"),
    Scenario("command-found", "command of a known request ID returns the stored record"),
    Scenario(
        "crash-between-commit-and-reply",
        "a crash between commit and reply replays the stored record on retry",
    ),
    Scenario("hold-lock", "the hold-lock harness verb answers with the time held"),
    Scenario(
        "status-during-lock",
        "status answers within 3 s with prepared state while the engine lock is held",
    ),
    Scenario("budget-reads", "identity, status and command answer within 3 s"),
    Scenario("budget-mutations", "stop and resume commit within 10 s"),
    Scenario("budget-attempts", "attempts list and show answer within 5 s"),
    Scenario("budget-export", "attempts export starts streaming within 5 s"),
    Scenario(
        "attempts-list-paging",
        "attempts list pages newest first with default 20, max 100 and opaque cursor",
    ),
    Scenario("attempts-show", "attempts show returns the archive with its manifest"),
    Scenario("attempts-not-found", "attempts show of an unknown attempt answers not_found"),
    Scenario(
        "contract-events",
        "every recent_events entry and every events.jsonl line is a Contract Event",
    ),
    Scenario(
        "snapshot-bounds",
        "the snapshot fits 256 KiB with oldest-first truncation and sorted order",
    ),
    Scenario(
        "stop-before-claim-crash",
        "stop before the claim boundary, then a crash: intake stays closed",
    ),
    Scenario(
        "stop-after-claim-sigterm",
        "stop after the claim boundary, then SIGTERM: recovery settles any remaining effects",
    ),
    Scenario(
        "stop-during-starting",
        "stop during starting: the first claim never opens",
    ),
    Scenario(
        "resume-supersedes-stop",
        "resume while a stop is accepted: the stop is superseded",
    ),
    Scenario(
        "stop-after-invalid",
        "stop --after 0 is invalid_argument; nothing stored, ID reusable",
    ),
    Scenario(
        "stop-after-restart",
        "stop --after N in progress, restart: the counter survives and continues",
    ),
    Scenario(
        "next-issue-restart",
        "next issue N committed, restart before Claim: priority survives and applies",
    ),
    Scenario(
        "sealed-after-outcome",
        "outcome recorded, finalization still writing: unsealed, then the sealed event",
    ),
    Scenario(
        "export-torn-read",
        "export of an unsealed archive while a file grows: torn read detected",
    ),
    Scenario(
        "halt-records-last-halt",
        "halt: a halted event is recorded and the next start reports it",
    ),
    Scenario(
        "publication-pending-recovery",
        "a pending publication recovers before new claims; the verdict sticks",
    ),
    Scenario(
        "handoff",
        "handoff now completes the active attempt and seals it as handoff",
    ),
    Scenario(
        "handoff-crash",
        "handoff now in progress, crash: not_fulfilled, partial work retained",
    ),
    Scenario(
        "recovery-retry",
        "recovery retry finalizes a retained attempt without touching the verdict",
    ),
    Scenario(
        "recovery-release",
        "recovery release records --saved-at and finalizes a retained attempt",
    ),
    Scenario(
        "errors-reset",
        "errors reset resets the durable infrastructure-error guard",
    ),
    Scenario(
        "offline-reads",
        "offline read of a stopped instance serves every read and refuses mutations",
    ),
    Scenario(
        "offline-while-running",
        "offline read while the container runs is refused with instance_running",
    ),
    Scenario("queue-list", "queue list counts eligible issues and excludes the claimed one"),
    Scenario("queue-list-intake-closed", "closing Intake leaves the Queue Count unchanged"),
    Scenario("queue-list-limit", "--limit caps the listed items but never the Queue Count"),
    Scenario("queue-list-invalid-limit", "queue list --limit 0 and 101 answer invalid_argument"),
    Scenario("queue-list-offline", "queue list with --offline answers unsupported"),
    Scenario(
        "queue-list-unavailable",
        "an unreadable tracker answers unavailable with its reason, never a zero count",
    ),
    Scenario(
        "queue-list-partial",
        "a tracker read cut short answers complete: false with a lower-bound count",
    ),
    Scenario(
        "probe-queue-list",
        "a probe of the stopped instance answers the queue list it answered online",
    ),
    Scenario(
        "probe-unsupported",
        "a probe of any operation other than queue list answers unsupported",
    ),
    Scenario(
        "probe-writes-nothing",
        "a probe leaves the stopped instance's state volume unchanged",
    ),
    Scenario(
        "probe-while-running",
        "a probe of a running container is refused by the client and the producer",
    ),
    Scenario(
        "unstarted-offline-reads",
        "offline read of an Unstarted Instance answers repository null and nothing recorded",
    ),
    Scenario(
        "unstarted-probe-queue-list",
        "a probe of an Unstarted Instance answers its queue list and writes nothing",
    ),
    Scenario(
        "unstarted-start-identity",
        "an Unstarted Instance names its configured Target Repository once started",
    ),
)
"""Every scenario of this suite version, with stable identifiers."""

UNSTARTED_SCENARIO_IDS: tuple[str, ...] = (
    "unstarted-offline-reads",
    "unstarted-probe-queue-list",
    "unstarted-start-identity",
)
"""The scenarios run on a second instance that ``setup`` creates with ``started: false``.

They run after the first instance's ``teardown``, in this order: the
Offline Read and the Probe while the engine has never run, then its first
start (spec section 15.1, harness protocol 1.3).
"""


def scenario_ids() -> list[str]:
    """Return the stable identifiers of every scenario."""
    return [scenario.id for scenario in SCENARIOS]


SECTION_14_COVERAGE: dict[str, tuple[str, ...]] = {
    "Mutation commits, the process dies before replying": ("crash-between-commit-and-reply",),
    "Same request ID, different payload": ("payload-mismatch",),
    "`stop` before the Claim boundary, then a crash": ("stop-before-claim-crash",),
    "`stop` after the Claim boundary, then SIGTERM": ("stop-after-claim-sigterm",),
    "`stop` during `starting`": ("stop-during-starting",),
    "`resume` while a stop is `accepted`": ("resume-supersedes-stop",),
    "`next issue N` committed, restart before Claim": ("next-issue-restart",),
    "`stop --after N` in progress, restart": ("stop-after-restart",),
    "`handoff now` in progress, crash": ("handoff-crash",),
    "Unadvertised capability invoked": ("unsupported-capability",),
    "`--contract 2` against a major-1 producer": ("contract-mismatch",),
    "Wrong `--expect-repo` on any mutation": ("repository-mismatch",),
    "Status during a long-held engine lock": ("status-during-lock",),
    "Outcome recorded, finalization still writing": ("sealed-after-outcome",),
    "Export of an unsealed archive while a file grows": ("export-torn-read",),
    "Halt (process exit by engine decision)": ("halt-records-last-halt",),
    "Offline Read while the container is running": ("offline-while-running",),
    "Publication effect pending at restart": ("publication-pending-recovery",),
    "Finalization fails at its boundary": ("recovery-retry", "recovery-release"),
    "`queue list` while an Attempt holds a Claim or Intake is closed": (
        "queue-list",
        "queue-list-intake-closed",
    ),
    "Tracker unreadable during `queue list`": ("queue-list-unavailable",),
    "Tracker read cut short": ("queue-list-partial",),
    "Probe of a stopped instance": ("probe-queue-list",),
    "Probe of any operation other than `queue list`": ("probe-unsupported",),
    "Probe while the container is running": ("probe-while-running",),
    "Probe of a stopped instance, then its state volume": ("probe-writes-nothing",),
    "Offline Read of an Unstarted Instance": ("unstarted-offline-reads",),
    "Probe of an Unstarted Instance": ("unstarted-probe-queue-list",),
    "Unstarted Instance, then its first start": ("unstarted-start-identity",),
}
"""Which scenarios cover each row of spec section 14, keyed by the row's first cell.

A coverage gate in this repository's CI pins the keys to the rows of the
spec table, so a new row without a scenario fails the build.
"""

OPERATION_COVERAGE: dict[str, tuple[str, ...]] = {
    "identity": (
        "identity",
        "offline-reads",
        "unstarted-offline-reads",
        "unstarted-start-identity",
    ),
    "status": (
        "status",
        "status-during-lock",
        "snapshot-bounds",
        "offline-reads",
        "unstarted-offline-reads",
    ),
    "command <request-id>": (
        "command-found",
        "command-not-found",
        "offline-reads",
        "unstarted-offline-reads",
    ),
    "attempts list [--limit N] [--before <cursor>]": (
        "attempts-list-paging",
        "offline-reads",
        "unstarted-offline-reads",
    ),
    "attempts show <attempt-id>": (
        "attempts-show",
        "attempts-not-found",
        "offline-reads",
        "unstarted-offline-reads",
    ),
    "attempts export <attempt-id> [--path <path>]...": (
        "budget-export",
        "export-torn-read",
        "offline-reads",
        "unstarted-offline-reads",
    ),
    "stop": ("stop-replay", "stop-before-claim-crash", "stop-after-claim-sigterm"),
    "stop --after N": ("stop-after-invalid", "stop-after-restart"),
    "resume": ("resume", "resume-supersedes-stop"),
    "next issue N": ("next-issue-restart",),
    "handoff now": ("handoff", "handoff-crash"),
    "recovery retry <attempt-id>": ("recovery-retry",),
    "recovery release <attempt-id> --saved-at <location>": ("recovery-release",),
    "errors reset": ("errors-reset",),
    "queue list [--limit N]": (
        "queue-list",
        "queue-list-intake-closed",
        "queue-list-limit",
        "queue-list-invalid-limit",
        "queue-list-offline",
        "queue-list-unavailable",
        "queue-list-partial",
        "probe-queue-list",
        "probe-unsupported",
        "probe-writes-nothing",
        "probe-while-running",
        "unstarted-probe-queue-list",
    ),
}
"""Which scenarios exercise each operation of spec section 6, keyed by its table cell.

``unsupported-capability`` additionally covers every optional operation whose
capability the producer does not advertise.
"""


def run_all(ctx: SuiteContext, harness_cmd: Sequence[str]) -> list[ScenarioOutcome]:
    """Run every scenario against the instance in ``ctx``."""
    return [
        scenario_identity(ctx),
        scenario_status(ctx),
        scenario_argv_usage(ctx),
        scenario_contract_mismatch(ctx),
        scenario_unsupported_capability(ctx),
        scenario_command_not_found(ctx),
        scenario_repository_mismatch(ctx),
        scenario_stop_replay(ctx),
        scenario_payload_mismatch(ctx),
        scenario_resume(ctx),
        scenario_command_found(ctx),
        scenario_crash_between_commit_and_reply(ctx, harness_cmd),
        scenario_hold_lock(ctx, harness_cmd),
        scenario_status_during_lock(ctx, harness_cmd),
        scenario_budget_reads(ctx),
        scenario_budget_mutations(ctx),
        scenario_budget_attempts(ctx, harness_cmd),
        scenario_budget_export(ctx, harness_cmd),
        scenario_attempts_list_paging(ctx, harness_cmd),
        scenario_attempts_show(ctx, harness_cmd),
        scenario_attempts_not_found(ctx),
        scenario_contract_events(ctx, harness_cmd),
        scenario_snapshot_bounds(ctx),
        scenario_stop_before_claim_crash(ctx, harness_cmd),
        scenario_stop_after_claim_sigterm(ctx, harness_cmd),
        scenario_stop_during_starting(ctx, harness_cmd),
        scenario_resume_supersedes_stop(ctx, harness_cmd),
        scenario_stop_after_invalid(ctx),
        scenario_stop_after_restart(ctx, harness_cmd),
        scenario_next_issue_restart(ctx, harness_cmd),
        scenario_sealed_after_outcome(ctx, harness_cmd),
        scenario_export_torn_read(ctx, harness_cmd),
        scenario_halt_records_last_halt(ctx, harness_cmd),
        scenario_publication_pending_recovery(ctx, harness_cmd),
        scenario_handoff(ctx, harness_cmd),
        scenario_handoff_crash(ctx, harness_cmd),
        scenario_recovery_retry(ctx, harness_cmd),
        scenario_recovery_release(ctx, harness_cmd),
        scenario_errors_reset(ctx, harness_cmd),
        scenario_offline_reads(ctx, harness_cmd),
        scenario_offline_while_running(ctx, harness_cmd),
        scenario_queue_list(ctx, harness_cmd),
        scenario_queue_list_intake_closed(ctx, harness_cmd),
        scenario_queue_list_limit(ctx, harness_cmd),
        scenario_queue_list_invalid_limit(ctx),
        scenario_queue_list_offline(ctx),
        scenario_queue_list_unavailable(ctx, harness_cmd),
        scenario_queue_list_partial(ctx, harness_cmd),
        scenario_probe_queue_list(ctx, harness_cmd),
        scenario_probe_unsupported(ctx, harness_cmd),
        scenario_probe_writes_nothing(ctx, harness_cmd),
        scenario_probe_while_running(ctx, harness_cmd),
    ]


def apply_expect_fail(
    outcomes: Sequence[ScenarioOutcome],
    expect_fail: Sequence[str],
    *,
    require_all: bool = False,
) -> tuple[list[str], int]:
    """Render the report lines and the suite exit code.

    A listed scenario that fails becomes an expected failure and does not
    fail the run. A listed scenario that passes, does not run or does not
    exist is reported as unexpected and fails the run. With ``require_all``
    a scenario that does not run fails the run too.
    """
    expected = set(expect_fail)
    titles = {scenario.id: scenario.title for scenario in SCENARIOS}
    lines: list[str] = []
    failed = 0
    unexpected = 0
    for outcome in outcomes:
        scenario = titles.get(outcome.scenario_id, outcome.scenario_id)
        if outcome.status == "passed" and outcome.scenario_id in expected:
            lines.append(f"UNEXPECTED PASS {outcome.scenario_id}: {scenario}")
            unexpected += 1
        elif outcome.status == "failed" and outcome.scenario_id in expected:
            lines.append(f"EXPECTED FAIL {outcome.scenario_id}: {outcome.detail}")
        elif outcome.status == "passed":
            lines.append(f"PASS {outcome.scenario_id}: {scenario}")
        elif outcome.status == "failed":
            lines.append(f"FAIL {outcome.scenario_id}: {outcome.detail}")
            failed += 1
        else:
            reason = f": {outcome.detail}" if outcome.detail else ""
            lines.append(f"NOT RUN {outcome.scenario_id}: {scenario}{reason}")
            if require_all and outcome.scenario_id not in expected:
                failed += 1
            if outcome.scenario_id in expected:
                lines.append(
                    f"UNEXPECTED PASS {outcome.scenario_id}: listed in --expect-fail "
                    "but it did not fail"
                )
                unexpected += 1
    known = {outcome.scenario_id for outcome in outcomes}
    for missing in sorted(expected - known):
        lines.append(f"UNEXPECTED: --expect-fail {missing!r} matched no scenario")
        unexpected += 1
    exit_code = 0 if failed == 0 and unexpected == 0 else 1
    return lines, exit_code


def build_parser() -> argparse.ArgumentParser:
    """Build the suite command line."""
    parser = argparse.ArgumentParser(
        prog="producer-suite",
        description="Black-box producer scenarios over docker exec and the harness.",
    )
    parser.add_argument("--harness", required=True, help="harness executable")
    parser.add_argument("--docker", default="docker", help="docker executable")
    parser.add_argument(
        "--repository", default=DEFAULT_REPOSITORY, help="Target Repository for setup"
    )
    parser.add_argument(
        "--capabilities",
        default=",".join(DEFAULT_CAPABILITIES),
        help="comma-separated capabilities to request at setup",
    )
    parser.add_argument(
        "--expect-fail",
        action="append",
        default=[],
        help="scenario ID expected to fail (repeatable, comma-separated)",
    )
    parser.add_argument(
        "--require-all",
        action="store_true",
        help="fail the run when any scenario does not run",
    )
    parser.add_argument("--timeout", type=float, default=30.0, help="per-call timeout")
    return parser


def _parse_expect_fail(values: Sequence[str]) -> list[str]:
    wanted: list[str] = []
    for value in values:
        wanted.extend(piece.strip() for piece in value.split(",") if piece.strip())
    return wanted


def _context_from_setup(
    result: dict[str, Any],
    *,
    repository: str,
    capabilities: Sequence[str],
    docker: str,
    timeout: float,
) -> SuiteContext:
    """Build the suite context from a successful harness ``setup`` result."""
    raw_volumes = result.get("volumes", ())
    volumes = tuple(
        {"name": str(item.get("name", "")), "path": str(item.get("path", ""))}
        for item in raw_volumes
        if isinstance(item, dict)
    )
    return SuiteContext(
        container=str(result.get("container", "")),
        exec_user=str(result.get("exec_user", "")),
        repository=str(result.get("repository", repository)),
        capabilities=list(result.get("capabilities", capabilities)),
        docker=docker,
        timeout=timeout,
        image=str(result.get("image", "")),
        volumes=volumes,
    )


def _unstarted_outcomes(status: ScenarioStatus, detail: str) -> list[ScenarioOutcome]:
    return [ScenarioOutcome(scenario_id, status, detail) for scenario_id in UNSTARTED_SCENARIO_IDS]


def run_unstarted(
    harness_cmd: Sequence[str],
    *,
    repository: str,
    capabilities: Sequence[str],
    docker: str = "docker",
    timeout: float = 30.0,
) -> tuple[list[ScenarioOutcome], HarnessResult | None]:
    """Run the Unstarted Instance scenarios on an instance of their own.

    ``setup`` with ``started: false`` (harness protocol 1.3) creates the
    container and its fresh state volume without starting the engine. A
    harness that answers ``unsupported`` makes every Unstarted Instance
    scenario not run; a broken ``setup`` fails them. The instance is torn
    down afterwards; the ``teardown`` result is returned, or ``None`` when
    there was nothing to tear down.
    """
    setup = _call_harness(
        harness_cmd,
        "setup",
        {"repository": repository, "capabilities": list(capabilities), "started": False},
        timeout,
    )
    if setup.status == "unsupported":
        return _unstarted_outcomes(
            "not_run", f"harness cannot create an Unstarted Instance ({setup.detail})"
        ), None
    if setup.status != "ok" or setup.result is None:
        return _unstarted_outcomes(
            "failed", f"harness setup with started: false failed: {setup.detail}"
        ), None
    ctx = _context_from_setup(
        setup.result,
        repository=repository,
        capabilities=capabilities,
        docker=docker,
        timeout=timeout,
    )
    try:
        outcomes = [
            scenario_unstarted_offline_reads(ctx),
            scenario_unstarted_probe_queue_list(ctx),
            scenario_unstarted_start_identity(ctx, harness_cmd),
        ]
    finally:
        teardown = _call_harness(harness_cmd, "teardown", {}, timeout)
    return outcomes, teardown


def main(argv: Sequence[str] | None = None) -> int:
    """Set up, run every scenario, tear down and report.

    The Unstarted Instance scenarios run last, on a second instance that
    ``setup`` creates with ``started: false`` once the first is torn down.
    """
    args = build_parser().parse_args(argv)
    harness_cmd = [args.harness]
    capabilities = [piece.strip() for piece in args.capabilities.split(",") if piece.strip()]

    setup = _call_harness(
        harness_cmd,
        "setup",
        {"repository": args.repository, "capabilities": capabilities},
        args.timeout,
    )
    if setup.status != "ok" or setup.result is None:
        print(f"FAIL setup: {setup.detail}")
        return 1
    ctx = _context_from_setup(
        setup.result,
        repository=args.repository,
        capabilities=capabilities,
        docker=args.docker,
        timeout=args.timeout,
    )
    try:
        outcomes = run_all(ctx, harness_cmd)
    finally:
        teardown = _call_harness(harness_cmd, "teardown", {}, args.timeout)
    teardowns = [teardown]
    if teardown.status == "ok":
        unstarted, unstarted_teardown = run_unstarted(
            harness_cmd,
            repository=args.repository,
            capabilities=capabilities,
            docker=args.docker,
            timeout=args.timeout,
        )
        outcomes.extend(unstarted)
        if unstarted_teardown is not None:
            teardowns.append(unstarted_teardown)
    else:
        outcomes.extend(_unstarted_outcomes("not_run", "the first instance could not be torn down"))
    lines, exit_code = apply_expect_fail(
        outcomes, _parse_expect_fail(args.expect_fail), require_all=args.require_all
    )
    for line in lines:
        print(line)
    failed_teardowns = [result for result in teardowns if result.status != "ok"]
    for result in failed_teardowns:
        print(f"FAIL teardown: {result.detail}")
    if failed_teardowns:
        return 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
