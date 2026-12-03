"""Client part of the shared library: discovery and online invocation over Docker.

The consumer boundary is the ``docker`` executable: this module talks to
Docker only through the configurable ``docker`` CLI via subprocess (spec
sections 2 and 3.1). It never imports Docker SDKs and never shells out to
anything else.

Discovery lists containers carrying the contract label (running and stopped),
drops Compose one-off containers, reads the four discovery labels and detects
duplicate instance names. Addressing a duplicated name fails without touching
any container. Online invocation is exactly spec section 3.1
(``docker exec --user <exec-user> …``, no TTY, ``agentctl --contract 1 …``
with ``--contract`` first). Classification decides on ``error.code`` and falls
back to the exit code only when stdout is not a valid envelope (spec
section 4). A stopped instance is read through ``docker run`` instead: an
Offline Read (spec section 3.2) for the read-only part of the contract, and a
Probe (spec section 3.4) for its ``queue list``, whose environment values
reach Docker only through the ``docker run`` process environment.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import secrets
import subprocess
import tarfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeVar

from agent_operator_contract import CONTRACT_MAJOR, documents, shared

CONTRACT_LABEL = "io.github.lbacik.agent-operator.contract"
INSTANCE_LABEL = "io.github.lbacik.agent-operator.instance"
EXEC_USER_LABEL = "io.github.lbacik.agent-operator.exec-user"
BACKEND_LABEL = "io.github.lbacik.agent-operator.backend"
ONEOFF_LABEL = "com.docker.compose.oneoff"

AGENTCTL_PATH = "/usr/local/bin/agentctl"

DOCKER_ENV_VAR = "AGENTFLEET_DOCKER"
CONTEXT_ENV_VAR = "AGENTFLEET_CONTEXT"
DEFAULT_TIMEOUT = 10.0

CLIENT_CONTRACT = shared.CONTRACT_VERSION
"""The contract ``major.minor`` the client speaks, rendered into its error envelopes."""

MUTATION_TIMEOUT = 15.0
"""Default consumer timeout for mutations (spec section 3.3)."""

READ_TIMEOUT = 10.0
"""Default consumer timeout for ``identity``, ``status`` and ``command`` (spec section 3.3)."""

ATTEMPTS_LIST_TIMEOUT = 15.0
"""Default consumer timeout for ``attempts list`` (spec section 3.3)."""

ATTEMPTS_SHOW_TIMEOUT = 15.0
"""Default consumer timeout for ``attempts show`` (spec section 3.3)."""

ATTEMPTS_EXPORT_TIMEOUT = 30.0
"""Default consumer progress timeout for ``attempts export`` (spec section 3.3)."""

QUEUE_LIST_TIMEOUT = 30.0
"""Default consumer timeout for ``queue list`` (spec section 3.3, since 1.3)."""

MAX_MUTATION_ATTEMPTS = 3
"""Bounded retries for one ambiguous mutation call (spec section 8.4)."""

EXPORT_MAX_ATTEMPTS = 3
"""Bounded refetches of a torn export stream (spec section 11.3)."""

DEFAULT_MAX_ATTEMPTS = 3
"""Bounded retries for one idempotent call on a Transport Failure (spec section 4).

One configured number drives every retry loop: idempotent reads, discovery,
Offline Read target inspection and export refetch. Mutations keep their own
ambiguous-outcome retry with the same count.
"""

TRANSPORT_FAILURE_CODES = frozenset({"client.exec_failed", "client.docker_unavailable"})
"""Client error codes that end a call without a producer envelope (spec section 4)."""

EXPORT_CHUNK_SIZE = 65536
"""Read size for one streaming export chunk."""

MUTATION_RETRY_BACKOFF_BASE = 0.05
"""Base backoff in seconds between ambiguous mutation retries; doubled each time."""


def new_request_id() -> str:
    """Generate a mutation request ID before submission (spec section 6.2).

    The ID comes from a cryptographically secure source and matches the
    ``^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`` pattern. A caller-supplied ID
    passes through untouched instead: only generated IDs come from here.
    """
    return f"req-{secrets.token_hex(8)}"


def timeout_for(operation: str, override: float | None = None) -> float:
    """Return the consumer default timeout for one operation class (spec section 3.3).

    ``override`` wins when positive; otherwise reads carry 10 s, mutations and
    ``attempts list``/``attempts show`` carry 15 s, ``queue list`` carries
    30 s, and ``attempts export`` carries a 30 s progress bound. An
    unrecognized operation is treated as a mutation (the only caller is the
    mutation retry path), so it carries 15 s:
    a too-short timeout would manufacture ambiguous outcomes (spec §8.4).
    """
    if override is not None and override > 0:
        return override
    if operation in ("identity", "status", "command"):
        return READ_TIMEOUT
    if operation in ("attempts-list", "attempts-show", "attempts", "attempts_list"):
        return ATTEMPTS_LIST_TIMEOUT
    if operation in ("attempts-export", "attempts_export"):
        return ATTEMPTS_EXPORT_TIMEOUT
    if operation in ("queue-list", "queue_list"):
        return QUEUE_LIST_TIMEOUT
    return MUTATION_TIMEOUT


T = TypeVar("T")


def is_transport_failure(exc: BaseException) -> bool:
    """Decide whether ``exc`` is a Transport Failure: no producer envelope.

    Only ``client.exec_failed`` and ``client.docker_unavailable`` qualify, and
    only when retryable. Producer envelopes are never Transport Failures by
    this rule — including ``retryable: true`` ones like
    ``agent_unreachable`` — so they are relayed, never retried.
    """
    return isinstance(exc, ClientError) and exc.code in TRANSPORT_FAILURE_CODES and exc.retryable


def run_with_retry(
    func: Callable[[], T],
    *,
    max_attempts: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
    on_retry: Callable[[ClientError, int, int], None] | None = None,
    backoff_base: float = MUTATION_RETRY_BACKOFF_BASE,
) -> T:
    """Run ``func`` once, retrying a Transport Failure within the bound.

    A :class:`ClientError` that :func:`is_transport_failure` accepts is
    retried with backoff; any other exception — a definitive client error or
    a bug — propagates at once. Producer envelopes never reach this loop as
    exceptions (they are returned values at the call site), so they are never
    retried here. When every attempt is a Transport Failure, the last failure
    propagates unchanged. ``on_retry`` sees each retry as
    ``(error, next_attempt, total_attempts)``.
    """
    attempts = max_attempts if max_attempts is not None else DEFAULT_MAX_ATTEMPTS
    if attempts < 1:
        attempts = 1
    for attempt in range(1, attempts + 1):
        try:
            return func()
        except ClientError as exc:
            if not is_transport_failure(exc) or attempt >= attempts:
                raise
            if on_retry is not None:
                on_retry(exc, attempt + 1, attempts)
            sleep(backoff_base * (2.0 ** (attempt - 1)))
    raise AssertionError("unreachable retry loop")  # pragma: no cover


def is_ambiguous_envelope(envelope: dict[str, object]) -> bool:
    """Decide whether a mutation outcome is ambiguous (spec sections 4 and 8.4).

    ``agent_unreachable`` is always ambiguous; ``internal`` is ambiguous unless
    ``details.stored`` is ``false``. Every other envelope (success or a
    definitive refusal) is not ambiguous.
    """
    if envelope.get("ok") is True:
        return False
    error = envelope.get("error")
    if not isinstance(error, dict):
        return False
    code = error.get("code")
    if code == "agent_unreachable":
        return True
    if code == "internal":
        details = error.get("details")
        return not (isinstance(details, dict) and details.get("stored") is False)
    return False


class AmbiguousMutationError(Exception):
    """A mutation stayed ambiguous after the bounded retries (spec section 8.4).

    Carries the request ID so the operator can follow up with
    ``agentfleet command <instance> <request-id>`` instead of resubmitting.
    """

    def __init__(
        self,
        request_id: str,
        attempts: int,
        message: str,
        exit_code: int = 6,
        envelope: dict[str, object] | None = None,
    ) -> None:
        super().__init__(message)
        self.request_id = request_id
        self.attempts = attempts
        self.exit_code = exit_code
        self.envelope = envelope


def invoke_mutation_with_retry(
    docker: str,
    instance: Instance,
    agentctl_argv: list[str],
    request_id: str,
    timeout: float | None = None,
    max_attempts: int | None = None,
    backoff_base: float = MUTATION_RETRY_BACKOFF_BASE,
    sleep: Callable[[float], None] = time.sleep,
    *,
    context: str | None = None,
) -> tuple[ExecResult, dict[str, object]]:
    """Run one mutation, retrying ambiguous outcomes with the same ID and payload.

    The same ``agentctl_argv`` (same request ID and payload) is resent a
    bounded number of times with backoff inside this call. An outcome is
    ambiguous when the exec fails without a producer envelope (timeout or
    Docker exit 125-127, surfaced as :class:`ExecFailedError`) or when the
    envelope is ``agent_unreachable`` or ``internal`` without
    ``details.stored: false``. ``internal`` with ``details.stored: false``
    and every other envelope are definitive and return at once. When the
    retries are exhausted, raises :class:`AmbiguousMutationError` carrying the
    request ID.
    """
    operation = agentctl_argv[0] if agentctl_argv else "mutation"
    effective_timeout = timeout_for(operation, timeout)
    attempts = max_attempts if max_attempts is not None else MAX_MUTATION_ATTEMPTS
    if attempts < 1:
        attempts = 1
    for attempt in range(1, attempts + 1):
        try:
            exec_result = invoke(
                docker, instance, agentctl_argv, timeout=effective_timeout, context=context
            )
            envelope = interpret(exec_result)
        except ExecFailedError as exc:
            if attempt < attempts:
                sleep(backoff_base * (2.0 ** (attempt - 1)))
                continue
            raise AmbiguousMutationError(
                request_id, attempts, str(exc), exit_code=exc.exit_code
            ) from exc
        if envelope.get("ok") is True or not is_ambiguous_envelope(envelope):
            return exec_result, envelope
        if attempt < attempts:
            sleep(backoff_base * (2.0 ** (attempt - 1)))
            continue
        message_obj = envelope.get("error")
        message = (
            str(message_obj.get("message"))
            if isinstance(message_obj, dict) and isinstance(message_obj.get("message"), str)
            else "mutation outcome is ambiguous"
        )
        raise AmbiguousMutationError(
            request_id,
            attempts,
            message,
            exit_code=exec_result.exit_code,
            envelope=envelope,
        )
    raise AssertionError("unreachable mutation retry loop")  # pragma: no cover


def ensure_mutation_allowed(
    identity: dict[str, Any], capability: str | None, *, what: str = "mutation"
) -> None:
    """Refuse an operation locally when the identity forbids it (spec section 5).

    ``identity`` is the ``result`` of an ``ok:true`` identity reply. Raises
    :class:`ClientError` without touching the instance further when the
    reported contract major is not ours (``client.contract_mismatch``) or when
    the required capability is not advertised
    (``client.unsupported_capability``). Every mutation goes through it, and
    so does a capability-gated read such as ``queue list``; ``what`` names the
    refused call in the message.
    """
    contract = identity.get("contract")
    major = contract.get("major") if isinstance(contract, dict) else None
    if major != CONTRACT_MAJOR:
        raise ClientError(
            "client.contract_mismatch",
            f"instance speaks contract major {major!r}, this client speaks {CONTRACT_MAJOR}",
        )
    if capability is not None:
        capabilities = identity.get("capabilities")
        advertised = set(capabilities) if isinstance(capabilities, list) else set()
        if capability not in advertised:
            raise ClientError(
                "client.unsupported_capability",
                f"instance does not advertise {capability!r}; refusing the {what}",
            )


@dataclass(frozen=True)
class Instance:
    """One Fleet member from discovery: labels plus container state."""

    name: str
    container_id: str
    backend: str
    contract: str
    exec_user: str
    state: str


@dataclass(frozen=True)
class Fleet:
    """The discoverable Fleet: members plus the duplicated instance names."""

    instances: tuple[Instance, ...]
    duplicates: frozenset[str]


@dataclass(frozen=True)
class VolumeMount:
    """One durable mount of a container, re-mounted read-only for Offline Read."""

    kind: str
    """``"volume"`` or ``"bind"`` (spec section 12 covers both)."""

    source: str
    """The volume name or the host path to re-mount."""

    destination: str
    """The in-container path, kept identical for the Offline Read."""


@dataclass(frozen=True)
class OfflineTarget:
    """Where one Offline Read runs: the stopped container's image and mounts.

    Built from a fresh ``docker inspect`` of the stopped container (spec
    sections 3.2 and 12): the image ID, every volume and bind mount at the
    same destination, and the exec user.
    """

    image: str
    mounts: tuple[VolumeMount, ...]
    exec_user: str


PROBE_CLI_ENVIRONMENT = frozenset({"PATH", "HOME"})
"""Variables the Docker CLI reads itself; a Probe leaves them out (spec section 3.4)."""

PROBE_CLI_ENVIRONMENT_PREFIXES = ("DOCKER_", "LD_", "DYLD_")
"""Prefixes of further names a Probe leaves out (spec section 3.4).

``DOCKER_*`` selects the daemon, config and TLS material of the CLI, and the
loader names change the code the CLI process runs. Together with
:data:`PROBE_CLI_ENVIRONMENT` they keep the host's value in the ``docker run``
process, and the Probe gets the image's own value of such a variable instead.
Other names, such as proxy or TLS variables, still reach the CLI process too:
the exclusions narrow, not close, what the container's environment can change
about the host's CLI.
"""


@dataclass(frozen=True)
class ProbeTarget:
    """Where one Probe runs: everything ``docker inspect`` says about the container.

    Built from a fresh ``docker inspect`` of the stopped container (spec
    sections 3.4 and 12.2): the image ID, the mounts of an Offline Read, the
    exec user, the networks, the environment and the command arguments. The
    environment carries values such as tracker credentials: it is never shown
    in ``repr`` and reaches Docker only through :func:`probe_environment`.
    """

    image: str
    mounts: tuple[VolumeMount, ...]
    exec_user: str
    networks: tuple[str, ...]
    command: tuple[str, ...]
    environment: tuple[tuple[str, str], ...] = field(repr=False)
    """``(name, value)`` pairs in ``Config.Env`` order, the last value of a name winning."""


class ClientError(Exception):
    """An agentfleet client failure with a ``client.`` code and exit class."""

    def __init__(self, code: str, message: str) -> None:
        table = documents.client_table()
        entry = table.get(code, {})
        self.code = code
        self.message = message
        self.exit_code = int(entry.get("exit_code", 7))
        retryable = entry.get("retryable", False)
        self.retryable = retryable is True
        super().__init__(message)

    def document(self, details: dict[str, object] | None = None) -> dict[str, object]:
        """Render this failure as an envelope-shaped document."""
        error: dict[str, object] = {
            "code": self.code,
            "message": self.message,
            "retryable": self.retryable,
        }
        if details is not None:
            error["details"] = details
        return {"contract": CLIENT_CONTRACT, "ok": False, "error": error}


class UnknownInstanceError(ClientError):
    """No Fleet member carries the requested instance name."""

    def __init__(self, name: str) -> None:
        super().__init__("client.unknown_instance", f"no instance named {name!r} in the Fleet")
        self.name = name


class DuplicateInstanceError(ClientError):
    """More than one container carries the requested instance name."""

    def __init__(self, name: str, count: int) -> None:
        super().__init__(
            "client.duplicate_instance",
            f"instance name {name!r} is duplicated across {count} containers; refusing",
        )
        self.name = name


class InstanceStoppedError(ClientError):
    """A mutation was addressed to a stopped instance.

    Mutations are never sent to a stopped instance (spec section 12); the
    caller should read it offline, or probe its ``queue list``, instead.
    """

    def __init__(self, name: str) -> None:
        super().__init__(
            "client.instance_stopped",
            f"instance {name!r} is stopped; mutations are never sent to a stopped instance",
        )
        self.name = name


class InstanceRunningError(ClientError):
    """An Offline Read or a Probe was addressed to a running container.

    The consumer must never start either while the container runs or may
    run (spec section 12); a live engine owns the volume. ``what`` names the
    refused read in the message.
    """

    def __init__(self, name: str, what: str = "an Offline Read") -> None:
        super().__init__(
            "client.instance_running",
            f"container for instance {name!r} is still running; "
            f"refusing {what} of a running container",
        )
        self.name = name


class DockerUnavailableError(ClientError):
    """The docker CLI could not be run or the daemon did not answer."""

    def __init__(self, detail: str) -> None:
        super().__init__("client.docker_unavailable", f"docker unavailable: {detail}")


class ExecFailedError(ClientError):
    """``docker exec`` produced no producer envelope."""

    def __init__(self, detail: str) -> None:
        super().__init__("client.exec_failed", f"docker exec failed: {detail}")


class MalformedStdoutError(ClientError):
    """The producer's stdout was not a coherent envelope."""

    def __init__(self, detail: str) -> None:
        super().__init__("client.malformed_stdout", f"malformed producer stdout: {detail}")


def docker_bin(configured: str | None = None) -> str:
    """Return the docker executable: explicit flag, env, then ``docker``."""
    if configured:
        return configured
    env = os.environ.get(DOCKER_ENV_VAR)
    if env:
        return env
    return "docker"


def docker_context(configured: str | None = None) -> str | None:
    """Return the Docker context: explicit flag, env, then unset.

    An empty flag value or an empty ``AGENTFLEET_CONTEXT`` counts as unset,
    matching how :func:`docker_bin` treats an empty ``AGENTFLEET_DOCKER``.
    When unset, the Docker CLI decides the daemon itself.
    """
    if configured:
        return configured
    env = os.environ.get(CONTEXT_ENV_VAR)
    if env:
        return env
    return None


def _context_prefix(context: str | None) -> list[str]:
    """Return the global Docker argv prefix selecting ``context``."""
    if context:
        return ["--context", context]
    return []


def _run_docker(
    docker: str,
    args: list[str],
    timeout: float,
    context: str | None = None,
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(
            [docker, *_context_prefix(context), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=timeout,
            check=False,
            env=env,
        )
    except FileNotFoundError as exc:
        raise DockerUnavailableError(f"cannot run {docker!r}: {exc.strerror or exc}") from exc
    except OSError as exc:
        raise DockerUnavailableError(f"cannot run {docker!r}: {exc}") from exc
    except subprocess.TimeoutExpired as exc:
        raise ExecFailedError(f"timed out after {timeout}s") from exc


def _labels_of(entry: dict[str, object]) -> dict[str, str]:
    config = entry.get("Config")
    labels: object = None
    if isinstance(config, dict):
        labels = config.get("Labels")
    if not isinstance(labels, dict):
        raw = entry.get("Labels")
        labels = raw if isinstance(raw, dict) else {}
    result: dict[str, str] = {}
    for key, value in labels.items():
        if isinstance(key, str) and isinstance(value, str):
            result[key] = value
    return result


def _state_of(entry: dict[str, object], container_id: str) -> str:
    state = entry.get("State")
    if isinstance(state, dict):
        status = state.get("Status")
        if isinstance(status, str) and status:
            return status
        running = state.get("Running")
        if running is True:
            return "running"
        if running is False:
            return "exited"
    return "unknown:" + container_id[:12]


def discover(docker: str, timeout: float = DEFAULT_TIMEOUT, *, context: str | None = None) -> Fleet:
    """List the Fleet through ``docker ps`` and ``docker inspect``.

    Only containers carrying the contract label are members; Compose one-off
    containers are dropped even when labelled. Containers missing any of the
    four discovery labels, or carrying an invalid instance name or a
    non-numeric contract major, are skipped.
    """
    ps = _run_docker(
        docker,
        ["ps", "-a", "--filter", f"label={CONTRACT_LABEL}", "--format", "{{.ID}}"],
        timeout,
        context=context,
    )
    if ps.returncode != 0:
        raise DockerUnavailableError(
            f"docker ps exited {ps.returncode}: {ps.stderr.decode('utf-8', 'replace').strip()}"
        )
    ids = [
        line.strip() for line in ps.stdout.decode("utf-8", "replace").splitlines() if line.strip()
    ]
    if not ids:
        return Fleet(instances=(), duplicates=frozenset())
    inspect = _run_docker(docker, ["inspect", *ids], timeout, context=context)
    if inspect.returncode != 0:
        raise DockerUnavailableError(
            f"docker inspect exited {inspect.returncode}: "
            f"{inspect.stderr.decode('utf-8', 'replace').strip()}"
        )
    try:
        entries = json.loads(inspect.stdout.decode("utf-8", "replace"))
    except ValueError as exc:
        raise DockerUnavailableError(f"docker inspect output is not JSON: {exc}") from exc
    if not isinstance(entries, list):
        raise DockerUnavailableError("docker inspect output is not an array")
    instances: list[Instance] = []
    for entry, fallback_id in zip(entries, ids, strict=False):
        if not isinstance(entry, dict):
            continue
        container_id = entry.get("Id")
        if not isinstance(container_id, str) or not container_id:
            container_id = fallback_id
        labels = _labels_of(entry)
        oneoff = labels.get(ONEOFF_LABEL, "")
        if isinstance(oneoff, str) and oneoff.lower() == "true":
            continue
        contract = labels.get(CONTRACT_LABEL, "")
        name = labels.get(INSTANCE_LABEL, "")
        backend = labels.get(BACKEND_LABEL, "")
        exec_user = labels.get(EXEC_USER_LABEL, "")
        if not contract or not name or not backend or not exec_user:
            continue
        if documents.validate_instance_name(name) != []:
            continue
        if not contract.isascii() or not contract.isdigit():
            continue
        instances.append(
            Instance(
                name=name,
                container_id=container_id,
                backend=backend,
                contract=contract,
                exec_user=exec_user,
                state=_state_of(entry, container_id),
            )
        )
    counts: dict[str, int] = {}
    for instance in instances:
        counts[instance.name] = counts.get(instance.name, 0) + 1
    duplicates = frozenset(name for name, count in counts.items() if count > 1)
    ordered = tuple(sorted(instances, key=lambda item: (item.name, item.container_id)))
    return Fleet(instances=ordered, duplicates=duplicates)


def resolve(fleet: Fleet, name: str) -> Instance:
    """Address one instance by name; duplicates fail without touching a container."""
    matches = [item for item in fleet.instances if item.name == name]
    if not matches:
        raise UnknownInstanceError(name)
    if len(matches) > 1 or name in fleet.duplicates:
        raise DuplicateInstanceError(name, len(matches))
    return matches[0]


_STOPPED_STATUSES = frozenset({"created", "dead", "exited"})
"""Docker container statuses with no live engine (spec section 12).

Any other status (``paused``, ``restarting``, ``removing``, or an
unrecognized value) keeps the Offline Read refused: the engine may still
own the volume.
"""


def _entry_is_running(entry: dict[str, Any]) -> bool:
    """Decide liveness from one ``docker inspect`` entry; unknown means running.

    The consumer must never read a maybe-running container offline (spec
    section 12), so an entry without a readable ``State`` refuses the
    Offline Read. Only an explicitly stopped status (created, exited, dead)
    with no live or paused engine is read offline.
    """
    state = entry.get("State")
    if not isinstance(state, dict):
        return True
    if state.get("Running") is True:
        return True
    if state.get("Paused") is True:
        return True
    status = state.get("Status")
    if isinstance(status, str) and status:
        return status not in _STOPPED_STATUSES
    return state.get("Running") is not False


def _mounts_of(entry: dict[str, Any]) -> tuple[VolumeMount, ...]:
    """Read the durable mounts of one ``docker inspect`` entry.

    Every volume and bind mount is kept with its in-container destination so
    the Offline Read re-mounts it read-only at the same path (spec section
    3.2); ephemeral mount types carry no durable state and are skipped.
    """
    raw = entry.get("Mounts")
    if not isinstance(raw, list):
        return ()
    mounts: list[VolumeMount] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        kind = str(item.get("Type", "")).lower()
        destination = item.get("Destination")
        if not isinstance(destination, str) or not destination:
            continue
        if kind == "volume":
            name = item.get("Name")
            source = name if isinstance(name, str) and name else item.get("Source")
            if not isinstance(source, str) or not source:
                continue
            mounts.append(VolumeMount("volume", source, destination))
        elif kind == "bind":
            source = item.get("Source")
            if not isinstance(source, str) or not source:
                continue
            mounts.append(VolumeMount("bind", source, destination))
    return tuple(mounts)


def _inspect_entry(
    docker: str, instance: Instance, timeout: float, context: str | None
) -> dict[str, Any]:
    """Return a fresh ``docker inspect`` entry of the instance's container."""
    completed = _run_docker(docker, ["inspect", instance.container_id], timeout, context=context)
    if completed.returncode != 0:
        raise DockerUnavailableError(
            f"docker inspect exited {completed.returncode}: "
            f"{completed.stderr.decode('utf-8', 'replace').strip()}"
        )
    try:
        entries = json.loads(completed.stdout.decode("utf-8", "replace"))
    except ValueError as exc:
        raise DockerUnavailableError(f"docker inspect output is not JSON: {exc}") from exc
    if not isinstance(entries, list) or not entries or not isinstance(entries[0], dict):
        raise DockerUnavailableError("docker inspect output is not an array")
    entry: dict[str, Any] = entries[0]
    return entry


def _image_of(entry: dict[str, Any], name: str) -> str:
    image = entry.get("Image")
    if not isinstance(image, str) or not image:
        raise DockerUnavailableError(f"docker inspect has no image for instance {name!r}")
    return image


def inspect_offline_target(
    docker: str,
    instance: Instance,
    timeout: float = DEFAULT_TIMEOUT,
    *,
    context: str | None = None,
) -> OfflineTarget:
    """Build the Offline Read target from a fresh ``docker inspect``.

    The container is re-inspected (spec section 12): a running container
    refuses with :class:`InstanceRunningError` and nothing is started. The
    returned target carries the image ID, every volume and bind mount and
    the exec user for the ``docker run`` argv.
    """
    entry = _inspect_entry(docker, instance, timeout, context)
    if _entry_is_running(entry):
        raise InstanceRunningError(instance.name)
    return OfflineTarget(
        image=_image_of(entry, instance.name),
        mounts=_mounts_of(entry),
        exec_user=instance.exec_user,
    )


def offline_docker_argv(target: OfflineTarget, agentctl_argv: Sequence[str]) -> list[str]:
    """Build the ``docker run`` argv for one Offline Read (spec section 3.2).

    The stopped container's image runs removed (``--rm``) with no network,
    every volume and bind mount re-mounted read-only at the same destination,
    and ``agentctl --contract <major> --offline`` as the entrypoint command.
    No TTY is allocated (no ``-t``/``--tty``/``-i``) and stdin is not used.
    """
    argv = ["run", "--rm", "--network", "none", "--user", target.exec_user]
    for mount in target.mounts:
        argv += [
            "--mount",
            f"type={mount.kind},src={mount.source},dst={mount.destination},readonly",
        ]
    argv += [
        "--entrypoint",
        AGENTCTL_PATH,
        target.image,
        "--contract",
        str(CONTRACT_MAJOR),
        "--offline",
        *agentctl_argv,
    ]
    return argv


def invoke_offline(
    docker: str,
    target: OfflineTarget,
    agentctl_argv: list[str],
    timeout: float = DEFAULT_TIMEOUT,
    *,
    context: str | None = None,
) -> ExecResult:
    """Run one Offline Read exactly as spec section 3.2.

    The agentctl argv carries the read operation (``--offline`` is inserted
    by :func:`offline_docker_argv`); the reply is interpreted with
    :func:`interpret` exactly like an online read.
    """
    completed = _run_docker(
        docker, offline_docker_argv(target, agentctl_argv), timeout, context=context
    )
    return ExecResult(
        exit_code=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )


def _networks_of(entry: dict[str, Any]) -> tuple[str, ...]:
    """Every network the container is attached to (spec section 3.4).

    ``NetworkSettings.Networks`` names them; a container without that map
    (for example ``--network container:<id>``) falls back to its
    ``HostConfig.NetworkMode``. With neither, Docker's default applies.
    """
    settings = entry.get("NetworkSettings")
    networks = settings.get("Networks") if isinstance(settings, dict) else None
    if isinstance(networks, dict):
        names = tuple(name for name in networks if isinstance(name, str) and name)
        if names:
            return names
    host_config = entry.get("HostConfig")
    mode = host_config.get("NetworkMode") if isinstance(host_config, dict) else None
    if isinstance(mode, str) and mode and mode != "default":
        return (mode,)
    return ()


def _environment_of(entry: dict[str, Any]) -> tuple[tuple[str, str], ...]:
    """The container's ``Config.Env`` as ``(name, value)`` pairs for a Probe.

    A repeated name keeps its first position and its last value, as Docker
    does. An entry without ``=`` carries no value and is skipped, and so is
    every name in :data:`PROBE_CLI_ENVIRONMENT` or with a prefix in
    :data:`PROBE_CLI_ENVIRONMENT_PREFIXES`, which keeps the host's value in
    the ``docker run`` process.
    """
    config = entry.get("Config")
    raw = config.get("Env") if isinstance(config, dict) else None
    if not isinstance(raw, list):
        return ()
    values: dict[str, str] = {}
    for item in raw:
        if not isinstance(item, str) or "=" not in item or "\0" in item:
            continue
        name, value = item.split("=", 1)
        if (
            not name
            or name in PROBE_CLI_ENVIRONMENT
            or name.startswith(PROBE_CLI_ENVIRONMENT_PREFIXES)
        ):
            continue
        values[name] = value
    return tuple(values.items())


def _command_of(entry: dict[str, Any]) -> tuple[str, ...]:
    """The container's command arguments (``Config.Cmd``), empty when unset."""
    config = entry.get("Config")
    raw = config.get("Cmd") if isinstance(config, dict) else None
    if not isinstance(raw, list):
        return ()
    return tuple(item for item in raw if isinstance(item, str))


def probe_target_from_inspect(
    entry: dict[str, Any], *, name: str, exec_user: str, allow_running: bool = False
) -> ProbeTarget:
    """Build a Probe target from one ``docker inspect`` entry (spec section 3.4).

    The entry must show a stopped container: a running, paused or unreadable
    state refuses with :class:`InstanceRunningError` (spec section 12.2).
    ``allow_running`` skips that check only for the producer suite, which
    probes a running container on purpose to see the producer refuse.
    """
    if not allow_running and _entry_is_running(entry):
        raise InstanceRunningError(name, "a Probe")
    return ProbeTarget(
        image=_image_of(entry, name),
        mounts=_mounts_of(entry),
        exec_user=exec_user,
        networks=_networks_of(entry),
        command=_command_of(entry),
        environment=_environment_of(entry),
    )


def inspect_probe_target(
    docker: str,
    instance: Instance,
    timeout: float = DEFAULT_TIMEOUT,
    *,
    context: str | None = None,
) -> ProbeTarget:
    """Build the Probe target from a fresh ``docker inspect``, right before the Probe.

    Like :func:`inspect_offline_target`, a container that runs, or whose
    state cannot be read, refuses with :class:`InstanceRunningError` and
    nothing is started.
    """
    entry = _inspect_entry(docker, instance, timeout, context)
    return probe_target_from_inspect(entry, name=instance.name, exec_user=instance.exec_user)


def probe_docker_argv(target: ProbeTarget, agentctl_argv: Sequence[str]) -> list[str]:
    """Build the ``docker run`` argv for one Probe (spec section 3.4).

    The stopped container's image runs removed (``--rm``) as the exec user,
    on every network of the container, with ``-e <NAME>`` (never a value)
    for each variable of its environment, the Offline Read mounts read-only,
    and ``agentctl --contract <major> --probe <agentctl_argv> --`` followed
    by the container's command arguments. No TTY, no stdin.
    """
    argv = ["run", "--rm", "--user", target.exec_user]
    for network in target.networks:
        argv += ["--network", network]
    for name, _ in target.environment:
        argv += ["-e", name]
    for mount in target.mounts:
        argv += [
            "--mount",
            f"type={mount.kind},src={mount.source},dst={mount.destination},readonly",
        ]
    argv += [
        "--entrypoint",
        AGENTCTL_PATH,
        target.image,
        "--contract",
        str(CONTRACT_MAJOR),
        "--probe",
        *agentctl_argv,
        "--",
        *target.command,
    ]
    return argv


def probe_environment(target: ProbeTarget, base: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return the ``docker run`` process environment for one Probe (spec section 13).

    ``base`` (default: this process's environment) plus every variable of
    the container's environment, which ``-e <NAME>`` hands to the Probe.
    """
    env = dict(os.environ if base is None else base)
    env.update(target.environment)
    return env


def invoke_probe(
    docker: str,
    target: ProbeTarget,
    agentctl_argv: list[str],
    timeout: float = QUEUE_LIST_TIMEOUT,
    *,
    context: str | None = None,
) -> ExecResult:
    """Run one Probe exactly as spec section 3.4; ``timeout`` bounds the whole call.

    The reply is interpreted with :func:`interpret` like any other read.
    """
    completed = _run_docker(
        docker,
        probe_docker_argv(target, agentctl_argv),
        timeout,
        context=context,
        env=probe_environment(target),
    )
    return ExecResult(
        exit_code=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )


@dataclass(frozen=True)
class ExecResult:
    """The raw outcome of one Docker invocation.

    That is ``docker exec`` online, or the ``docker run`` of an Offline Read
    or a Probe.
    """

    exit_code: int
    stdout: bytes
    stderr: bytes


def invoke(
    docker: str,
    instance: Instance,
    agentctl_argv: list[str],
    timeout: float = DEFAULT_TIMEOUT,
    *,
    context: str | None = None,
) -> ExecResult:
    """Run one online operation exactly as spec section 3.1.

    No TTY is allocated (no ``-t``/``--tty``/``-i``), stdin is not used, and
    ``--contract <major>`` is the first ``agentctl`` argument.
    """
    argv = [
        "exec",
        "--user",
        instance.exec_user,
        instance.container_id,
        AGENTCTL_PATH,
        "--contract",
        str(CONTRACT_MAJOR),
        *agentctl_argv,
    ]
    completed = _run_docker(docker, argv, timeout, context=context)
    return ExecResult(
        exit_code=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )


def interpret(exec_result: ExecResult) -> dict[str, object]:
    """Decide on ``error.code``; use the exit code only for malformed stdout.

    Returns the parsed envelope when stdout is a coherent producer answer
    (valid envelope whose exit code matches its ``error.code`` class).
    Raises :class:`MalformedStdoutError` or :class:`ExecFailedError` when
    stdout cannot be trusted: transport failures (``docker exec`` exits
    125-127) become ``client.exec_failed``; any other incoherent stdout
    becomes ``client.malformed_stdout``.
    """
    try:
        doc = json.loads(exec_result.stdout.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        if 125 <= exec_result.exit_code <= 127:
            raise ExecFailedError(
                f"docker exec exited {exec_result.exit_code} without an envelope"
            ) from exc
        raise MalformedStdoutError(f"stdout is not JSON: {exc}") from exc
    if not isinstance(doc, dict) or documents.validate_envelope(doc) != []:
        if 125 <= exec_result.exit_code <= 127:
            raise ExecFailedError(f"docker exec exited {exec_result.exit_code} without an envelope")
        raise MalformedStdoutError("stdout is not a valid envelope")
    contract = doc.get("contract")
    major = documents.contract_major_of(contract)
    if major != str(CONTRACT_MAJOR):
        if 125 <= exec_result.exit_code <= 127:
            raise ExecFailedError(
                f"docker exec exited {exec_result.exit_code} without a coherent envelope"
            )
        raise MalformedStdoutError(f"envelope contract {contract!r} is not major {CONTRACT_MAJOR}")
    table = documents.error_table()
    if doc["ok"] is True:
        if exec_result.exit_code != 0:
            raise MalformedStdoutError(f"ok:true with exit code {exec_result.exit_code}")
        return doc
    code = doc["error"]["code"]
    entry = table.get(code)
    if not isinstance(entry, dict) or exec_result.exit_code != entry.get("exit_code"):
        raise MalformedStdoutError(
            f"error.code {code!r} contradicts exit code {exec_result.exit_code}"
        )
    return doc


class ExportProducerError(Exception):
    """``attempts export`` failed before streaming started: relay the producer.

    The producer answered with an ``ok:false`` envelope (for example
    ``not_found`` for an unknown attempt or path) before any tar bytes were
    sent. The consumer relays the envelope and its exit code instead of
    reporting a client failure.
    """

    def __init__(self, envelope: dict[str, object], exit_code: int) -> None:
        super().__init__(f"export failed: {envelope}")
        self.envelope = envelope
        self.exit_code = exit_code


class TornExportError(ClientError):
    """An export stayed torn after the bounded refetch (spec section 11.3).

    Streamed file bytes did not match the manifest ``sha256`` on every
    attempt, so the output was discarded. The archive is unsealed and moving;
    the export may be retried.
    """

    def __init__(self, attempt_id: str, attempts: int, detail: str) -> None:
        super().__init__(
            "client.export_torn",
            f"export of attempt {attempt_id!r} is torn after {attempts} attempts: {detail}",
        )
        self.attempt_id = attempt_id
        self.attempts = attempts
        self.detail = detail


def _popen(
    docker: str,
    instance: Instance,
    agentctl_argv: list[str],
    context: str | None = None,
) -> subprocess.Popen[bytes]:
    """Start ``agentctl`` with piped stdout exactly as spec section 3.1."""
    argv = [
        "exec",
        "--user",
        instance.exec_user,
        instance.container_id,
        AGENTCTL_PATH,
        "--contract",
        str(CONTRACT_MAJOR),
        *agentctl_argv,
    ]
    try:
        return subprocess.Popen(
            [docker, *_context_prefix(context), *argv],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise DockerUnavailableError(f"cannot run {docker!r}: {exc.strerror or exc}") from exc
    except OSError as exc:
        raise DockerUnavailableError(f"cannot run {docker!r}: {exc}") from exc


def _drain_with_progress(proc: subprocess.Popen[bytes], timeout: float) -> tuple[bytes, bytes]:
    """Read a streaming export to EOF; stall past ``timeout`` without bytes.

    Every chunk received restarts the progress deadline, so a slow producer
    keeps streaming while a stalled one trips ``client.exec_failed``. Stderr
    is drained alongside stdout so diagnostics can never block the stream.
    """
    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    stdout_done = threading.Event()
    stderr_done = threading.Event()

    def _read_stdout() -> None:
        try:
            stream = proc.stdout
            if stream is None:
                return
            while True:
                data = stream.read(EXPORT_CHUNK_SIZE)
                if not data:
                    return
                stdout_chunks.append(data)
        except (OSError, ValueError):
            return
        finally:
            stdout_done.set()

    def _read_stderr() -> None:
        try:
            stream = proc.stderr
            if stream is None:
                return
            while True:
                data = stream.read(EXPORT_CHUNK_SIZE)
                if not data:
                    return
                stderr_chunks.append(data)
        except (OSError, ValueError):
            return
        finally:
            stderr_done.set()

    stdout_reader = threading.Thread(target=_read_stdout, daemon=True)
    stderr_reader = threading.Thread(target=_read_stderr, daemon=True)
    stdout_reader.start()
    stderr_reader.start()
    seen = 0
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        stdout_done.wait(max(0.0, remaining))
        if len(stdout_chunks) != seen:
            seen = len(stdout_chunks)
            deadline = time.monotonic() + timeout
            continue
        if stdout_done.is_set():
            break
        proc.kill()
        stdout_reader.join(timeout=10.0)
        stderr_reader.join(timeout=10.0)
        with contextlib.suppress(OSError, ValueError, subprocess.TimeoutExpired):
            proc.wait(timeout=10.0)
        raise ExecFailedError(f"export stalled: no bytes for {timeout:g}s")
    stdout_reader.join(timeout=10.0)
    stderr_reader.join(timeout=10.0)
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        raise ExecFailedError(f"export did not finish within {timeout:g}s") from exc
    return b"".join(stdout_chunks), b"".join(stderr_chunks)


def _parse_export_envelope(data: bytes) -> dict[str, object] | None:
    """Return the producer envelope when ``data`` is one, else ``None``."""
    try:
        doc = json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(doc, dict) or documents.validate_envelope(doc) != []:
        return None
    return doc


def _verify_export_stream(data: bytes, attempt_id: str) -> tuple[dict[str, object], str | None]:
    """Check a drained export tar; return its manifest and any torn detail.

    Structural failures (an unreadable tar, a missing or invalid
    ``manifest.json``) raise :class:`MalformedStdoutError`: the producer is
    at fault deterministically. A file whose size or ``sha256`` does not
    match its manifest entry is a torn read of an unsealed archive, returned
    as a detail string so the caller can refetch within its bound.
    """
    members: dict[str, bytes] = {}
    order: list[str] = []
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            for member in archive:
                extracted = archive.extractfile(member)
                order.append(member.name)
                members[member.name] = extracted.read() if extracted is not None else b""
    except (tarfile.TarError, OSError, EOFError) as exc:
        raise MalformedStdoutError(f"export is not a readable tar stream: {exc}") from exc
    if not order or order[0] != "manifest.json":
        raise MalformedStdoutError(f"export must start with manifest.json, got {order[:1]!r}")
    try:
        manifest = json.loads(members["manifest.json"])
    except ValueError as exc:
        raise MalformedStdoutError("export manifest.json is not valid JSON") from exc
    if not isinstance(manifest, dict):
        raise MalformedStdoutError("export manifest.json must be an object")
    problems = documents.validate_export_manifest(manifest)
    if problems:
        raise MalformedStdoutError(f"export manifest.json is invalid: {problems[0]}")
    attempt = manifest.get("attempt")
    if not isinstance(attempt, dict) or attempt.get("attempt_id") != attempt_id:
        raise MalformedStdoutError(f"export manifest is not for attempt {attempt_id!r}")
    entries = manifest.get("files")
    assert isinstance(entries, list)
    for entry in entries:
        assert isinstance(entry, dict)
        content = members.get(str(entry["path"]))
        if content is None:
            raise MalformedStdoutError(
                f"export manifest lists {entry['path']!r} but the tar lacks it"
            )
        if len(content) != entry["size"] or hashlib.sha256(content).hexdigest() != entry["sha256"]:
            return manifest, (f"export file {entry['path']!r} does not match its manifest sha256")
    return manifest, None


def _popen_offline(
    docker: str,
    target: OfflineTarget,
    agentctl_argv: list[str],
    context: str | None = None,
) -> subprocess.Popen[bytes]:
    """Start an offline ``attempts export`` with piped stdout (spec section 3.2)."""
    try:
        return subprocess.Popen(
            [docker, *_context_prefix(context), *offline_docker_argv(target, agentctl_argv)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise DockerUnavailableError(f"cannot run {docker!r}: {exc.strerror or exc}") from exc
    except OSError as exc:
        raise DockerUnavailableError(f"cannot run {docker!r}: {exc}") from exc


def _drain_verified_export(
    make_proc: Callable[[], subprocess.Popen[bytes]],
    attempt_id: str,
    effective_timeout: float,
    attempts: int,
    *,
    on_retry: Callable[[ClientError, int, int], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[dict[str, object], bytes]:
    """Drain one export tar per attempt with refetch; return manifest and bytes.

    Every drained tar is verified (size and ``sha256`` against its manifest)
    before it is trusted; a torn read of an unsealed archive is fetched again
    within the bound, as is a Transport Failure (a stall, a timeout, or Docker
    exit 125-127 with no envelope). An envelope answered before streaming
    starts (for example ``not_found``) raises :class:`ExportProducerError`; a
    tar that stays torn raises :class:`TornExportError` and the caller
    discards the output. Nothing is cached, so an unsealed moving snapshot is
    never mistaken for a sealed archive.
    """
    if attempts < 1:
        attempts = 1
    torn_detail: str | None = None
    for attempt in range(1, attempts + 1):
        try:
            proc = make_proc()
        except ClientError as exc:
            if not is_transport_failure(exc) or attempt >= attempts:
                raise
            if on_retry is not None:
                on_retry(exc, attempt + 1, attempts)
            sleep(MUTATION_RETRY_BACKOFF_BASE * (2.0 ** (attempt - 1)))
            continue
        try:
            data, _stderr = _drain_with_progress(proc, effective_timeout)
        except ClientError as exc:
            if not is_transport_failure(exc) or attempt >= attempts:
                raise
            if on_retry is not None:
                on_retry(exc, attempt + 1, attempts)
            sleep(MUTATION_RETRY_BACKOFF_BASE * (2.0 ** (attempt - 1)))
            continue
        exit_code = proc.returncode if proc.returncode is not None else 1
        if exit_code != 0:
            envelope = _parse_export_envelope(data)
            if envelope is not None and envelope.get("ok") is False:
                raise ExportProducerError(envelope, exit_code)
            if 125 <= exit_code <= 127:
                transport_exc = ExecFailedError(f"docker exited {exit_code} without an envelope")
                if attempt >= attempts:
                    raise transport_exc
                if on_retry is not None:
                    on_retry(transport_exc, attempt + 1, attempts)
                sleep(MUTATION_RETRY_BACKOFF_BASE * (2.0 ** (attempt - 1)))
                continue
            raise MalformedStdoutError(
                f"export exited {exit_code} after streaming started; discarding the output"
            )
        manifest, torn_detail = _verify_export_stream(data, attempt_id)
        if torn_detail is None:
            return manifest, data
        if attempt >= attempts:
            break
        if on_retry is not None:
            on_retry(TornExportError(attempt_id, attempts, torn_detail), attempt + 1, attempts)
        sleep(MUTATION_RETRY_BACKOFF_BASE * (2.0 ** (attempt - 1)))
    raise TornExportError(attempt_id, attempts, torn_detail or "sha256 mismatch")


def export_attempt(
    docker: str,
    instance: Instance,
    attempt_id: str,
    paths: Sequence[str] | None = None,
    sink: Callable[[bytes], object] | None = None,
    timeout: float | None = None,
    max_attempts: int | None = None,
    *,
    context: str | None = None,
    on_retry: Callable[[ClientError, int, int], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, object]:
    """Stream one ``attempts export`` tar to ``sink`` with refetch.

    The tar is drained with a progress timeout (``timeout``, default 30 s
    without bytes), the streamed ``manifest.json`` is read first and every
    file's size and ``sha256`` is verified as it streams. A torn read of an
    unsealed archive is fetched again up to ``max_attempts`` times (default
    3), as is a Transport Failure (a stall, a timeout, or Docker exit 125-127
    with no envelope); when every attempt fails, the last failure propagates
    and the caller discards the output. The verified tar bytes reach ``sink``
    exactly once, only after verification. Nothing is cached, so an unsealed
    moving snapshot is never mistaken for a sealed archive.

    An envelope answered before streaming starts (for example ``not_found``)
    raises :class:`ExportProducerError` so the caller relays the producer
    instead of reporting a client failure.
    """
    wanted = list(paths) if paths else []
    argv = ["attempts", "export", attempt_id]
    for path in wanted:
        argv += ["--path", path]
    effective_timeout = timeout_for("attempts-export", timeout)
    attempts = max_attempts if max_attempts is not None else EXPORT_MAX_ATTEMPTS
    if attempts < 1:
        attempts = 1
    manifest, data = _drain_verified_export(
        lambda: _popen(docker, instance, argv, context=context),
        attempt_id,
        effective_timeout,
        attempts,
        on_retry=on_retry,
        sleep=sleep,
    )
    if sink is not None:
        sink(data)
    return manifest


def export_attempt_offline(
    docker: str,
    target: OfflineTarget,
    attempt_id: str,
    paths: Sequence[str] | None = None,
    sink: Callable[[bytes], object] | None = None,
    timeout: float | None = None,
    max_attempts: int | None = None,
    *,
    context: str | None = None,
    on_retry: Callable[[ClientError, int, int], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, object]:
    """Stream one offline ``attempts export`` tar to ``sink`` (spec section 12).

    The same refetch and verification as :func:`export_attempt`, streamed
    through a ``docker run`` Offline Read instead of ``exec``.
    """
    wanted = list(paths) if paths else []
    argv = ["attempts", "export", attempt_id]
    for path in wanted:
        argv += ["--path", path]
    effective_timeout = timeout_for("attempts-export", timeout)
    attempts = max_attempts if max_attempts is not None else EXPORT_MAX_ATTEMPTS
    if attempts < 1:
        attempts = 1
    manifest, data = _drain_verified_export(
        lambda: _popen_offline(docker, target, argv, context=context),
        attempt_id,
        effective_timeout,
        attempts,
        on_retry=on_retry,
        sleep=sleep,
    )
    if sink is not None:
        sink(data)
    return manifest
