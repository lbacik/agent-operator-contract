"""``agentfleet``: the stateless host-side client over the library's client part.

``agentfleet <operation> <instance> [arguments]`` manages a Fleet of Managed
Instances through the operator contract. ``ls`` lists the Fleet from discovery
labels and container state alone (no ``exec``) and flags duplicate instance
names rather than hiding them. ``identity``, ``status``, ``command`` and
``queue`` relay the producer reply: human output by default, ``--json`` prints
the producer's envelope verbatim. ``queue`` is preceded by an ``identity``
read like a mutation and refused before ``queue list`` is sent when the
instance does not advertise the ``queue`` capability; a stopped instance's
``identity`` comes from an Offline Read and its ``queue list`` from a Probe
(``docker run`` with the container's networks, environment and command
arguments, spec section 3.4).
``stop``, ``resume``, ``stop-after``, ``next-issue``, ``handoff``,
``recovery-retry``, ``recovery-release`` and ``errors-reset`` submit
mutations: the request ID is
generated before submission from a cryptographically secure source (or taken
from ``--request-id``), ``--expect-repo`` is always supplied by the caller and
never derived from the instance's identity, and an ``identity`` read precedes
every mutation to check the contract major and the required capability before
anything is sent. Reads of a stopped instance go through Offline Read
automatically (``docker run`` of the stopped container's image with every
volume and bind mount re-mounted read-only and no network, spec section 3.2);
mutations on a stopped instance are refused client-side and never sent. The
client's own failures (unknown instance, duplicate
instance, Docker unavailable, malformed producer stdout, usage, local contract
or capability refusal) print an envelope-shaped document with an
``error.code`` in the ``client.`` namespace and exit with the matching class
from spec section 4 (see ``client-table.json``).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from collections.abc import Callable, Sequence
from typing import Any, NoReturn

from agent_operator_contract import CONTRACT_MAJOR, client, documents, shared

LS_VERSION = 1

MUTATION_TIMEOUT_ENV_VAR = "AGENTFLEET_MUTATION_TIMEOUT"
MAX_ATTEMPTS_ENV_VAR = "AGENTFLEET_MAX_ATTEMPTS"
TIMEOUT_ENV_VAR = "AGENTFLEET_TIMEOUT"


def _parse_timeout_env(name: str) -> float | None:
    """Read seconds from the environment, or ``None`` when unset.

    Raises :class:`client.ClientError` (``client.usage``) naming the variable
    when the value is not a finite positive number of seconds.
    """
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    try:
        value = float(text)
    except ValueError:
        raise client.ClientError(
            "client.usage", f"invalid {name}={text!r}: must be a number of seconds"
        ) from None
    if not math.isfinite(value) or value <= 0:
        raise client.ClientError(
            "client.usage", f"invalid {name}={text!r}: must be a positive number of seconds"
        )
    return value


def _parse_max_attempts_env() -> int | None:
    """Read the retry budget from the environment, or ``None`` when unset.

    Raises :class:`client.ClientError` (``client.usage``) naming the variable
    when the value is not a positive integer.
    """
    raw = os.environ.get(MAX_ATTEMPTS_ENV_VAR)
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    try:
        value = int(text, 10)
    except ValueError:
        raise client.ClientError(
            "client.usage", f"invalid {MAX_ATTEMPTS_ENV_VAR}={text!r}: must be a positive integer"
        ) from None
    if value < 1:
        raise client.ClientError(
            "client.usage", f"invalid {MAX_ATTEMPTS_ENV_VAR}={text!r}: must be a positive integer"
        )
    return value


def _resolve_timeout(override: float | None, *, mutation: bool = False) -> float | None:
    """Resolve one command's timeout: flag, class env var, general env var.

    Returns the single effective value for every Docker call the command
    makes, or ``None`` when no override is set (each call keeps its §3.3
    class default). A non-positive flag is ignored, like
    :func:`client.timeout_for` ignores a non-positive override. Raises
    ``client.usage`` naming the variable when a consulted environment value
    is invalid.
    """
    if override is not None and math.isfinite(override) and override > 0:
        return override
    if mutation:
        class_value = _parse_timeout_env(MUTATION_TIMEOUT_ENV_VAR)
        if class_value is not None:
            return class_value
    return _parse_timeout_env(TIMEOUT_ENV_VAR)


def _resolve_max_attempts(override: int | None) -> int:
    """Resolve the retry budget: flag, then ``AGENTFLEET_MAX_ATTEMPTS``, then 3.

    A flag below 1 is clamped to 1, matching the client retry loops. Raises
    ``client.usage`` naming the variable when the environment value is not a
    positive integer.
    """
    if override is not None:
        return override if override >= 1 else 1
    env_value = _parse_max_attempts_env()
    if env_value is not None:
        return env_value
    return client.DEFAULT_MAX_ATTEMPTS


def _retry_notice(operation: str, exc: client.ClientError, next_attempt: int, total: int) -> None:
    """Write one retry line to stderr; stdout is untouched (spec section 4)."""
    if isinstance(exc, client.TornExportError):
        sys.stderr.write(
            f"agentfleet: {operation}: torn read ({exc.detail}), "
            f"retrying ({next_attempt}/{total})\n"
        )
    else:
        sys.stderr.write(
            f"agentfleet: {operation}: transport failure ({exc.message}), "
            f"retrying ({next_attempt}/{total})\n"
        )
    sys.stderr.flush()


def _on_transport_retry(
    operation: str,
) -> Callable[[client.ClientError, int, int], None]:
    """Build the ``on_retry`` callback that reports one command's retries."""
    return lambda exc, next_attempt, total: _retry_notice(operation, exc, next_attempt, total)


def _discover(
    docker: str,
    *,
    timeout: float,
    max_attempts: int,
    operation: str,
    context: str | None,
) -> client.Fleet:
    """List the Fleet, retrying a Transport Failure within the shared budget."""
    return client.run_with_retry(
        lambda: client.discover(docker, timeout, context=context),
        max_attempts=max_attempts,
        on_retry=_on_transport_retry(operation),
    )


def _client_error_document(error: client.ClientError) -> dict[str, object]:
    return error.document()


def _print_client_error(
    error: client.ClientError, use_json: bool, details: dict[str, object] | None = None
) -> int:
    doc = _client_error_document(error)
    if details is not None:
        error_doc = doc["error"]
        assert isinstance(error_doc, dict)
        error_doc["details"] = details
    sys.stdout.write(json.dumps(doc, sort_keys=True) + "\n")
    sys.stdout.flush()
    if not use_json:
        sys.stderr.write(f"agentfleet: {error.message}\n")
    return error.exit_code


def _ls_document(fleet: client.Fleet) -> dict[str, object]:
    return {
        "version": LS_VERSION,
        "instances": [
            {
                "name": item.name,
                "backend": item.backend,
                "contract": item.contract,
                "state": item.state,
                "duplicate": item.name in fleet.duplicates,
            }
            for item in fleet.instances
        ],
    }


def _run_ls(
    docker: str,
    use_json: bool,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    timeout = timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT
    try:
        fleet = _discover(
            docker, timeout=timeout, max_attempts=max_attempts, operation="ls", context=context
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    doc = _ls_document(fleet)
    if use_json:
        sys.stdout.write(json.dumps(doc, sort_keys=True, indent=2) + "\n")
        return 0
    sys.stdout.write("NAME BACKEND CONTRACT STATE\n")
    for item in fleet.instances:
        marker = " DUPLICATE" if item.name in fleet.duplicates else ""
        sys.stdout.write(f"{item.name} {item.backend} {item.contract} {item.state}{marker}\n")
    return 0


UNSTARTED_REPOSITORY_TEXT = "unknown (unstarted)"
"""How human output shows ``repository: null`` (spec section 12.1, since 1.4).

An Unstarted Instance read offline names no Target Repository. ``--json``
keeps the producer's ``null``.
"""


def _repository_text(identity: dict[str, Any]) -> str:
    repository = identity.get("repository", "")
    if repository is None:
        return UNSTARTED_REPOSITORY_TEXT
    return str(repository)


def _human_identity(identity: object) -> str:
    if not isinstance(identity, dict):
        return "identity: <unreadable>\n"
    contract: Any = identity.get("contract")
    if isinstance(contract, dict):
        contract_text = f"{contract.get('major', '')}.{contract.get('minor', '')}"
    else:
        contract_text = ""
    capabilities: Any = identity.get("capabilities")
    if isinstance(capabilities, list) and all(isinstance(item, str) for item in capabilities):
        capabilities_text = ", ".join(capabilities)
    else:
        capabilities_text = ""
    lines = [
        f"backend: {identity.get('backend', '')}",
        f"agent_version: {identity.get('agent_version', '')}",
        f"contract: {contract_text}",
        f"repository: {_repository_text(identity)}",
        f"mode: {identity.get('mode', '')}",
        f"process_started_at: {identity.get('process_started_at', '')}",
        f"capabilities: {capabilities_text}",
    ]
    return "\n".join(lines) + "\n"


def _run_read(
    docker: str,
    instance: client.Instance,
    agentctl_argv: list[str],
    *,
    timeout: float,
    max_attempts: int,
    operation: str,
    context: str | None = None,
) -> client.ExecResult:
    """Run one read with Transport Failure retries: online ``exec`` when running.

    A stopped instance is re-inspected for its Offline Read target and read
    through ``run`` instead; when the container runs after all the read is
    refused. Each idempotent Docker call of the read is retried on its own
    within the shared budget, and a successful earlier call is not repeated.
    Raises :class:`client.ClientError` when the target cannot be built or the
    transport keeps failing.
    """
    notify = _on_transport_retry(operation)
    if instance.state == "running":
        return client.run_with_retry(
            lambda: client.invoke(
                docker, instance, agentctl_argv, timeout=timeout, context=context
            ),
            max_attempts=max_attempts,
            on_retry=notify,
        )
    target = client.run_with_retry(
        lambda: client.inspect_offline_target(docker, instance, timeout=timeout, context=context),
        max_attempts=max_attempts,
        on_retry=notify,
    )
    return client.run_with_retry(
        lambda: client.invoke_offline(
            docker, target, agentctl_argv, timeout=timeout, context=context
        ),
        max_attempts=max_attempts,
        on_retry=notify,
    )


def _run_identity(
    docker: str,
    name: str,
    use_json: bool,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    timeout = timeout_override if timeout_override is not None else client.READ_TIMEOUT
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation="identity",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    try:
        result = _run_read(
            docker,
            instance,
            ["identity"],
            timeout=timeout,
            max_attempts=max_attempts,
            operation="identity",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        envelope = client.interpret(result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if use_json:
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.buffer.flush()
        return result.exit_code
    if envelope["ok"] is True:
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        sys.stdout.write(_human_identity(result_doc))
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return result.exit_code


_KNOWN_FIGURE_UNITS = ("tokens", "usd", "seconds", "count", "ratio")
_KNOWN_FIGURE_BASES = (
    "measured",
    "estimated",
    "configured",
    "assumed",
    "unavailable",
    "not_applicable",
)


def _display_enum(value: object, known: tuple[str, ...]) -> str:
    if isinstance(value, str) and value in known:
        return value
    return "unknown"


def _format_figure_value(figure: object) -> str:
    if not isinstance(figure, dict):
        return "unknown"
    value = figure.get("value")
    unit = _display_enum(figure.get("unit"), _KNOWN_FIGURE_UNITS)
    basis = _display_enum(figure.get("basis"), _KNOWN_FIGURE_BASES)
    if value is None or isinstance(value, bool):
        text = f"unknown {unit} ({basis})"
    else:
        text = f"{value} {unit} ({basis})"
    reason = figure.get("reason")
    if isinstance(reason, str) and reason:
        text += f" - {reason}"
    return text


def _human_by_origin(by_origin: dict[str, Any]) -> list[str]:
    """Spend per Usage Origin: defined origins first, any other name shown as unknown."""
    known = [(name, name) for name in documents.ORIGIN_NAMES if name in by_origin]
    others = [
        (name, f"unknown ({name})")
        for name in sorted(by_origin)
        if name not in documents.ORIGIN_NAMES
    ]
    lines: list[str] = []
    for name, label in [*known, *others]:
        lines.append(f"  {label}:")
        cell = by_origin[name]
        if not isinstance(cell, dict):
            lines.append("    unknown")
            continue
        for figure_name in documents.ORIGIN_CELL_UNITS:
            lines.append(f"    {figure_name}: {_format_figure_value(cell.get(figure_name))}")
    return lines


def _human_status(snapshot: object) -> str:
    if not isinstance(snapshot, dict):
        return "status: <unreadable>\n"
    lines: list[str] = []
    lines.append(f"generated_at: {snapshot.get('generated_at', '')}")
    identity = snapshot.get("identity")
    if isinstance(identity, dict):
        lines.append(f"repository: {_repository_text(identity)}")
        lines.append(f"mode: {identity.get('mode', '')}")
    instance = snapshot.get("instance")
    if isinstance(instance, dict):
        lines.append(
            f"instance: {instance.get('state', '')} (observed {instance.get('observed_at', '')})"
        )
        halt = instance.get("last_halt")
        if isinstance(halt, dict):
            lines.append(
                f"last_halt: {halt.get('reason', '')} "
                f"at {halt.get('at', '')} - {halt.get('detail', '')}"
            )
    intake = snapshot.get("intake")
    if isinstance(intake, dict):
        lines.append(
            f"intake: {intake.get('state', '')} (observed {intake.get('observed_at', '')})"
        )
    current = snapshot.get("current_attempt")
    if current is None:
        lines.append("current_attempt: none")
    elif isinstance(current, dict):
        issue = current.get("issue")
        issue_text = ""
        if isinstance(issue, dict):
            issue_text = f" issue {issue.get('number', '')}"
        lines.append(
            f"current_attempt: {current.get('attempt_id', '')}{issue_text} "
            f"{current.get('native_phase', '')} "
            f"(observed {current.get('observed_at', '')})"
        )
        budget = current.get("budget")
        if isinstance(budget, dict):
            raw = _format_figure_value(budget.get("raw_tokens"))
            effective = _format_figure_value(budget.get("effective_tokens"))
            enforced = budget.get("enforced_tokens", "")
            if enforced not in ("raw", "effective", "none"):
                enforced = "unknown"
            lines.append(f"budget: raw {raw}, effective {effective}, enforced: {enforced}")
            limits = budget.get("limits")
            if isinstance(limits, list) and limits:
                lines.append("limits:")
                for entry in limits:
                    if not isinstance(entry, dict):
                        continue
                    name = entry.get("name", "")
                    if not isinstance(name, str):
                        name = "unknown"
                    used = _format_figure_value(entry.get("used"))
                    limit = _format_figure_value(entry.get("limit"))
                    lines.append(f"  {name}: used {used} / limit {limit}")
            by_origin = budget.get("by_origin")
            if isinstance(by_origin, dict) and by_origin:
                lines.append("by_origin:")
                lines.extend(_human_by_origin(by_origin))
        figures = current.get("figures")
        if isinstance(figures, dict) and figures:
            lines.append("figures:")
            for name in sorted(figures):
                lines.append(f"  {name}: {_format_figure_value(figures[name])}")
    last_finished = snapshot.get("last_finished")
    if isinstance(last_finished, dict):
        lines.append(
            f"last_finished: {last_finished.get('attempt_id', '')} "
            f"sealed={last_finished.get('sealed', '')}"
        )
    lines.append(f"truncated: {snapshot.get('truncated', '')}")
    return "\n".join(lines) + "\n"


def _run_status(
    docker: str,
    name: str,
    use_json: bool,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    timeout = timeout_override if timeout_override is not None else client.READ_TIMEOUT
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation="status",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    try:
        result = _run_read(
            docker,
            instance,
            ["status"],
            timeout=timeout,
            max_attempts=max_attempts,
            operation="status",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        envelope = client.interpret(result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if use_json:
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.buffer.flush()
        return result.exit_code
    if envelope["ok"] is True:
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        sys.stdout.write(_human_status(result_doc))
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return result.exit_code


def _print_producer_failure(
    envelope: dict[str, object], exit_code: int, use_json: bool, stdout: bytes
) -> int:
    """Relay a producer ``ok:false`` envelope: verbatim as JSON, terse otherwise."""
    if use_json:
        sys.stdout.buffer.write(stdout)
        sys.stdout.buffer.flush()
        return exit_code
    error = envelope["error"]
    assert isinstance(error, dict)
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return exit_code


def _print_ambiguous(error: client.AmbiguousMutationError, name: str, use_json: bool) -> int:
    """Report an ambiguous mutation that stayed ambiguous after the retries.

    The request ID is always printed so the operator can follow up with
    ``agentfleet command <instance> <request-id>`` instead of resubmitting.
    """
    if use_json and error.envelope is not None:
        sys.stdout.buffer.write(json.dumps(error.envelope, sort_keys=True).encode("utf-8"))
        sys.stdout.buffer.write(b"\n")
        sys.stdout.buffer.flush()
        sys.stderr.write(
            f"agentfleet: ambiguous outcome after {error.attempts} attempts; "
            f"request_id {error.request_id}; follow up with "
            f"'agentfleet command {name} {error.request_id}' instead of resubmitting\n"
        )
        return error.exit_code
    doc = client.ExecFailedError(str(error)).document(
        details={"request_id": error.request_id, "attempts": error.attempts}
    )
    sys.stdout.write(json.dumps(doc, sort_keys=True) + "\n")
    sys.stdout.write(f"request_id: {error.request_id}\n")
    sys.stdout.flush()
    sys.stderr.write(
        f"agentfleet: ambiguous outcome after {error.attempts} attempts; "
        f"request_id {error.request_id}; follow up with "
        f"'agentfleet command {name} {error.request_id}' instead of resubmitting\n"
    )
    return error.exit_code


def _run_mutation(
    docker: str,
    name: str,
    operation: str,
    expect_repo: str,
    request_id: str | None,
    use_json: bool,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
    capability: str | None = None,
    argv_prefix: Sequence[str] | None = None,
    context: str | None = None,
) -> int:
    """Submit a mutation after the identity precheck (spec section 5).

    An ``identity`` read precedes every mutation: when it fails, or when the
    reported contract major or capabilities forbid the mutation, nothing is
    sent. ``--expect-repo`` always comes from the caller, never from the
    instance's own identity. Ambiguous outcomes (§8.4) are retried inside this
    call with the same request ID and payload; the request ID of every mutation
    is printed, so an ambiguous outcome can be followed up with
    ``command <request-id>``.

    ``operation`` names the mutation for display and error details;
    ``argv_prefix`` is the agentctl argv before ``--request-id`` (defaults to
    ``[operation]``); ``capability`` is the required optional capability, or
    ``None`` when the caller leaves the default derived from ``operation``.
    """

    if argv_prefix is None:
        prefix = [operation]
        effective_capability = (
            capability if capability is not None else shared.required_capability(operation, {})
        )
    else:
        prefix = list(argv_prefix)
        effective_capability = capability
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation=operation,
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    if instance.state != "running":
        return _print_client_error(client.InstanceStoppedError(name), use_json, {"instance": name})
    try:
        identity_result = client.run_with_retry(
            lambda: client.invoke(
                docker,
                instance,
                ["identity"],
                timeout=timeout_override if timeout_override is not None else client.READ_TIMEOUT,
                context=context,
            ),
            max_attempts=max_attempts,
            on_retry=_on_transport_retry(operation),
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        identity_envelope = client.interpret(identity_result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if identity_envelope["ok"] is not True:
        return _print_producer_failure(
            identity_envelope, identity_result.exit_code, use_json, identity_result.stdout
        )
    identity_doc = identity_envelope["result"]
    assert isinstance(identity_doc, dict)
    try:
        client.ensure_mutation_allowed(identity_doc, effective_capability)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    sent_id = request_id if request_id is not None else client.new_request_id()
    argv = [*prefix, "--request-id", sent_id, "--expect-repo", expect_repo]
    try:
        mutation, envelope = client.invoke_mutation_with_retry(
            docker,
            instance,
            argv,
            sent_id,
            timeout=timeout_override,
            max_attempts=max_attempts,
            context=context,
        )
    except client.AmbiguousMutationError as exc:
        return _print_ambiguous(exc, name, use_json)
    except client.ClientError as exc:
        if not use_json:
            sys.stdout.write(f"request_id: {sent_id}\n")
            sys.stdout.flush()
        return _print_client_error(exc, use_json, {"request_id": sent_id, "operation": operation})
    if use_json:
        sys.stdout.buffer.write(mutation.stdout)
        sys.stdout.buffer.flush()
        return mutation.exit_code
    if envelope["ok"] is True:
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        command = result_doc.get("command")
        assert isinstance(command, dict)
        sys.stdout.write(f"request_id: {command.get('request_id', sent_id)}\n")
        sys.stdout.write(f"acknowledgement: {command.get('acknowledgement', '')}\n")
        sys.stdout.write(f"replayed: {result_doc.get('replayed', '')}\n")
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    shown = error.get("request_id", sent_id)
    sys.stdout.write(f"request_id: {shown}\n")
    sys.stdout.flush()
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return mutation.exit_code


def _human_command(command: object) -> str:
    if not isinstance(command, dict):
        return "command: <unreadable>\n"
    lines = [
        f"request_id: {command.get('request_id', '')}",
        f"sequence: {command.get('sequence', '')}",
        f"kind: {command.get('kind', '')}",
        f"acknowledgement: {command.get('acknowledgement', '')}",
        f"repository: {command.get('repository', '')}",
        f"detail: {command.get('detail', '')}",
        f"created_at: {command.get('created_at', '')}",
        f"updated_at: {command.get('updated_at', '')}",
    ]
    return "\n".join(lines) + "\n"


def _sealed_label(sealed: object) -> str:
    return "Sealed" if sealed is True else "not Sealed"


def _human_attempts_list(result: object) -> str:
    if not isinstance(result, dict):
        return "attempts: <unreadable>\n"
    lines: list[str] = []
    attempts = result.get("attempts")
    if isinstance(attempts, list):
        for entry in attempts:
            if not isinstance(entry, dict):
                continue
            attempt_id = entry.get("attempt_id", "")
            issue = entry.get("issue")
            issue_text = ""
            if isinstance(issue, dict):
                issue_text = f" issue #{issue.get('number', '')}"
            lines.append(
                f"{attempt_id}{issue_text} "
                f"{entry.get('lifecycle_state', '')} {_sealed_label(entry.get('sealed'))}"
            )
    next_cursor = result.get("next_cursor")
    if next_cursor is None:
        lines.append("next_cursor: none")
    elif isinstance(next_cursor, str):
        lines.append(f"next_cursor: {next_cursor}")
    return "\n".join(lines) + "\n" if lines else "attempts: none\n"


def _human_attempts_show(result: object) -> str:
    if not isinstance(result, dict):
        return "attempt: <unreadable>\n"
    attempt = result.get("attempt")
    lines: list[str] = []
    if isinstance(attempt, dict):
        lines.append(f"attempt_id: {attempt.get('attempt_id', '')}")
        issue = attempt.get("issue")
        if isinstance(issue, dict):
            lines.append(f"issue: #{issue.get('number', '')} {issue.get('title', '')}")
        lines.append(f"lifecycle_state: {attempt.get('lifecycle_state', '')}")
        sealed = attempt.get("sealed")
        lines.append(f"archive: {_sealed_label(sealed)}")
        lines.append(
            f"sealed: {sealed!s}".lower() if isinstance(sealed, bool) else f"sealed: {sealed}"
        )
        lines.append(f"sealed_at: {attempt.get('sealed_at', '')}")
        outcome = attempt.get("outcome")
        if outcome is None:
            lines.append("outcome: none")
        elif isinstance(outcome, dict):
            lines.append(f"outcome: {outcome.get('native', '')} ({outcome.get('label', '')})")
    manifest = result.get("manifest")
    if isinstance(manifest, list):
        lines.append(f"manifest: {len(manifest)} file(s)")
        for entry in manifest:
            if isinstance(entry, dict):
                lines.append(
                    f"  {entry.get('path', '')} {entry.get('kind', '')} "
                    f"{entry.get('size', '')} {entry.get('sha256', '')}"
                )
    return "\n".join(lines) + "\n"


def _run_attempts_export(
    docker: str,
    name: str,
    attempt_id: str,
    paths: Sequence[str] | None,
    output: str | None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
    context: str | None = None,
) -> int:
    """Stream one ``attempts export`` tar to a file or stdout (spec section 11.3).

    The verified tar bytes are written only after the client's size and
    ``sha256`` verification passes, so a torn read never leaves a partial
    file behind. A producer envelope answered before streaming starts (for
    example ``not_found``) is relayed with its own exit code; a torn export
    that stays torn after the bounded refetch exits 7. A Transport Failure
    (stall, timeout, Docker exit 125-127) is refetched within the same shared
    retry budget.
    """
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation="attempts export",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, False)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, False, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, False, {"instance": name})
    delivered: list[bytes] = []
    notify = _on_transport_retry("attempts export")
    try:
        if instance.state == "running":
            client.export_attempt(
                docker,
                instance,
                attempt_id,
                paths=paths,
                sink=delivered.append,
                timeout=timeout_override,
                max_attempts=max_attempts,
                context=context,
                on_retry=notify,
            )
        else:
            target = client.run_with_retry(
                lambda: client.inspect_offline_target(
                    docker,
                    instance,
                    timeout=timeout_override
                    if timeout_override is not None
                    else client.DEFAULT_TIMEOUT,
                    context=context,
                ),
                max_attempts=max_attempts,
                on_retry=notify,
            )
            client.export_attempt_offline(
                docker,
                target,
                attempt_id,
                paths=paths,
                sink=delivered.append,
                timeout=timeout_override,
                max_attempts=max_attempts,
                context=context,
                on_retry=notify,
            )
    except client.ExportProducerError as exc:
        return _print_producer_failure(exc.envelope, exc.exit_code, False, b"")
    except client.ClientError as exc:
        return _print_client_error(exc, False, {"attempt_id": attempt_id})
    assert len(delivered) == 1
    payload = delivered[0]
    if output is None:
        sys.stdout.flush()
        sys.stdout.buffer.write(payload)
        sys.stdout.buffer.flush()
        return 0
    try:
        with open(output, "wb") as handle:
            handle.write(payload)
    except OSError as exc:
        error = client.ClientError("client.exec_failed", f"cannot write {output!r}: {exc}")
        return _print_client_error(error, False, {"attempt_id": attempt_id})
    return 0


def _run_command(
    docker: str,
    name: str,
    request_id: str,
    use_json: bool,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    """Relay one ``command <request-id>`` read (spec section 6.1)."""
    timeout = timeout_override if timeout_override is not None else client.READ_TIMEOUT
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation="command",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    try:
        result = _run_read(
            docker,
            instance,
            ["command", request_id],
            timeout=timeout,
            max_attempts=max_attempts,
            operation="command",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        envelope = client.interpret(result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if use_json:
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.buffer.flush()
        return result.exit_code
    if envelope["ok"] is True:
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        sys.stdout.write(_human_command(result_doc.get("command")))
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return result.exit_code


def _run_attempts_list(
    docker: str,
    name: str,
    use_json: bool,
    limit: str | None = None,
    before: str | None = None,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    """Relay ``attempts list`` (spec section 6.1)."""
    timeout = timeout_override if timeout_override is not None else client.ATTEMPTS_LIST_TIMEOUT
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation="attempts list",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    argv = ["attempts", "list"]
    if limit is not None:
        argv += ["--limit", limit]
    if before is not None:
        argv += ["--before", before]
    try:
        result = _run_read(
            docker,
            instance,
            argv,
            timeout=timeout,
            max_attempts=max_attempts,
            operation="attempts list",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        envelope = client.interpret(result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if use_json:
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.buffer.flush()
        return result.exit_code
    if envelope["ok"] is True:
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        sys.stdout.write(_human_attempts_list(result_doc))
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return result.exit_code


def _run_attempts_show(
    docker: str,
    name: str,
    attempt_id: str,
    use_json: bool,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    """Relay ``attempts show`` (spec section 6.1)."""
    timeout = timeout_override if timeout_override is not None else client.ATTEMPTS_SHOW_TIMEOUT
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation="attempts show",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    try:
        result = _run_read(
            docker,
            instance,
            ["attempts", "show", attempt_id],
            timeout=timeout,
            max_attempts=max_attempts,
            operation="attempts show",
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        envelope = client.interpret(result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if use_json:
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.buffer.flush()
        return result.exit_code
    if envelope["ok"] is True:
        result_doc = envelope["result"]
        assert isinstance(result_doc, dict)
        sys.stdout.write(_human_attempts_show(result_doc))
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}\n")
    return result.exit_code


def _human_queue_list(result: object) -> str:
    """Render a ``queue list`` result (spec section 7.7) for a terminal."""
    if not isinstance(result, dict):
        return "queue: <unreadable>\n"
    count = result.get("count")
    count_text = _format_figure_value(count)
    items = result.get("items")
    shown = items if isinstance(items, list) else []
    lines = [f"queue_count: {count_text}"]
    if result.get("complete") is False:
        lines[0] += " (incomplete: the tracker was not read whole, a lower bound)"
    lines.append(f"observed_at: {result.get('observed_at', '')}")
    for entry in shown:
        if not isinstance(entry, dict):
            continue
        kind = entry.get("kind")
        label = {"issue": "issue", "pull_request": "pull request"}.get(str(kind), "unknown")
        lines.append(
            f"{entry.get('repository', '')}#{entry.get('number', '')} {label} "
            f"lane {entry.get('lane', '')}"
        )
    value = count.get("value") if isinstance(count, dict) else None
    if type(value) is int and len(shown) < value:
        lines.append(f"showing {len(shown)} of {value}")
    elif not shown:
        lines.append("items: none")
    return "\n".join(lines) + "\n"


def _run_queue(
    docker: str,
    name: str,
    use_json: bool,
    limit: str | None = None,
    context: str | None = None,
    *,
    timeout_override: float | None = None,
    max_attempts: int = client.DEFAULT_MAX_ATTEMPTS,
) -> int:
    """Relay ``queue list`` (spec sections 6.1, 7.7 and 12.2).

    The mode follows the container state, as for every read. A running
    instance gets ``identity`` and then ``queue list`` through ``docker
    exec``. A stopped one gets ``identity`` through an Offline Read and then
    ``queue list`` through a Probe, built from a fresh ``docker inspect``
    right before it runs. Either way an instance that does not advertise
    ``queue`` is refused with ``client.unsupported_capability`` before
    ``queue list`` is sent, so a stopped one is never probed.
    """
    operation = "queue list"
    try:
        fleet = _discover(
            docker,
            timeout=timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT,
            max_attempts=max_attempts,
            operation=operation,
            context=context,
        )
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    try:
        instance = client.resolve(fleet, name)
    except client.UnknownInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    except client.DuplicateInstanceError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    notify = _on_transport_retry(operation)
    try:
        identity_result = _run_read(
            docker,
            instance,
            ["identity"],
            timeout=timeout_override if timeout_override is not None else client.READ_TIMEOUT,
            max_attempts=max_attempts,
            operation=operation,
            context=context,
        )
        identity_envelope = client.interpret(identity_result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if identity_envelope["ok"] is not True:
        return _print_producer_failure(
            identity_envelope, identity_result.exit_code, use_json, identity_result.stdout
        )
    identity_doc = identity_envelope["result"]
    assert isinstance(identity_doc, dict)
    try:
        client.ensure_mutation_allowed(identity_doc, "queue", what="queue list")
    except client.ClientError as exc:
        return _print_client_error(exc, use_json, {"instance": name})
    argv = ["queue", "list"]
    if limit is not None:
        argv += ["--limit", limit]
    timeout = timeout_override if timeout_override is not None else client.QUEUE_LIST_TIMEOUT
    try:
        if instance.state == "running":
            result = client.run_with_retry(
                lambda: client.invoke(docker, instance, argv, timeout=timeout, context=context),
                max_attempts=max_attempts,
                on_retry=notify,
            )
        else:
            inspect_timeout = (
                timeout_override if timeout_override is not None else client.DEFAULT_TIMEOUT
            )

            def probe_once() -> client.ExecResult:
                # Re-inspect right before every Probe, a retried one included
                # (spec section 12.2): the container may have started meanwhile.
                target = client.inspect_probe_target(
                    docker, instance, timeout=inspect_timeout, context=context
                )
                return client.invoke_probe(docker, target, argv, timeout=timeout, context=context)

            result = client.run_with_retry(probe_once, max_attempts=max_attempts, on_retry=notify)
        envelope = client.interpret(result)
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if use_json:
        sys.stdout.buffer.write(result.stdout)
        sys.stdout.buffer.flush()
        return result.exit_code
    if envelope["ok"] is True:
        sys.stdout.write(_human_queue_list(envelope["result"]))
        return 0
    error = envelope["error"]
    assert isinstance(error, dict)
    details = error.get("details")
    reason = details.get("reason") if isinstance(details, dict) else None
    suffix = ""
    if error.get("code") == "unavailable":
        # An open set (spec section 4): a reason this version does not define
        # and that is not an engine's native.<name> renders as unknown.
        native = isinstance(reason, str) and reason.startswith("native.")
        shown = reason if native else _display_enum(reason, documents.UNAVAILABLE_REASONS)
        suffix = f" (reason: {shown})"
    sys.stderr.write(f"agentfleet: {error.get('code')}: {error.get('message')}{suffix}\n")
    return result.exit_code


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        doc = client.ClientError("client.usage", message).document()
        sys.stdout.write(json.dumps(doc, sort_keys=True) + "\n")
        sys.stdout.flush()
        sys.stderr.write(f"agentfleet: {message}\n")
        self.exit(2)


class _VersionAction(argparse.Action):
    """Print the package version; resolved only when ``--version`` is passed.

    The version lookup scans the installed distributions, so it stays out of
    the import path and runs only for this flag.
    """

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> NoReturn:
        from agent_operator_contract import __version__

        sys.stdout.write(f"{parser.prog} {__version__} (contract major {CONTRACT_MAJOR})\n")
        sys.stdout.flush()
        parser.exit(0)


def _add_docker_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the ``--docker`` and ``--context`` options to one subparser.

    Both are accepted on every subcommand exactly like the global flags: the
    flag wins, then the environment (``$AGENTFLEET_DOCKER`` /
    ``$AGENTFLEET_CONTEXT``), then the default (``docker`` / unset).
    """
    parser.add_argument(
        "--docker",
        dest="docker",
        default=None,
        help="docker executable (flag wins, then $AGENTFLEET_DOCKER, then 'docker')",
    )
    parser.add_argument(
        "--context",
        dest="context",
        default=None,
        help=(
            "Docker context (daemon) to query "
            "(flag wins, then $AGENTFLEET_CONTEXT, then unset: "
            "the Docker CLI decides)"
        ),
    )


def _add_timeout_arguments(parser: argparse.ArgumentParser, *, timeout_help: str) -> None:
    """Add ``--timeout`` and ``--max-attempts`` to one subparser.

    ``timeout_help`` names the §3.3 class default the flag overrides; the
    flag wins, then the environment (``$AGENTFLEET_TIMEOUT``, and for
    mutations ``$AGENTFLEET_MUTATION_TIMEOUT`` first), then that default.
    The timeout bounds one Docker call, not the whole command; an idempotent
    call that ends in a Transport Failure is retried within the shared
    ``--max-attempts`` budget.
    """
    parser.add_argument(
        "--timeout",
        dest="timeout",
        type=float,
        default=None,
        help=timeout_help,
    )
    parser.add_argument(
        "--max-attempts",
        dest="max_attempts",
        type=int,
        default=None,
        help=(
            "bounded retries for an ambiguous mutation or a Transport Failure "
            "(flag wins, then $AGENTFLEET_MAX_ATTEMPTS, then 3 attempts)"
        ),
    )


_READ_TIMEOUT_HELP = (
    "consumer timeout in seconds for one Docker call "
    "(flag wins, then $AGENTFLEET_TIMEOUT, then the §3.3 default of 10 s)"
)
_ATTEMPTS_READ_TIMEOUT_HELP = (
    "consumer timeout in seconds for one Docker call "
    "(flag wins, then $AGENTFLEET_TIMEOUT, then the §3.3 default of 15 s)"
)
_MUTATION_TIMEOUT_HELP = (
    "consumer timeout in seconds for one Docker call "
    "(flag wins, then $AGENTFLEET_MUTATION_TIMEOUT, then $AGENTFLEET_TIMEOUT, "
    "then the §3.3 default of 15 s)"
)
_QUEUE_TIMEOUT_HELP = (
    "consumer timeout in seconds for one Docker call "
    "(flag wins, then $AGENTFLEET_TIMEOUT, then the §3.3 default of 30 s for queue list)"
)
_EXPORT_TIMEOUT_HELP = (
    "progress timeout in seconds without bytes "
    "(flag wins, then $AGENTFLEET_TIMEOUT, then the §3.3 default of 30 s)"
)


def _build_parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog="agentfleet",
        description="Manage a Fleet of Managed Instances through the operator contract.",
    )
    parser.add_argument(
        "--version",
        action=_VersionAction,
        nargs=0,
        help="print the agentfleet version and contract major, then exit",
    )
    parser.add_argument(
        "--json",
        dest="global_json",
        action="store_true",
        help=("print the producer envelope verbatim (identity, status) or the ls document as JSON"),
    )
    parser.add_argument(
        "--docker",
        dest="global_docker",
        default=None,
        help="docker executable (flag wins, then $AGENTFLEET_DOCKER, then 'docker')",
    )
    parser.add_argument(
        "--context",
        dest="global_context",
        default=None,
        help=(
            "Docker context (daemon) to query "
            "(flag wins, then $AGENTFLEET_CONTEXT, then unset: "
            "the Docker CLI decides)"
        ),
    )
    sub = parser.add_subparsers(dest="operation", required=True, metavar="<operation>")
    ls_parser = sub.add_parser("ls", help="list Fleet members from labels and state")
    ls_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(ls_parser)
    _add_timeout_arguments(ls_parser, timeout_help=_READ_TIMEOUT_HELP)
    id_parser = sub.add_parser("identity", help="relay one instance's identity")
    id_parser.add_argument("instance", help="instance name from the discovery labels")
    id_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(id_parser)
    _add_timeout_arguments(id_parser, timeout_help=_READ_TIMEOUT_HELP)
    status_parser = sub.add_parser("status", help="relay one instance's status snapshot")
    status_parser.add_argument("instance", help="instance name from the discovery labels")
    status_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(status_parser)
    _add_timeout_arguments(status_parser, timeout_help=_READ_TIMEOUT_HELP)
    stop_parser = sub.add_parser("stop", help="close one instance's intake (drain)")
    stop_parser.add_argument("instance", help="instance name from the discovery labels")
    stop_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    stop_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    stop_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(stop_parser)
    _add_timeout_arguments(stop_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    resume_parser = sub.add_parser("resume", help="reopen one instance's intake")
    resume_parser.add_argument("instance", help="instance name from the discovery labels")
    resume_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    resume_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    resume_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(resume_parser)
    _add_timeout_arguments(resume_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    stop_after_parser = sub.add_parser(
        "stop-after", help="close one instance's intake after N finalized attempts"
    )
    stop_after_parser.add_argument("instance", help="instance name from the discovery labels")
    stop_after_parser.add_argument("after", help="finalized attempts before intake closes (1-999)")
    stop_after_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    stop_after_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    stop_after_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(stop_after_parser)
    _add_timeout_arguments(stop_after_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    next_issue_parser = sub.add_parser(
        "next-issue", help="prioritize one issue number for the next claim"
    )
    next_issue_parser.add_argument("instance", help="instance name from the discovery labels")
    next_issue_parser.add_argument("issue", help="issue number prioritized for the next claim")
    next_issue_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    next_issue_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    next_issue_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(next_issue_parser)
    _add_timeout_arguments(next_issue_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    handoff_parser = sub.add_parser(
        "handoff", help="complete an Operator Handoff of the active attempt"
    )
    handoff_parser.add_argument("instance", help="instance name from the discovery labels")
    handoff_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    handoff_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    handoff_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(handoff_parser)
    _add_timeout_arguments(handoff_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    retry_parser = sub.add_parser(
        "recovery-retry", help="retry safe finalization from retained evidence"
    )
    retry_parser.add_argument("instance", help="instance name from the discovery labels")
    retry_parser.add_argument("attempt_id", help="attempt ID to retry finalization for")
    retry_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    retry_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    retry_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(retry_parser)
    _add_timeout_arguments(retry_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    release_parser = sub.add_parser(
        "recovery-release", help="record where work was secured, release the issue, finalize"
    )
    release_parser.add_argument("instance", help="instance name from the discovery labels")
    release_parser.add_argument("attempt_id", help="attempt ID to release")
    release_parser.add_argument(
        "--saved-at",
        required=True,
        help="location where the work was secured (stored and echoed, never a credential)",
    )
    release_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    release_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    release_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(release_parser)
    _add_timeout_arguments(release_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    reset_parser = sub.add_parser(
        "errors-reset", help="reset the durable infrastructure-error guard"
    )
    reset_parser.add_argument("instance", help="instance name from the discovery labels")
    reset_parser.add_argument(
        "--expect-repo",
        required=True,
        help="Target Repository as owner/name; never taken from the instance itself",
    )
    reset_parser.add_argument(
        "--request-id",
        default=None,
        help="durable request ID (generated when omitted)",
    )
    reset_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(reset_parser)
    _add_timeout_arguments(reset_parser, timeout_help=_MUTATION_TIMEOUT_HELP)
    command_parser = sub.add_parser(
        "command", help="read one committed Operator Command by request ID"
    )
    command_parser.add_argument("instance", help="instance name from the discovery labels")
    command_parser.add_argument("request_id", help="durable request ID of the command")
    command_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(command_parser)
    _add_timeout_arguments(command_parser, timeout_help=_READ_TIMEOUT_HELP)
    queue_parser = sub.add_parser(
        "queue",
        help="list the tracker items an instance would claim (Queue Count); "
        "a stopped instance is read through a Probe",
    )
    queue_parser.add_argument("instance", help="instance name from the discovery labels")
    queue_parser.add_argument(
        "--limit",
        dest="limit",
        default=None,
        help="list at most N items (1 to 100, default 100); the Queue Count is never capped",
    )
    queue_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(queue_parser)
    _add_timeout_arguments(queue_parser, timeout_help=_QUEUE_TIMEOUT_HELP)
    attempts_parser = sub.add_parser(
        "attempts", help="browse Attempt Archives (list, show, export)"
    )
    attempts_sub = attempts_parser.add_subparsers(
        dest="attempts_operation", required=True, metavar="<attempts-operation>"
    )
    for alias in ("ls", "list"):
        list_parser = attempts_sub.add_parser(alias, help="list Attempt Archives, newest first")
        list_parser.add_argument("instance", help="instance name from the discovery labels")
        list_parser.add_argument("--limit", dest="limit", default=None)
        list_parser.add_argument("--before", dest="before", default=None)
        list_parser.add_argument("--json", dest="json", action="store_true")
        _add_docker_arguments(list_parser)
        _add_timeout_arguments(list_parser, timeout_help=_ATTEMPTS_READ_TIMEOUT_HELP)
    show_parser = attempts_sub.add_parser("show", help="show one Attempt Archive")
    show_parser.add_argument("instance", help="instance name from the discovery labels")
    show_parser.add_argument("attempt_id", help="attempt ID of the archive")
    show_parser.add_argument("--json", dest="json", action="store_true")
    _add_docker_arguments(show_parser)
    _add_timeout_arguments(show_parser, timeout_help=_ATTEMPTS_READ_TIMEOUT_HELP)
    export_parser = attempts_sub.add_parser(
        "export", help="stream one Attempt Archive as a tar (spec section 11.3)"
    )
    export_parser.add_argument("instance", help="instance name from the discovery labels")
    export_parser.add_argument("attempt_id", help="attempt ID of the archive")
    export_parser.add_argument(
        "--path",
        dest="paths",
        action="append",
        default=[],
        help="archive path to export (repeatable; defaults to the whole archive)",
    )
    export_parser.add_argument(
        "--output",
        dest="output",
        default=None,
        help="write the tar to FILE instead of stdout",
    )
    _add_docker_arguments(export_parser)
    _add_timeout_arguments(export_parser, timeout_help=_EXPORT_TIMEOUT_HELP)
    return parser


_MUTATION_OPERATIONS = frozenset(
    {
        "stop",
        "resume",
        "stop-after",
        "next-issue",
        "handoff",
        "recovery-retry",
        "recovery-release",
        "errors-reset",
    }
)


def _flag_timeout(args: argparse.Namespace) -> float | None:
    """Read the ``--timeout`` flag, or ``None`` when absent or not a number."""
    raw_timeout = getattr(args, "timeout", None)
    if isinstance(raw_timeout, bool):
        return None
    if isinstance(raw_timeout, (int, float)):
        return float(raw_timeout)
    return None


def _flag_max_attempts(args: argparse.Namespace) -> int | None:
    """Read the ``--max-attempts`` flag, or ``None`` when absent."""
    raw_attempts = getattr(args, "max_attempts", None)
    if isinstance(raw_attempts, bool):
        return None
    if isinstance(raw_attempts, int):
        return raw_attempts
    return None


def main(argv: Sequence[str] | None = None) -> int:
    """Run ``agentfleet``; return the process exit code (spec section 4 class)."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    use_json = bool(args.global_json or getattr(args, "json", False))
    docker = client.docker_bin(args.global_docker or getattr(args, "docker", None))
    context = client.docker_context(args.global_context or getattr(args, "context", None))
    try:
        timeout_override = _resolve_timeout(
            _flag_timeout(args), mutation=args.operation in _MUTATION_OPERATIONS
        )
        max_attempts = _resolve_max_attempts(_flag_max_attempts(args))
    except client.ClientError as exc:
        return _print_client_error(exc, use_json)
    if args.operation == "ls":
        return _run_ls(
            docker, use_json, context, timeout_override=timeout_override, max_attempts=max_attempts
        )
    if args.operation == "identity":
        return _run_identity(
            docker,
            str(args.instance),
            use_json,
            context,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
        )
    if args.operation == "status":
        return _run_status(
            docker,
            str(args.instance),
            use_json,
            context,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
        )
    if args.operation in ("stop", "resume"):
        return _run_mutation(
            docker,
            str(args.instance),
            str(args.operation),
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            context=context,
        )
    if args.operation == "stop-after":
        return _run_mutation(
            docker,
            str(args.instance),
            "stop-after",
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            capability="stop-after",
            argv_prefix=["stop", "--after", str(args.after)],
            context=context,
        )
    if args.operation == "next-issue":
        return _run_mutation(
            docker,
            str(args.instance),
            "next-issue",
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            capability="next-issue",
            argv_prefix=["next", "issue", str(args.issue)],
            context=context,
        )
    if args.operation == "handoff":
        return _run_mutation(
            docker,
            str(args.instance),
            "handoff",
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            capability="operator-handoff",
            argv_prefix=["handoff", "now"],
            context=context,
        )
    if args.operation == "recovery-retry":
        return _run_mutation(
            docker,
            str(args.instance),
            "recovery-retry",
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            capability="recovery-retry",
            argv_prefix=["recovery", "retry", str(args.attempt_id)],
            context=context,
        )
    if args.operation == "recovery-release":
        return _run_mutation(
            docker,
            str(args.instance),
            "recovery-release",
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            capability="recovery-release",
            argv_prefix=[
                "recovery",
                "release",
                str(args.attempt_id),
                "--saved-at",
                str(args.saved_at),
            ],
            context=context,
        )
    if args.operation == "errors-reset":
        return _run_mutation(
            docker,
            str(args.instance),
            "errors-reset",
            str(args.expect_repo),
            args.request_id if isinstance(args.request_id, str) else None,
            use_json,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
            capability="errors-reset",
            argv_prefix=["errors", "reset"],
            context=context,
        )
    if args.operation == "command":
        return _run_command(
            docker,
            str(args.instance),
            str(args.request_id),
            use_json,
            context,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
        )
    if args.operation == "queue":
        return _run_queue(
            docker,
            str(args.instance),
            use_json,
            args.limit if isinstance(getattr(args, "limit", None), str) else None,
            context,
            timeout_override=timeout_override,
            max_attempts=max_attempts,
        )
    if args.operation == "attempts":
        attempts_op = str(getattr(args, "attempts_operation", ""))
        if attempts_op in ("ls", "list"):
            limit = args.limit if isinstance(getattr(args, "limit", None), str) else None
            before = args.before if isinstance(getattr(args, "before", None), str) else None
            return _run_attempts_list(
                docker,
                str(args.instance),
                use_json,
                limit,
                before,
                context,
                timeout_override=timeout_override,
                max_attempts=max_attempts,
            )
        if attempts_op == "show":
            return _run_attempts_show(
                docker,
                str(args.instance),
                str(args.attempt_id),
                use_json,
                context,
                timeout_override=timeout_override,
                max_attempts=max_attempts,
            )
        if attempts_op == "export":
            paths = list(getattr(args, "paths", []) or [])
            output = getattr(args, "output", None)
            return _run_attempts_export(
                docker,
                str(args.instance),
                str(args.attempt_id),
                paths,
                str(output) if isinstance(output, str) else None,
                timeout_override=timeout_override,
                max_attempts=max_attempts,
                context=context,
            )
    doc = client.ClientError("client.usage", f"unknown operation {args.operation!r}").document()
    sys.stdout.write(json.dumps(doc, sort_keys=True) + "\n")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
