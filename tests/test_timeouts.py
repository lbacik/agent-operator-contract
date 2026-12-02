"""Timeout overrides and Transport Failure retries: the operator-facing seam.

Fast in-process tests for ``client.run_with_retry``,
``client.is_transport_failure`` and the ``agentfleet`` flag/env resolution
(``--timeout`` → class variable → ``AGENTFLEET_TIMEOUT`` → §3.3 defaults).
The slow end-to-end proofs (a 20 s producer, one timeout then success) replay
through ``fake_docker`` in ``tests/test_consumer.py``.
"""

from __future__ import annotations

import json
import subprocess

import pytest

from agent_operator_contract import agentfleet, client


def test_is_transport_failure_only_without_envelope() -> None:
    assert client.is_transport_failure(client.ExecFailedError("timed out after 15.0s"))
    assert client.is_transport_failure(client.DockerUnavailableError("no daemon"))
    assert not client.is_transport_failure(client.MalformedStdoutError("not JSON"))
    assert not client.is_transport_failure(client.ClientError("client.unknown_instance", "nope"))
    assert not client.is_transport_failure(ValueError("nope"))


def test_run_with_retry_returns_first_success() -> None:
    calls: list[int] = []

    def func() -> str:
        calls.append(1)
        return "ok"

    assert client.run_with_retry(func, max_attempts=3) == "ok"
    assert len(calls) == 1


def test_run_with_retry_never_retries_a_definitive_error() -> None:
    calls: list[int] = []

    def func() -> str:
        calls.append(1)
        raise client.MalformedStdoutError("not JSON")

    with pytest.raises(client.MalformedStdoutError):
        client.run_with_retry(func, max_attempts=3)
    assert len(calls) == 1


def test_run_with_retry_retries_a_transport_failure_then_returns() -> None:
    calls: list[int] = []
    seen: list[tuple[str, int, int]] = []
    failures = [
        client.ExecFailedError("timed out after 0.2s"),
        client.DockerUnavailableError("no daemon"),
    ]

    def func() -> str:
        calls.append(1)
        if len(calls) <= len(failures):
            raise failures[len(calls) - 1]
        return "ok"

    result = client.run_with_retry(
        func,
        max_attempts=3,
        sleep=lambda _: None,
        on_retry=lambda exc, nxt, total: seen.append((exc.code, nxt, total)),
    )

    assert result == "ok"
    assert len(calls) == 3
    assert seen == [("client.exec_failed", 2, 3), ("client.docker_unavailable", 3, 3)]


def test_run_with_retry_exhausted_raises_the_last_failure() -> None:
    sleeps: list[float] = []

    def func() -> str:
        raise client.ExecFailedError("timed out after 0.2s")

    with pytest.raises(client.ExecFailedError, match="timed out"):
        client.run_with_retry(func, max_attempts=3, sleep=sleeps.append)

    assert sleeps == [0.05, 0.1]


def test_run_with_retry_clamps_attempts_below_one() -> None:
    calls: list[int] = []

    def func() -> str:
        calls.append(1)
        raise client.ExecFailedError("timed out after 0.2s")

    with pytest.raises(client.ExecFailedError):
        client.run_with_retry(func, max_attempts=0, sleep=lambda _: None)

    assert len(calls) == 1


def test_resolve_timeout_flag_class_env_general_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        agentfleet.TIMEOUT_ENV_VAR,
        agentfleet.MUTATION_TIMEOUT_ENV_VAR,
        agentfleet.MAX_ATTEMPTS_ENV_VAR,
    ):
        monkeypatch.delenv(name, raising=False)

    assert agentfleet._resolve_timeout(None) is None
    assert agentfleet._resolve_timeout(5.0) == 5.0
    assert agentfleet._resolve_timeout(0.0) is None
    assert agentfleet._resolve_timeout(-2.0) is None

    monkeypatch.setenv(agentfleet.TIMEOUT_ENV_VAR, "60")
    assert agentfleet._resolve_timeout(None) == 60.0
    assert agentfleet._resolve_timeout(None, mutation=True) == 60.0

    monkeypatch.setenv(agentfleet.MUTATION_TIMEOUT_ENV_VAR, "7")
    assert agentfleet._resolve_timeout(None, mutation=True) == 7.0
    assert agentfleet._resolve_timeout(None, mutation=False) == 60.0
    assert agentfleet._resolve_timeout(5.0, mutation=True) == 5.0


@pytest.mark.parametrize("value", ["60s", "0", "-3", "nan", "inf", "abc", ""])
def test_resolve_timeout_invalid_general_env_is_usage(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.delenv(agentfleet.MUTATION_TIMEOUT_ENV_VAR, raising=False)
    if value == "":
        monkeypatch.delenv(agentfleet.TIMEOUT_ENV_VAR, raising=False)
        assert agentfleet._resolve_timeout(None) is None
        return
    monkeypatch.setenv(agentfleet.TIMEOUT_ENV_VAR, value)

    with pytest.raises(client.ClientError) as exc_info:
        agentfleet._resolve_timeout(None)

    assert exc_info.value.code == "client.usage"
    assert exc_info.value.exit_code == 2
    assert agentfleet.TIMEOUT_ENV_VAR in str(exc_info.value)


def test_resolve_timeout_invalid_class_env_is_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(agentfleet.TIMEOUT_ENV_VAR, raising=False)
    monkeypatch.setenv(agentfleet.MUTATION_TIMEOUT_ENV_VAR, "abc")

    with pytest.raises(client.ClientError) as exc_info:
        agentfleet._resolve_timeout(None, mutation=True)

    assert exc_info.value.code == "client.usage"
    assert agentfleet.MUTATION_TIMEOUT_ENV_VAR in str(exc_info.value)


def test_resolve_max_attempts_flag_env_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(agentfleet.MAX_ATTEMPTS_ENV_VAR, raising=False)

    assert agentfleet._resolve_max_attempts(None) == 3
    assert agentfleet._resolve_max_attempts(5) == 5
    assert agentfleet._resolve_max_attempts(0) == 1

    monkeypatch.setenv(agentfleet.MAX_ATTEMPTS_ENV_VAR, "4")
    assert agentfleet._resolve_max_attempts(None) == 4
    assert agentfleet._resolve_max_attempts(5) == 5


@pytest.mark.parametrize("value", ["2.5", "0", "-1", "abc", "3.0"])
def test_resolve_max_attempts_invalid_env_is_usage(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv(agentfleet.MAX_ATTEMPTS_ENV_VAR, value)

    with pytest.raises(client.ClientError) as exc_info:
        agentfleet._resolve_max_attempts(None)

    assert exc_info.value.code == "client.usage"
    assert exc_info.value.exit_code == 2
    assert agentfleet.MAX_ATTEMPTS_ENV_VAR in str(exc_info.value)


def _install_subprocess_fake(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[list[str], float | None]]:
    """Fake ``subprocess.run``: record (argv, timeout), serve one instance."""
    instance_id = "a" * 64
    seen: list[tuple[list[str], float | None]] = []

    def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        timeout = kwargs.get("timeout")
        assert isinstance(timeout, (int, float))
        seen.append((list(cmd), float(timeout)))
        sub = cmd[1]
        if sub == "ps":
            return subprocess.CompletedProcess(cmd, 0, (instance_id + "\n").encode(), b"")
        if sub == "inspect":
            entry = {
                "Id": instance_id,
                "Config": {
                    "Labels": {
                        client.CONTRACT_LABEL: "1",
                        client.INSTANCE_LABEL: "web-1",
                        client.BACKEND_LABEL: "coding-agent",
                        client.EXEC_USER_LABEL: "agent",
                    }
                },
                "State": {"Status": "running", "Running": True},
            }
            return subprocess.CompletedProcess(cmd, 0, json.dumps([entry]).encode(), b"")
        if sub == "exec":
            agentctl = cmd[cmd.index("/usr/local/bin/agentctl") + 3 :]
            if agentctl == ["identity"]:
                result: dict[str, object] = {
                    "backend": "coding-agent",
                    "agent_version": "0.9.0",
                    "contract": {"major": 1, "minor": 2},
                    "repository": "example-owner/example-repo",
                    "mode": "online",
                    "process_started_at": "2026-11-06T08:00:00Z",
                    "capabilities": ["stop-after", "next-issue"],
                }
            elif agentctl[:2] == ["attempts", "list"]:
                result = {"attempts": [], "next_cursor": None}
            elif agentctl == ["status"]:
                result = {}
            else:
                result = {
                    "command": {
                        "request_id": "req-1a2b3c4d5e6f",
                        "acknowledgement": "accepted",
                    },
                    "replayed": False,
                }
            envelope = {"contract": "1.0", "ok": True, "result": result}
            return subprocess.CompletedProcess(cmd, 0, json.dumps(envelope).encode(), b"")
        raise AssertionError(f"unexpected docker call: {cmd!r}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    for name in (
        "AGENTFLEET_DOCKER",
        "AGENTFLEET_CONTEXT",
        agentfleet.TIMEOUT_ENV_VAR,
        agentfleet.MUTATION_TIMEOUT_ENV_VAR,
        agentfleet.MAX_ATTEMPTS_ENV_VAR,
    ):
        monkeypatch.delenv(name, raising=False)
    return seen


def _timeouts_of(seen: list[tuple[list[str], float | None]], subcommand: str) -> list[float]:
    """The Docker-call timeouts of the calls serving one agentfleet command."""
    timeouts: list[float] = []
    for argv, timeout in seen:
        if argv[1] == subcommand and timeout is not None:
            timeouts.append(timeout)
    return timeouts


def test_docker_calls_pin_class_defaults_without_override(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _install_subprocess_fake(monkeypatch)

    assert agentfleet.main(["ls"]) == 0
    assert [timeout for _, timeout in seen] == [10.0, 10.0]

    seen.clear()
    assert agentfleet.main(["attempts", "ls", "web-1", "--json"]) == 0
    assert _timeouts_of(seen, "ps") == [10.0]
    assert _timeouts_of(seen, "inspect") == [10.0]
    assert _timeouts_of(seen, "exec") == [15.0]

    seen.clear()
    assert agentfleet.main(["status", "web-1", "--json"]) == 0
    assert _timeouts_of(seen, "exec") == [10.0]

    seen.clear()
    assert (
        agentfleet.main(
            [
                "stop",
                "web-1",
                "--expect-repo",
                "example-owner/example-repo",
                "--request-id",
                "req-1a2b3c4d5e6f",
            ]
        )
        == 0
    )
    assert _timeouts_of(seen, "ps") == [10.0]
    assert _timeouts_of(seen, "inspect") == [10.0]
    assert _timeouts_of(seen, "exec") == [10.0, 15.0]
    capsys.readouterr()


def test_timeout_flag_applies_to_every_docker_call(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _install_subprocess_fake(monkeypatch)

    assert agentfleet.main(["attempts", "ls", "web-1", "--json", "--timeout", "60"]) == 0
    assert {timeout for _, timeout in seen} == {60.0}

    seen.clear()
    assert (
        agentfleet.main(
            [
                "stop",
                "web-1",
                "--expect-repo",
                "example-owner/example-repo",
                "--request-id",
                "req-1a2b3c4d5e6f",
                "--timeout",
                "60",
            ]
        )
        == 0
    )
    assert {timeout for _, timeout in seen} == {60.0}
    capsys.readouterr()


def test_general_timeout_env_applies_to_every_docker_call(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _install_subprocess_fake(monkeypatch)
    monkeypatch.setenv(agentfleet.TIMEOUT_ENV_VAR, "60")

    assert agentfleet.main(["identity", "web-1", "--json"]) == 0
    assert {timeout for _, timeout in seen} == {60.0}
    capsys.readouterr()


def test_mutation_class_timeout_env_wins_over_general_env(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    seen = _install_subprocess_fake(monkeypatch)
    monkeypatch.setenv(agentfleet.TIMEOUT_ENV_VAR, "60")
    monkeypatch.setenv(agentfleet.MUTATION_TIMEOUT_ENV_VAR, "7")

    assert (
        agentfleet.main(
            [
                "stop",
                "web-1",
                "--expect-repo",
                "example-owner/example-repo",
                "--request-id",
                "req-1a2b3c4d5e6f",
            ]
        )
        == 0
    )
    assert {timeout for _, timeout in seen} == {7.0}
    capsys.readouterr()
