"""Consumer suite: `agentfleet` against the replaying fake `docker`.

The consumer boundary is the `docker` executable: `agentfleet` talks to
Docker only through the configurable `docker` CLI via subprocess. The fake
(`tests/consumer/fake_docker`) stands in for `docker`: it serves a described
Fleet for listing and inspection, answers `exec` of `agentctl` by replaying
fixtures matched on argv, and records every invocation so these tests can
assert what the consumer sent. No real daemon, container or network is used.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from agent_operator_contract import agentfleet, client, documents

REPO_ROOT = Path(__file__).parent.parent
FAKE_DOCKER = REPO_ROOT / "tests" / "consumer" / "fake_docker"
FIXTURES_DIR = REPO_ROOT / "src" / "agent_operator_contract" / "fixtures" / "agentctl"

CLIENT_ENVELOPE_SCHEMA = documents.load_schema("client-envelope")
LS_SCHEMA = documents.load_schema("ls")
CLIENT_ENVELOPE_VALIDATOR = Draft202012Validator(CLIENT_ENVELOPE_SCHEMA)
LS_VALIDATOR = Draft202012Validator(LS_SCHEMA)

FLEET: dict[str, Any] = {
    "containers": [
        {
            "id": "a" * 64,
            "name": "web-1",
            "backend": "coding-agent",
            "contract": "1",
            "exec_user": "agent",
            "state": "running",
        },
        {
            "id": "b" * 64,
            "name": "web-2",
            "backend": "simple-coding-agent",
            "contract": "1",
            "exec_user": "agent",
            "state": "exited",
            "image": "sha256:offline-image-web-2",
            "volumes": [{"name": "stub-data", "path": "/data"}],
            "binds": [{"source": "/host/cfg", "path": "/cfg"}],
        },
        {
            "id": "c" * 64,
            "name": "dup",
            "backend": "coding-agent",
            "contract": "1",
            "exec_user": "agent",
            "state": "running",
        },
        {
            "id": "d" * 64,
            "name": "dup",
            "backend": "coding-agent",
            "contract": "1",
            "exec_user": "agent",
            "state": "exited",
        },
        {
            "id": "e" * 64,
            "name": "worker-run-1",
            "backend": "coding-agent",
            "contract": "1",
            "exec_user": "agent",
            "state": "running",
            "oneoff": True,
        },
    ]
}


@pytest.fixture
def consumer_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Fleet file, fixture dir and invocation log wired to the fake docker."""
    fleet_file = tmp_path / "fleet.json"
    fleet_file.write_text(json.dumps(FLEET), encoding="utf-8")
    log_file = tmp_path / "docker.log"
    log_file.write_text("", encoding="utf-8")
    env = {
        **os.environ,
        "AGENTFLEET_DOCKER": str(FAKE_DOCKER),
        "FAKE_DOCKER_FLEET": str(fleet_file),
        "FAKE_DOCKER_FIXTURES": str(FIXTURES_DIR),
        "FAKE_DOCKER_LOG": str(log_file),
    }
    monkeypatch.setenv("AGENTFLEET_DOCKER", str(FAKE_DOCKER))
    monkeypatch.setenv("FAKE_DOCKER_FLEET", str(fleet_file))
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(FIXTURES_DIR))
    monkeypatch.setenv("FAKE_DOCKER_LOG", str(log_file))
    return {"fleet": str(fleet_file), "log": str(log_file), "env": env}


def _run_agentfleet(args: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [sys.executable, "-m", "agent_operator_contract.agentfleet", *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        env=env,
        cwd=REPO_ROOT,
        timeout=60,
    )


def _recorded(env: dict[str, Any]) -> list[dict[str, Any]]:
    log = Path(env["log"])
    entries = []
    for line in log.read_text(encoding="utf-8").splitlines():
        if line.strip():
            entries.append(json.loads(line))
    return entries


def test_ls_lists_members_ignores_oneoff_and_flags_duplicates(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["ls"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "web-1" in out
    assert "coding-agent" in out
    assert "web-2" in out
    assert "worker-run-1" not in out
    assert "oneoff" not in out.lower().replace("worker-run-1", "")
    dup_lines = [line for line in out.splitlines() if "dup" in line.split()]
    assert len(dup_lines) == 2
    assert all("duplicate" in line.lower() for line in dup_lines)


def test_ls_uses_only_labels_and_no_exec(consumer_env: dict[str, Any]) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["ls"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    assert recorded, "fake must record docker invocations"
    assert all(entry["argv"][0] in ("ps", "inspect") for entry in recorded)
    assert not any(entry["argv"][0] == "exec" for entry in recorded)


def test_ls_json_validates_against_schema(consumer_env: dict[str, Any]) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["ls", "--json"], env)

    assert completed.returncode == 0
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_ls(doc) == []
    assert LS_VALIDATOR.is_valid(doc)
    names = [item["name"] for item in doc["instances"]]
    assert "web-1" in names
    assert "web-2" in names
    assert "worker-run-1" not in names
    web1 = next(item for item in doc["instances"] if item["name"] == "web-1")
    assert web1["backend"] == "coding-agent"
    assert web1["contract"] == "1"
    assert web1["state"] == "running"
    assert web1["duplicate"] is False
    dups = [item for item in doc["instances"] if item["name"] == "dup"]
    assert len(dups) == 2
    assert all(item["duplicate"] is True for item in dups)


def test_identity_json_passthrough_is_byte_for_byte(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    fixture = json.loads((FIXTURES_DIR / "identity.json").read_text(encoding="utf-8"))
    expected_stdout: str = fixture["stdout"]
    completed = _run_agentfleet(["identity", "web-1", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == expected_stdout


def test_identity_exec_argv_has_contract_first_and_no_tty(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["identity", "web-1", "--json"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    execs = [entry for entry in recorded if entry["argv"][0] == "exec"]
    assert len(execs) == 1
    argv: list[str] = execs[0]["argv"]
    assert "-t" not in argv
    assert "--tty" not in argv
    assert "-i" not in argv
    assert "-it" not in argv
    assert "--user" in argv
    user_index = argv.index("--user")
    assert argv[user_index + 1] == "agent"
    agentctl_index = argv.index("/usr/local/bin/agentctl")
    agentctl_argv = argv[agentctl_index + 1 :]
    assert agentctl_argv[:2] == ["--contract", "1"]
    assert agentctl_argv[2:] == ["identity"]


def test_identity_human_output(consumer_env: dict[str, Any]) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["identity", "web-1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "coding-agent" in out
    assert "example-owner/example-repo" in out


STATUS_FIXTURES = [
    "status-starting",
    "status-recovering",
    "status-recovering-retained",
    "status-idle",
    "status-active",
    "status-draining",
    "status-paused",
    "status-simple-coding-agent",
    "offline-status-halted",
]


def _fixture_env(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    names: list[str],
    extra: dict[str, Any] | None = None,
) -> dict[str, str]:
    """A fixture dir with exactly the named recordings, plus inline extras.

    Mutation tests need an ``identity`` recording (the precheck) next to the
    mutation recording; ``extra`` maps a file stem to a fixture document that
    is written inline for caller-chosen request IDs and repositories.
    """
    isolated = tmp_path / "isolated-fixtures"
    isolated.mkdir(exist_ok=True)
    for name in names:
        (isolated / f"{name}.json").write_text(
            (FIXTURES_DIR / f"{name}.json").read_text(encoding="utf-8"), encoding="utf-8"
        )
    for stem, doc in (extra or {}).items():
        (isolated / f"{stem}.json").write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    return env


def _exec_argvs(recorded: list[dict[str, Any]]) -> list[list[str]]:
    return [
        entry["argv"][entry["argv"].index("/usr/local/bin/agentctl") + 1 :]
        for entry in recorded
        if entry["argv"][0] == "exec"
    ]


def _run_argvs(recorded: list[dict[str, Any]]) -> list[list[str]]:
    """The full docker argv of every recorded Offline Read ``run``."""
    return [entry["argv"] for entry in recorded if entry["argv"][0] == "run"]


def _agentctl_argvs_of_run(run_argv: list[str]) -> list[str]:
    """The agentctl args of one recorded ``run`` (everything after the image)."""
    entrypoint = run_argv.index("--entrypoint")
    assert run_argv[entrypoint + 1] == "/usr/local/bin/agentctl"
    return run_argv[entrypoint + 3 :]


def _status_env(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> dict[str, str]:
    """A fixture dir with one status recording: every status argv collides.

    All online status fixtures share ``argv == ["--contract", "1", "status"]``
    and the fake replays the first match, so ``--json`` verbatim and human
    output are tested against an isolated dir with a single recording.
    """
    isolated = tmp_path / "status-fixtures"
    isolated.mkdir(exist_ok=True)
    (isolated / f"{name}.json").write_text(
        (FIXTURES_DIR / f"{name}.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    return env


def test_status_json_passthrough_is_byte_for_byte(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _status_env(consumer_env, tmp_path, monkeypatch, "status-active")
    fixture = json.loads((FIXTURES_DIR / "status-active.json").read_text(encoding="utf-8"))
    expected_stdout: str = fixture["stdout"]
    completed = _run_agentfleet(["status", "web-1", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == expected_stdout


def test_status_exec_argv_has_contract_first_and_no_tty(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _status_env(consumer_env, tmp_path, monkeypatch, "status-active")
    completed = _run_agentfleet(["status", "web-1", "--json"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    execs = [entry for entry in recorded if entry["argv"][0] == "exec"]
    assert len(execs) == 1
    argv: list[str] = execs[0]["argv"]
    assert "-t" not in argv
    assert "--tty" not in argv
    assert "-i" not in argv
    assert "-it" not in argv
    assert "--user" in argv
    user_index = argv.index("--user")
    assert argv[user_index + 1] == "agent"
    agentctl_index = argv.index("/usr/local/bin/agentctl")
    agentctl_argv = argv[agentctl_index + 1 :]
    assert agentctl_argv == ["--contract", "1", "status"]


def test_status_human_output_shows_units_bases_and_freshness(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _status_env(consumer_env, tmp_path, monkeypatch, "status-active")
    completed = _run_agentfleet(["status", "web-1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "118 count (measured)" in out
    assert "tokens (measured)" in out
    assert "cache_hit_rate: unknown ratio (unavailable)" in out
    assert "unknown" in out
    assert "cache_hit_rate: 0" not in out
    assert "observed 2026-11-06T09:12:05Z" in out
    assert "observed 2026-11-06T09:12:04Z" in out


def test_status_human_output_shows_the_spend_breakdown(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _status_env(consumer_env, tmp_path, monkeypatch, "status-active-1-1")
    completed = _run_agentfleet(["status", "web-1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "by_origin:" in out
    assert "  main:\n    input_tokens: 52000 tokens (measured)" in out
    assert "    cost_usd: 2.71 usd (estimated)" in out
    assert "    effective_tokens: unknown tokens (unavailable) - not recorded" in out
    assert "context_threshold: 140000 tokens (configured)" in out
    assert "subagents_running: 1 count (measured)" in out


def test_status_human_output_renders_an_unknown_origin_as_unknown() -> None:
    doc = json.loads(documents.load_fixture("status-active-1-1")["stdout"])["result"]
    by_origin = doc["current_attempt"]["budget"]["by_origin"]
    by_origin["compaction"] = by_origin.pop("main")

    out = agentfleet._human_status(doc)

    assert "  unknown (compaction):" in out
    assert out.index("  subagent:") < out.index("  handoff:") < out.index("  unknown (compaction):")


def test_status_human_output_for_idle_shows_no_attempt(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _status_env(consumer_env, tmp_path, monkeypatch, "status-idle")
    completed = _run_agentfleet(["status", "web-1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "instance: idle" in out
    assert "current_attempt: none" in out


def test_status_stopped_reads_offline_with_readonly_mounts(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stopped instance is read through ``docker run``, never ``exec``.

    The Offline Read re-runs the stopped container's image with every volume
    and bind mount re-mounted read-only at the same destination, ``--network
    none``, the exec user, and ``--rm`` (spec section 3.2).
    """
    env = _status_env(consumer_env, tmp_path, monkeypatch, "offline-status-halted")
    fixture = json.loads((FIXTURES_DIR / "offline-status-halted.json").read_text(encoding="utf-8"))
    completed = _run_agentfleet(["status", "web-2", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    recorded = _recorded(consumer_env)
    assert not any(entry["argv"][0] == "exec" for entry in recorded)
    runs = _run_argvs(recorded)
    assert len(runs) == 1
    assert runs[0] == [
        "run",
        "--rm",
        "--network",
        "none",
        "--user",
        "agent",
        "--mount",
        "type=volume,src=stub-data,dst=/data,readonly",
        "--mount",
        "type=bind,src=/host/cfg,dst=/cfg,readonly",
        "--entrypoint",
        "/usr/local/bin/agentctl",
        "sha256:offline-image-web-2",
        "--contract",
        "1",
        "--offline",
        "status",
    ]


def test_stop_stopped_is_refused_client_side_with_no_agentctl(
    consumer_env: dict[str, Any],
) -> None:
    """A mutation on a stopped instance is refused before anything is sent.

    ``agentfleet stop <stopped>`` exits with ``client.instance_stopped`` and
    the fake records no ``agentctl`` invocation at all (neither ``exec`` nor
    an Offline Read ``run``); only discovery (``ps``/``inspect``) runs.
    """
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(
        ["stop", "web-2", "--expect-repo", "example-owner/example-repo", "--json"], env
    )

    table = documents.client_table()
    assert completed.returncode == int(table["client.instance_stopped"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert CLIENT_ENVELOPE_VALIDATOR.is_valid(doc)
    assert doc["error"]["code"] == "client.instance_stopped"
    recorded = _recorded(consumer_env)
    assert _exec_argvs(recorded) == []
    assert _run_argvs(recorded) == []
    assert all(entry["argv"][0] in ("ps", "inspect") for entry in recorded)


def test_offline_read_of_running_container_is_refused(
    consumer_env: dict[str, Any],
) -> None:
    """Building an Offline Read target for a running container fails client-side."""
    fleet = client.discover(str(FAKE_DOCKER))
    instance = client.resolve(fleet, "web-1")

    with pytest.raises(client.InstanceRunningError) as exc_info:
        client.inspect_offline_target(str(FAKE_DOCKER), instance)

    assert exc_info.value.code == "client.instance_running"


def test_status_paused_is_refused_with_no_run(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A paused container still has a live engine, so no Offline Read runs.

    ``docker ps`` reports paused containers as up, and the engine owns the
    volume while paused; ``agentfleet status <paused>`` exits with
    ``client.instance_running`` and records neither ``exec`` nor ``run``.
    """
    fleet = {
        "containers": [
            {
                "id": "f" * 64,
                "name": "paused-1",
                "backend": "coding-agent",
                "contract": "1",
                "exec_user": "agent",
                "state": "paused",
            }
        ]
    }
    fleet_file = tmp_path / "paused-fleet.json"
    fleet_file.write_text(json.dumps(fleet), encoding="utf-8")
    monkeypatch.setenv("FAKE_DOCKER_FLEET", str(fleet_file))
    env = {**consumer_env["env"], "FAKE_DOCKER_FLEET": str(fleet_file)}
    completed = _run_agentfleet(["status", "paused-1", "--json"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.instance_running"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.instance_running"
    recorded = _recorded(consumer_env)
    assert _exec_argvs(recorded) == []
    assert _run_argvs(recorded) == []
    assert all(entry["argv"][0] in ("ps", "inspect") for entry in recorded)


def test_offline_docker_argv_mounts_everything_read_only() -> None:
    """The Offline Read argv pins the spec section 3.2 shape exactly."""
    target = client.OfflineTarget(
        image="sha256:abc",
        mounts=(
            client.VolumeMount("volume", "stub-data", "/data"),
            client.VolumeMount("bind", "/host/cfg", "/cfg"),
        ),
        exec_user="agent",
    )

    assert client.offline_docker_argv(target, ["status"]) == [
        "run",
        "--rm",
        "--network",
        "none",
        "--user",
        "agent",
        "--mount",
        "type=volume,src=stub-data,dst=/data,readonly",
        "--mount",
        "type=bind,src=/host/cfg,dst=/cfg,readonly",
        "--entrypoint",
        "/usr/local/bin/agentctl",
        "sha256:abc",
        "--contract",
        "1",
        "--offline",
        "status",
    ]


@pytest.mark.parametrize("name", STATUS_FIXTURES)
def test_status_fixtures_are_success_snapshots(name: str) -> None:
    fixture = documents.load_fixture(name)
    doc = json.loads(fixture["stdout"])

    assert documents.validate_envelope(doc) == []
    assert documents.validate_status(doc["result"]) == []
    assert documents.classify_fixture(fixture) == "success"
    assert documents.load_fixture_index()["fixtures"][name]["classification"] == "success"


def test_identity_duplicate_fails_with_client_error_and_no_exec(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["identity", "dup", "--json"], env)

    table = documents.client_table()
    expected_exit = int(table["client.duplicate_instance"]["exit_code"])
    assert completed.returncode == expected_exit
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert CLIENT_ENVELOPE_VALIDATOR.is_valid(doc)
    assert doc["error"]["code"] == "client.duplicate_instance"
    recorded = _recorded(consumer_env)
    assert not any(entry["argv"][0] == "exec" for entry in recorded)


def test_identity_unknown_fails_with_client_error(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["identity", "nope", "--json"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.unknown_instance"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.unknown_instance"
    recorded = _recorded(consumer_env)
    assert not any(entry["argv"][0] == "exec" for entry in recorded)


def test_docker_unavailable_fails_with_client_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fleet_file = tmp_path / "fleet.json"
    fleet_file.write_text(json.dumps(FLEET), encoding="utf-8")
    log_file = tmp_path / "docker.log"
    log_file.write_text("", encoding="utf-8")
    env = {
        **os.environ,
        "AGENTFLEET_DOCKER": "/nonexistent/docker-for-test",
        "FAKE_DOCKER_FLEET": str(fleet_file),
        "FAKE_DOCKER_LOG": str(log_file),
    }
    completed = _run_agentfleet(["ls"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.docker_unavailable"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.docker_unavailable"


def test_client_table_exit_classes_match_spec_section_4() -> None:
    table = documents.client_table()
    producer = documents.error_table()
    allowed = set(entry["exit_code"] for entry in producer.values()) | {2}
    for code, entry in table.items():
        assert code.startswith("client."), code
        assert entry["exit_code"] in (0, 1, 2, 3, 4, 5, 6, 7), code
        assert entry["exit_code"] in allowed, code
        assert isinstance(entry["retryable"], bool), code

    assert table["client.unknown_instance"]["exit_code"] == 5
    assert table["client.duplicate_instance"]["exit_code"] == 1
    assert table["client.docker_unavailable"]["exit_code"] == 6
    assert table["client.usage"]["exit_code"] == 2


def test_client_envelope_schema_matches_generated_output() -> None:
    script = REPO_ROOT / "scripts" / "generate_schemas.py"
    completed = subprocess.run(
        [sys.executable, str(script), "--check"],
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout


def test_client_envelope_schema_enum_matches_client_table() -> None:
    enum = CLIENT_ENVELOPE_SCHEMA["properties"]["error"]["properties"]["code"]["enum"]

    assert set(enum) == set(documents.client_table())


def test_ls_schema_patterns_match_library() -> None:
    item = LS_SCHEMA["properties"]["instances"]["items"]["properties"]

    assert item["name"]["pattern"] == documents.INSTANCE_NAME_PATTERN
    assert item["contract"]["pattern"] == documents.CONTRACT_MAJOR_PATTERN


def _masked_stop_fixture(source: str, placeholder: str) -> dict[str, Any]:
    """Copy a fixture, replacing its request ID with a positional placeholder.

    The fake matches ``--request-id`` by position and substitutes the ID the
    consumer actually sent, so a test for a generated ID stages its fixtures
    with a placeholder the consumer never sends.
    """
    doc = dict(json.loads((FIXTURES_DIR / f"{source}.json").read_text(encoding="utf-8")))
    argv = list(doc["argv"])
    old_id = argv[argv.index("--request-id") + 1]
    argv[argv.index("--request-id") + 1] = placeholder
    doc["argv"] = argv
    doc["stdout"] = str(doc["stdout"]).replace(old_id, placeholder)
    doc["stderr"] = str(doc.get("stderr", "")).replace(old_id, placeholder)
    return doc


def _stop_fixture(request_id: str, sequence: int = 7, replayed: bool = False) -> dict[str, Any]:
    record = {
        "acknowledgement": "accepted",
        "arguments": {},
        "created_at": "2026-11-06T09:12:03Z",
        "detail": "finish the active attempt, then close intake",
        "kind": "stop",
        "repository": "example-owner/example-repo",
        "request_id": request_id,
        "sequence": sequence,
        "updated_at": "2026-11-06T09:12:03Z",
    }
    stdout = json.dumps(
        {"contract": "1.0", "ok": True, "result": {"command": record, "replayed": replayed}},
        sort_keys=True,
        separators=(",", ":"),
    )
    return {
        "argv": [
            "--contract",
            "1",
            "stop",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
        "exit_code": 0,
        "stdout": stdout + "\n",
        "stderr": "",
    }


@pytest.mark.parametrize("operation", ["stop", "resume"])
def test_mutation_without_expect_repo_is_usage_and_sends_nothing(
    consumer_env: dict[str, Any], operation: str
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet([operation, "web-1"], env)

    assert completed.returncode == 2
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert CLIENT_ENVELOPE_VALIDATOR.is_valid(doc)
    assert doc["error"]["code"] == "client.usage"
    recorded = _recorded(consumer_env)
    assert not any(entry["argv"][0] == "exec" for entry in recorded)


def test_stop_with_supplied_request_id_sends_exactly_that_id(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-C0FFEE01"
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["identity"],
        {"stop-custom": _stop_fixture(request_id)},
    )
    completed = _run_agentfleet(
        [
            "stop",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    assert exec_argvs[0] == ["--contract", "1", "identity"]
    assert exec_argvs[1] == [
        "--contract",
        "1",
        "stop",
        "--request-id",
        request_id,
        "--expect-repo",
        "example-owner/example-repo",
    ]


def test_resume_with_supplied_request_id_replays_the_fixture(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity", "resume-accepted"])
    request_id = "req-4d5e6f7a8b9c"
    completed = _run_agentfleet(
        [
            "resume",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    assert exec_argvs[0] == ["--contract", "1", "identity"]
    assert exec_argvs[1] == [
        "--contract",
        "1",
        "resume",
        "--request-id",
        request_id,
        "--expect-repo",
        "example-owner/example-repo",
    ]


def test_mutation_never_sent_when_contract_major_mismatches(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mismatch = dict(
        json.loads((FIXTURES_DIR / "contract-mismatch.json").read_text(encoding="utf-8"))
    )
    mismatch["argv"] = ["--contract", "1", "identity"]
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, [], {"identity": mismatch})
    completed = _run_agentfleet(
        ["stop", "web-1", "--expect-repo", "example-owner/example-repo"],
        env,
    )

    assert completed.returncode == 4
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    assert exec_argvs == [["--contract", "1", "identity"]]


def test_command_read_replays_the_fixture(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["command-found"])
    completed = _run_agentfleet(["command", "web-1", "req-3f1c9a2b7d10", "--json"], env)
    fixture = json.loads((FIXTURES_DIR / "command-found.json").read_text(encoding="utf-8"))

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    assert _exec_argvs(_recorded(consumer_env)) == [fixture["argv"]]


def test_command_unknown_id_reports_not_found(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["command-not-found"])
    completed = _run_agentfleet(["command", "web-1", "req-000000000000"], env)

    assert completed.returncode == 5
    assert "not_found" in completed.stderr.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "command", "req-000000000000"]
    ]


def test_new_request_id_matches_the_contract_pattern() -> None:
    seen = {client.new_request_id() for _ in range(50)}

    assert len(seen) == 50
    for request_id in seen:
        assert re.search(documents.REQUEST_ID_PATTERN, request_id) is not None, request_id


def test_mutation_precheck_allows_core_refuses_major_and_capability() -> None:
    identity: dict[str, Any] = json.loads(
        json.loads((FIXTURES_DIR / "identity.json").read_text(encoding="utf-8"))["stdout"]
    )["result"]

    client.ensure_mutation_allowed(identity, None)

    wrong_major = {**identity, "contract": {"major": 2, "minor": 0}}
    with pytest.raises(client.ClientError) as major_info:
        client.ensure_mutation_allowed(wrong_major, None)
    assert major_info.value.code == "client.contract_mismatch"
    assert major_info.value.exit_code == 4

    with pytest.raises(client.ClientError) as capability_info:
        client.ensure_mutation_allowed(identity, "operator-handoff")
    assert capability_info.value.code == "client.unsupported_capability"
    assert capability_info.value.exit_code == 3


def test_mutation_timeout_defaults_follow_spec_section_3_3() -> None:
    assert client.timeout_for("identity") == 10.0
    assert client.timeout_for("status") == 10.0
    assert client.timeout_for("command") == 10.0
    assert client.timeout_for("stop") == 15.0
    assert client.timeout_for("resume") == 15.0
    assert client.timeout_for("attempts-list") == 15.0
    assert client.timeout_for("attempts-export") == 30.0
    assert client.timeout_for("queue-list") == 30.0
    # The only caller is the mutation retry path: an unrecognized operation
    # carries the mutation default so a short timeout cannot manufacture an
    # ambiguous outcome.
    assert client.timeout_for("stop-after") == 15.0
    assert client.timeout_for("mutation") == 15.0


def test_mutation_timeout_override_wins_only_when_positive() -> None:
    assert client.timeout_for("stop", override=0.2) == 0.2
    assert client.timeout_for("stop", override=0.0) == 15.0
    assert client.timeout_for("stop", override=-1.0) == 15.0
    assert client.timeout_for("identity", override=-1.0) == 10.0


def test_mutation_ambiguous_then_replayed_with_same_generated_id(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ambiguous reply is retried with the same generated ID and payload.

    The fixtures carry a placeholder request ID the consumer never sends; the
    fake matches by position and substitutes the generated ID. The first
    attempt is ambiguous, the second replays the commit, and ``agentfleet``
    exits 0 without the caller ever supplying an ID.
    """
    placeholder = "req-PLACEHOLDER0001"
    ambiguous = _masked_stop_fixture("agent-unreachable", placeholder)
    success = _stop_fixture(placeholder, replayed=True)
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["identity"],
        {"stop-retry-01": ambiguous, "stop-retry-02": success},
    )
    completed = _run_agentfleet(
        ["stop", "web-1", "--expect-repo", "example-owner/example-repo"],
        env,
    )

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "replayed: True" in out
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    assert exec_argvs[0] == ["--contract", "1", "identity"]
    stops = [argv for argv in exec_argvs[1:] if argv[2:3] == ["stop"]]
    assert len(stops) == 2
    assert stops[0] == stops[1]
    generated = stops[0][stops[0].index("--request-id") + 1]
    assert generated != placeholder
    assert re.search(documents.REQUEST_ID_PATTERN, generated) is not None
    assert generated in out


def test_mutation_delayed_past_timeout_retries_then_reports_request_id(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reply slower than the timeout is ambiguous; exhaustion prints the ID.

    The single staged reply sleeps well past the 1 s timeout, so both attempts
    time out with the same generated ID, and ``agentfleet`` exits 6 with the
    request ID for a ``command`` follow-up instead of resubmitting. The retry
    count and the ID are asserted from ``agentfleet``'s own exhaustion
    report (``after 2 attempts``), not from the fake's log, and the recorded
    calls are asserted as "at least one" rather than an exact count: a fake
    killed before it records still counts as a spent attempt, so requiring
    exactly two would reintroduce the startup race the 1 s timeout leaves
    behind. Whatever the fake did record must be the same ``stop`` argv
    carrying the reported ID, so a resubmit with a new ID still fails on a
    host fast enough to record.
    """
    placeholder = "req-PLACEHOLDER0002"
    slow = _stop_fixture(placeholder)
    slow["delay_seconds"] = 5.0
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity"], {"stop-slow": slow})
    completed = _run_agentfleet(
        [
            "stop",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--timeout",
            "1.0",
            "--max-attempts",
            "2",
        ],
        env,
    )

    assert completed.returncode == 6
    stdout = completed.stdout.decode("utf-8")
    stderr = completed.stderr.decode("utf-8")
    assert "ambiguous outcome after 2 attempts" in stderr
    match = re.search(r"^request_id: (\S+)", stdout, re.MULTILINE)
    assert match is not None
    reported = match.group(1)
    assert re.search(documents.REQUEST_ID_PATTERN, reported) is not None
    assert reported in stderr
    doc = json.loads(stdout.splitlines()[0])
    assert doc["error"]["details"] == {"request_id": reported, "attempts": 2}
    combined = stdout + stderr
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    stops = [argv for argv in exec_argvs if argv[2:3] == ["stop"]]
    assert stops, "the fake must record at least one stop exec before the kill"
    assert len(stops) <= 2
    assert all(argv == stops[0] for argv in stops)
    generated = stops[0][stops[0].index("--request-id") + 1]
    assert generated == reported
    assert generated != placeholder
    assert re.search(documents.REQUEST_ID_PATTERN, generated) is not None
    assert generated in combined


def test_mutation_internal_not_stored_is_not_retried(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``internal`` with ``details.stored: false`` is definitive, not ambiguous."""
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity", "internal-not-stored"])
    completed = _run_agentfleet(
        [
            "resume",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            "req-3c4d5e6f7a8b",
        ],
        env,
    )

    assert completed.returncode == 7
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-3c4d5e6f7a8b",
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


@pytest.mark.parametrize(
    "name",
    [
        "transport-125",
        "transport-126",
        "transport-127",
        "malformed-empty",
        "malformed-truncated",
        "malformed-non-json",
        "contract-unknown-major",
    ],
)
def test_malformed_stdout_is_never_a_success(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Malformed stdout falls back to the exit code and never reads as success.

    Exit 125-127 without an envelope is a transport failure (ambiguous for a
    mutation); any other incoherent stdout is a client error. Even the
    ``ok:true`` envelope with an unknown contract major must not exit 0.
    """
    fixture = json.loads((FIXTURES_DIR / f"{name}.json").read_text(encoding="utf-8"))
    request_id = fixture["argv"][fixture["argv"].index("--request-id") + 1]
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity", name])
    completed = _run_agentfleet(
        [
            "stop",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
            "--max-attempts",
            "1",
        ],
        env,
    )

    assert completed.returncode != 0
    combined = completed.stdout.decode("utf-8") + completed.stderr.decode("utf-8")
    assert request_id in combined


def test_fake_and_fixtures_usable_from_checkout_without_imports(
    tmp_path: Path,
) -> None:
    """The documented invocation: files on disk, no Python imports."""
    fleet_file = tmp_path / "fleet.json"
    fleet_file.write_text(json.dumps(FLEET), encoding="utf-8")
    log_file = tmp_path / "docker.log"
    env = {
        **os.environ,
        "FAKE_DOCKER_FLEET": str(fleet_file),
        "FAKE_DOCKER_FIXTURES": str(FIXTURES_DIR),
        "FAKE_DOCKER_LOG": str(log_file),
    }
    ps = subprocess.run(
        [str(FAKE_DOCKER), "ps", "-a", "--format", "{{.ID}}"],
        capture_output=True,
        text=True,
        env=env,
        cwd=REPO_ROOT,
        check=False,
        timeout=30,
    )
    assert ps.returncode == 0
    assert ("a" * 64) in ps.stdout
    first_id = ps.stdout.splitlines()[0].strip()
    inspect = subprocess.run(
        [str(FAKE_DOCKER), "inspect", first_id],
        capture_output=True,
        text=True,
        env=env,
        cwd=REPO_ROOT,
        check=False,
        timeout=30,
    )
    assert inspect.returncode == 0
    entry = json.loads(inspect.stdout)[0]
    assert entry["Config"]["Labels"]["io.github.lbacik.agent-operator.instance"]


def _attempts_env(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> dict[str, str]:
    """A fixture dir with a single attempts recording for argv-exact replay.

    Unlike status, attempts fixtures do not share one argv (list takes
    ``--limit``/``--before`` and show takes the attempt ID), so each test
    isolates the one recording it replays.
    """
    isolated = tmp_path / "attempts-fixtures"
    isolated.mkdir(exist_ok=True)
    (isolated / f"{name}.json").write_text(
        (FIXTURES_DIR / f"{name}.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    return env


def test_attempts_list_json_passthrough_is_byte_for_byte(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-list")
    fixture = json.loads((FIXTURES_DIR / "attempts-list.json").read_text(encoding="utf-8"))
    completed = _run_agentfleet(["attempts", "ls", "web-1", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    assert _exec_argvs(_recorded(consumer_env)) == [fixture["argv"]]


def test_attempts_list_human_output_states_sealed_entries(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-list")
    completed = _run_agentfleet(["attempts", "ls", "web-1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "#42/1 issue #42 finished Sealed" in out
    assert "next_cursor: none" in out


def test_attempts_list_paged_reports_opaque_cursor(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-list-paged")
    completed = _run_agentfleet(["attempts", "list", "web-1", "--limit", "1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "#42/1 issue #42 finished Sealed" in out
    assert "next_cursor: eyJvZmZzZXQiOjF9" in out
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "attempts", "list", "--limit", "1"]
    ]


def test_attempts_show_sealed_human_output_states_sealed(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-show-sealed")
    completed = _run_agentfleet(["attempts", "show", "web-1", "#41/1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "attempt_id: #41/1" in out
    assert "archive: Sealed" in out
    assert "sealed_at: 2026-11-06T08:45:01Z" in out
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "attempts", "show", "#41/1"]
    ]


def test_attempts_show_unsealed_human_output_states_not_sealed(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-show-unsealed")
    completed = _run_agentfleet(["attempts", "show", "web-1", "#42/1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "attempt_id: #42/1" in out
    assert "archive: not Sealed" in out
    assert "outcome: none" in out


def test_attempts_show_reads_a_1_2_manifest_with_tool_invocation_links(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-show-tool-calls")
    completed = _run_agentfleet(["attempts", "show", "web-1", "#43/1"], env)

    assert completed.returncode == 0
    out = completed.stdout.decode("utf-8")
    assert "archive: Sealed" in out
    assert "manifest: 8 file(s)" in out
    assert "artifacts/0002_tool_result.json tool_result 4810" in out


def test_attempts_show_json_passthrough_is_byte_for_byte(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-show-sealed")
    fixture = json.loads((FIXTURES_DIR / "attempts-show-sealed.json").read_text(encoding="utf-8"))
    completed = _run_agentfleet(["attempts", "show", "web-1", "#41/1", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]


def test_attempts_show_unknown_id_reports_not_found(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-not-found")
    completed = _run_agentfleet(["attempts", "show", "web-1", "#99/9"], env)

    assert completed.returncode == 5
    assert "not_found" in completed.stderr.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "attempts", "show", "#99/9"]
    ]


def test_attempts_fixture_classifications_cover_list_show_and_not_found() -> None:
    index = documents.load_fixture_index()["fixtures"]
    assert index["attempts-list"]["classification"] == "success"
    assert index["attempts-list-paged"]["classification"] == "success"
    assert index["attempts-show-sealed"]["classification"] == "success"
    assert index["attempts-show-unsealed"]["classification"] == "success"
    assert index["attempts-not-found"]["classification"] == "not_found"


def test_stop_after_with_supplied_request_id_sends_after(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-7f2a9b4c1d3e"
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity", "stop-after-accepted"])
    completed = _run_agentfleet(
        [
            "stop-after",
            "web-1",
            "2",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "stop",
            "--after",
            "2",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


def test_next_issue_with_supplied_request_id_sends_issue(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-8e3b0c5d2f4a"
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity", "next-issue-accepted"])
    completed = _run_agentfleet(
        [
            "next-issue",
            "web-1",
            "122",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "next",
            "issue",
            "122",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


def test_next_issue_refused_when_capability_missing(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``next-issue`` against an instance not advertising it fails client-side.

    The identity precheck refuses with ``client.unsupported_capability``
    before anything is submitted, so the fake records the ``identity`` read
    and no mutation.
    """
    identity_doc = dict(json.loads((FIXTURES_DIR / "identity.json").read_text(encoding="utf-8")))
    narrowed_stdout = json.dumps(
        {
            **json.loads(identity_doc["stdout"]),
            "result": {
                **json.loads(identity_doc["stdout"])["result"],
                "capabilities": ["stop-after"],
            },
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    narrowed = {**identity_doc, "stdout": narrowed_stdout + "\n"}
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, [], {"identity": narrowed})
    completed = _run_agentfleet(
        [
            "next-issue",
            "web-1",
            "122",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            "req-8e3b0c5d2f4a",
            "--json",
        ],
        env,
    )

    table = documents.client_table()
    assert completed.returncode == int(table["client.unsupported_capability"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.unsupported_capability"
    assert _exec_argvs(_recorded(consumer_env)) == [["--contract", "1", "identity"]]


def _export_summary(attempt_id: str) -> dict[str, Any]:
    """A full AttemptSummary for an export tar of one attempt."""
    return {
        "attempt_id": attempt_id,
        "issue": {"number": 43, "title": "Issue 43"},
        "started_at": "2026-11-06T08:51:00Z",
        "finished_at": None,
        "lifecycle_state": "open",
        "outcome": None,
        "delivery": None,
        "attention_required": False,
        "sealed": False,
        "sealed_at": None,
    }


def _export_tar_bytes(
    attempt_id: str, files: dict[str, bytes], stream_files: dict[str, bytes] | None = None
) -> bytes:
    """Build a spec section 11.3 export tar: manifest.json first, then files.

    ``stream_files`` overrides the streamed member bytes while the manifest
    still describes ``files`` — a torn read where the bytes no longer match
    the snapshot manifest entry.
    """
    entries = [
        {
            "path": name,
            "kind": "events" if name == "events.jsonl" else "transcript",
            "media_type": "application/x-ndjson",
            "size": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
        for name, data in files.items()
    ]
    manifest = {"contract": "1.0", "attempt": _export_summary(attempt_id), "files": entries}
    payload = (json.dumps(manifest, sort_keys=True) + "\n").encode()
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        info = tarfile.TarInfo("manifest.json")
        info.size = len(payload)
        archive.addfile(info, io.BytesIO(payload))
        members = stream_files if stream_files is not None else files
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return stream.getvalue()


def _export_fixture(
    attempt_id: str, tar_bytes: bytes, paths: list[str] | None = None
) -> dict[str, Any]:
    """An export fixture replayed as raw bytes: tars are not UTF-8 text.

    The tar leaves the package fixtures alone and lives in the test's own
    isolated fixture dir; ``stdout_base64`` carries it byte for byte.
    """
    argv = ["--contract", "1", "attempts", "export", attempt_id]
    for path in paths or []:
        argv += ["--path", path]
    return {
        "argv": argv,
        "exit_code": 0,
        "stdout_base64": base64.b64encode(tar_bytes).decode("ascii"),
        "stderr": "",
    }


def _export_env(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fixtures: dict[str, dict[str, Any]],
) -> dict[str, str]:
    """A fixture dir with inline export recordings for argv-exact replay."""
    isolated = tmp_path / "export-fixtures"
    isolated.mkdir(exist_ok=True)
    for stem, doc in fixtures.items():
        (isolated / f"{stem}.json").write_text(json.dumps(doc) + "\n", encoding="utf-8")
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    return env


def test_attempts_export_matching_stream_writes_bytes(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tar_bytes = _export_tar_bytes("#43/1", {"events.jsonl": b"", "transcript.jsonl": b"seed\n"})
    env = _export_env(
        consumer_env, tmp_path, monkeypatch, {"export-ok": _export_fixture("#43/1", tar_bytes)}
    )
    completed = _run_agentfleet(["attempts", "export", "web-1", "#43/1"], env)

    assert completed.returncode == 0
    assert completed.stdout == tar_bytes
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "attempts", "export", "#43/1"]
    ]


def test_attempts_export_torn_stream_refetches_then_fails(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bytes that do not match the manifest fail after the bounded refetch.

    The staged tar claims ``b"seed\\n"`` but streams grown bytes, so every
    attempt is torn: ``agentfleet`` refetches exactly three times, writes no
    tar bytes, and exits 7 with ``client.export_torn``.
    """
    manifest_files = {"events.jsonl": b"", "transcript.jsonl": b"seed\n"}
    grown_files = {
        "events.jsonl": b"",
        "transcript.jsonl": b"seed\n-appended-while-unsealed",
    }
    grown = _export_tar_bytes("#43/1", manifest_files, stream_files=grown_files)
    env = _export_env(
        consumer_env, tmp_path, monkeypatch, {"export-torn": _export_fixture("#43/1", grown)}
    )
    completed = _run_agentfleet(["attempts", "export", "web-1", "#43/1"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.export_torn"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert CLIENT_ENVELOPE_VALIDATOR.is_valid(doc)
    assert doc["error"]["code"] == "client.export_torn"
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    assert exec_argvs == [["--contract", "1", "attempts", "export", "#43/1"]] * 3


def test_attempts_export_torn_writes_no_partial_file(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest_files = {"events.jsonl": b"", "transcript.jsonl": b"seed\n"}
    grown_files = {
        "events.jsonl": b"",
        "transcript.jsonl": b"seed\n-appended-while-unsealed",
    }
    grown = _export_tar_bytes("#43/1", manifest_files, stream_files=grown_files)
    env = _export_env(
        consumer_env, tmp_path, monkeypatch, {"export-torn": _export_fixture("#43/1", grown)}
    )
    completed = _run_agentfleet(
        ["attempts", "export", "web-1", "#43/1", "--output", str(tmp_path / "out.tar")], env
    )

    assert completed.returncode == 7
    assert not (tmp_path / "out.tar").exists()


def test_attempts_export_stalled_stream_trips_the_progress_timeout(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stalled export is retried as a Transport Failure within the budget.

    The staged tar never streams a byte before the 1 s progress timeout, so
    every attempt stalls: ``agentfleet`` refetches up to the default 3
    attempts, writes one retry line per retry to stderr, and exits 6 with the
    unchanged ``client.exec_failed`` envelope. The attempt count is asserted
    from the consumer's own stderr ``retrying`` lines, not from the fake's
    log, and the recorded calls are asserted as "at least one" with the exact
    expected argv: a fake killed before it records still counts as a spent
    attempt, so requiring exactly three would reintroduce the startup race
    the 1 s timeout leaves behind. Whatever the fake did record must be the
    expected export argv, so a stray or repeated-beyond-budget invocation
    still fails on a host fast enough to record.
    """
    tar_bytes = _export_tar_bytes("#43/1", {"events.jsonl": b"", "transcript.jsonl": b"seed\n"})
    fixture = _export_fixture("#43/1", tar_bytes)
    fixture["delay_seconds"] = 5.0
    env = _export_env(consumer_env, tmp_path, monkeypatch, {"export-slow": fixture})
    completed = _run_agentfleet(["attempts", "export", "web-1", "#43/1", "--timeout", "1.0"], env)

    assert completed.returncode == 6
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.exec_failed"
    assert doc["error"]["retryable"] is True
    stderr = completed.stderr.decode("utf-8")
    assert "transport failure" in stderr
    assert "export stalled" in stderr
    assert "retrying (2/3)" in stderr
    assert "retrying (3/3)" in stderr
    exec_argvs = _exec_argvs(_recorded(consumer_env))
    expected = ["--contract", "1", "attempts", "export", "#43/1"]
    exports = [argv for argv in exec_argvs if argv[2:4] == ["attempts", "export"]]
    assert exports, "the fake must record at least one export exec before the kill"
    assert len(exports) <= 3
    assert all(argv == expected for argv in exports)


def test_attempts_export_unknown_id_relays_not_found(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-export-not-found")
    completed = _run_agentfleet(["attempts", "export", "web-1", "#99/9"], env)

    assert completed.returncode == 5
    assert "not_found" in completed.stderr.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "attempts", "export", "#99/9"]
    ]


FULL_OPERATOR_CAPABILITIES = [
    "errors-reset",
    "next-issue",
    "operator-handoff",
    "recovery-release",
    "recovery-retry",
    "stop-after",
]


def _widened_identity_doc() -> dict[str, Any]:
    """The checkout identity advertising every optional mutation capability."""
    base = dict(json.loads((FIXTURES_DIR / "identity.json").read_text(encoding="utf-8")))
    inner = json.loads(base["stdout"])
    widened_stdout = json.dumps(
        {**inner, "result": {**inner["result"], "capabilities": FULL_OPERATOR_CAPABILITIES}},
        sort_keys=True,
        separators=(",", ":"),
    )
    return {**base, "stdout": widened_stdout + "\n"}


def test_handoff_with_supplied_request_id_sends_now(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-a1b2c3d4e5f6"
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["handoff-completed"],
        {"identity": _widened_identity_doc()},
    )
    completed = _run_agentfleet(
        [
            "handoff",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "handoff",
            "now",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


def test_recovery_retry_with_supplied_request_id_sends_attempt(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-c1b2c3d4e5f6"
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["recovery-retry-completed"],
        {"identity": _widened_identity_doc()},
    )
    completed = _run_agentfleet(
        [
            "recovery-retry",
            "web-1",
            "stub-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "recovery",
            "retry",
            "stub-1",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


def test_recovery_release_with_supplied_request_id_sends_saved_at(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-e1b2c3d4e5f6"
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["recovery-release-completed"],
        {"identity": _widened_identity_doc()},
    )
    completed = _run_agentfleet(
        [
            "recovery-release",
            "web-1",
            "stub-1",
            "--saved-at",
            "shelf-303",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "recovery",
            "release",
            "stub-1",
            "--saved-at",
            "shelf-303",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


def test_errors_reset_with_supplied_request_id_sends_reset(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = "req-01b2c3d4e5f6"
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["errors-reset-completed"],
        {"identity": _widened_identity_doc()},
    )
    completed = _run_agentfleet(
        [
            "errors-reset",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "errors",
            "reset",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


@pytest.mark.parametrize(
    ("cli", "capability"),
    [
        (["handoff", "web-1"], "operator-handoff"),
        (["recovery-retry", "web-1", "stub-1"], "recovery-retry"),
        (["recovery-release", "web-1", "stub-1", "--saved-at", "shelf-303"], "recovery-release"),
        (["errors-reset", "web-1"], "errors-reset"),
    ],
)
def test_new_operations_refused_when_capability_missing(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cli: list[str],
    capability: str,
) -> None:
    """Each new operation is gated on its advertised capability.

    The checkout identity advertises only ``next-issue`` and ``stop-after``,
    so the precheck refuses with ``client.unsupported_capability`` and the
    fake records the ``identity`` read and no mutation.
    """
    request_id = "req-9c4d5e6f7a8b"
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity"])
    completed = _run_agentfleet(
        [*cli, "--expect-repo", "example-owner/example-repo", "--request-id", request_id, "--json"],
        env,
    )

    table = documents.client_table()
    assert completed.returncode == int(table["client.unsupported_capability"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.unsupported_capability"
    assert capability in str(doc["error"].get("message", ""))
    assert _exec_argvs(_recorded(consumer_env)) == [["--contract", "1", "identity"]]


@pytest.mark.parametrize(
    "cli",
    [
        ["handoff", "web-1"],
        ["recovery-retry", "web-1", "stub-1"],
        ["recovery-release", "web-1", "stub-1", "--saved-at", "shelf-303"],
        ["errors-reset", "web-1"],
    ],
)
def test_new_operations_without_expect_repo_are_usage_and_send_nothing(
    consumer_env: dict[str, Any], cli: list[str]
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(cli, env)

    assert completed.returncode == 2
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.usage"
    recorded = _recorded(consumer_env)
    assert not any(entry["argv"][0] == "exec" for entry in recorded)


def _context_env(
    consumer_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch, value: str
) -> dict[str, str]:
    """The consumer env with ``AGENTFLEET_CONTEXT`` set for the subprocess."""
    env = dict(consumer_env["env"])
    env["AGENTFLEET_CONTEXT"] = value
    monkeypatch.setenv("AGENTFLEET_CONTEXT", value)
    return env


def _assert_all_prefixed(recorded: list[dict[str, Any]], name: str) -> None:
    """Every recorded docker invocation targets the ``--context <name>`` daemon."""
    assert recorded, "fake must record docker invocations"
    for entry in recorded:
        assert entry["argv"][:2] == ["--context", name], entry["argv"]


def test_context_global_flag_prefixes_discovery(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["--context", "remote", "ls"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    _assert_all_prefixed(recorded, "remote")
    assert [entry["argv"][2] for entry in recorded] == ["ps", "inspect"]


def test_context_subcommand_flag_prefixes_discovery(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["ls", "--context", "remote"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    _assert_all_prefixed(recorded, "remote")
    assert [entry["argv"][2] for entry in recorded] == ["ps", "inspect"]


def test_context_env_var_prefixes_discovery(
    consumer_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _context_env(consumer_env, monkeypatch, "remote")
    completed = _run_agentfleet(["ls"], env)

    assert completed.returncode == 0
    _assert_all_prefixed(_recorded(consumer_env), "remote")


def test_context_flag_wins_over_env_var(
    consumer_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _context_env(consumer_env, monkeypatch, "env-ctx")
    completed = _run_agentfleet(["--context", "flag-ctx", "ls"], env)

    assert completed.returncode == 0
    _assert_all_prefixed(_recorded(consumer_env), "flag-ctx")


def test_context_subcommand_flag_wins_over_env_var(
    consumer_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _context_env(consumer_env, monkeypatch, "env-ctx")
    completed = _run_agentfleet(["ls", "--context", "flag-ctx"], env)

    assert completed.returncode == 0
    _assert_all_prefixed(_recorded(consumer_env), "flag-ctx")


def test_context_empty_env_counts_as_unset(
    consumer_env: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _context_env(consumer_env, monkeypatch, "")
    completed = _run_agentfleet(["ls"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    assert recorded, "fake must record docker invocations"
    assert [entry["argv"][0] for entry in recorded] == ["ps", "inspect"]


def test_context_live_exec_prefixed(
    consumer_env: dict[str, Any],
) -> None:
    env: dict[str, str] = consumer_env["env"]
    completed = _run_agentfleet(["--context", "remote", "identity", "web-1", "--json"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    _assert_all_prefixed(recorded, "remote")
    execs = [entry for entry in recorded if entry["argv"][2] == "exec"]
    assert len(execs) == 1


def test_context_offline_read_prefixed_including_target_inspect(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _status_env(consumer_env, tmp_path, monkeypatch, "offline-status-halted")
    completed = _run_agentfleet(["status", "web-2", "--context", "remote", "--json"], env)

    assert completed.returncode == 0
    recorded = _recorded(consumer_env)
    _assert_all_prefixed(recorded, "remote")
    kinds = [entry["argv"][2] for entry in recorded]
    assert kinds == ["ps", "inspect", "inspect", "run"]


def test_context_streaming_live_export_prefixed(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tar_bytes = _export_tar_bytes("#43/1", {"events.jsonl": b"", "transcript.jsonl": b"seed\n"})
    env = _export_env(
        consumer_env, tmp_path, monkeypatch, {"export-ok": _export_fixture("#43/1", tar_bytes)}
    )
    completed = _run_agentfleet(
        ["--context", "remote", "attempts", "export", "web-1", "#43/1"], env
    )

    assert completed.returncode == 0
    assert completed.stdout == tar_bytes
    recorded = _recorded(consumer_env)
    _assert_all_prefixed(recorded, "remote")
    assert any(entry["argv"][2] == "exec" for entry in recorded)


def test_context_streaming_offline_export_prefixed(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tar_bytes = _export_tar_bytes("#43/1", {"events.jsonl": b"", "transcript.jsonl": b"seed\n"})
    offline_fixture = _export_fixture("#43/1", tar_bytes)
    offline_fixture["argv"] = ["--contract", "1", "--offline", *offline_fixture["argv"][2:]]
    env = _export_env(consumer_env, tmp_path, monkeypatch, {"export-ok": offline_fixture})
    completed = _run_agentfleet(
        ["attempts", "export", "web-2", "#43/1", "--context", "remote"], env
    )

    assert completed.returncode == 0
    assert completed.stdout == tar_bytes
    recorded = _recorded(consumer_env)
    _assert_all_prefixed(recorded, "remote")
    assert any(entry["argv"][2] == "run" for entry in recorded)


def test_docker_context_resolves_flag_then_env_then_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AGENTFLEET_CONTEXT", raising=False)

    assert client.docker_context("flag") == "flag"
    assert client.docker_context() is None

    monkeypatch.setenv("AGENTFLEET_CONTEXT", "remote")
    assert client.docker_context() == "remote"
    assert client.docker_context("flag") == "flag"


def test_docker_context_empty_counts_as_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENTFLEET_CONTEXT", "")

    assert client.docker_context() is None
    assert client.docker_context("") is None


def test_client_context_prefixes_docker_argv(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[list[str]] = []

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, b"", b"")

    monkeypatch.setattr(subprocess, "run", fake_run)
    instance = client.Instance(
        name="web-1",
        container_id="a" * 64,
        backend="coding-agent",
        contract="1",
        exec_user="agent",
        state="running",
    )

    fleet = client.discover("docker", context="remote")
    assert fleet.instances == ()
    assert seen == [
        [
            "docker",
            "--context",
            "remote",
            "ps",
            "-a",
            "--filter",
            f"label={client.CONTRACT_LABEL}",
            "--format",
            "{{.ID}}",
        ]
    ]
    seen.clear()
    client.invoke("docker", instance, ["identity"], context="remote")
    assert seen[0][1:3] == ["--context", "remote"]
    assert seen[0][3] == "exec"
    seen.clear()
    client.invoke("docker", instance, ["identity"])
    assert seen[0][:2] == ["docker", "exec"]


def test_new_operation_fixture_classifications_cover_success_rejection_and_not_found() -> None:
    index = documents.load_fixture_index()["fixtures"]
    assert index["handoff-accepted"]["classification"] == "success"
    assert index["handoff-completed"]["classification"] == "success"
    assert index["handoff-rejected"]["classification"] == "rejection"
    assert index["recovery-retry-completed"]["classification"] == "success"
    assert index["recovery-retry-not-found"]["classification"] == "not_found"
    assert index["recovery-retry-rejected"]["classification"] == "rejection"
    assert index["recovery-release-completed"]["classification"] == "success"
    assert index["recovery-release-not-found"]["classification"] == "not_found"
    assert index["recovery-release-rejected"]["classification"] == "rejection"
    assert index["errors-reset-completed"]["classification"] == "success"
    assert index["errors-reset-rejected"]["classification"] == "rejection"


def _slow_attempts_list_fixture(delay: float) -> dict[str, Any]:
    """An ``attempts list`` recording that answers after ``delay`` seconds."""
    doc = dict(json.loads((FIXTURES_DIR / "attempts-list.json").read_text(encoding="utf-8")))
    doc["delay_seconds"] = delay
    return doc


def test_attempts_list_timeout_flag_beats_slow_producer(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``--timeout 60`` succeeds against a producer answering in about 20 s.

    The staged reply sleeps past the §3.3 default (15 s for ``attempts
    list``), so the override is what lets the read succeed.
    """
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-list")
    fixture = json.loads((FIXTURES_DIR / "attempts-list.json").read_text(encoding="utf-8"))
    isolated = Path(env["FAKE_DOCKER_FIXTURES"])
    (isolated / "attempts-list.json").write_text(
        json.dumps(_slow_attempts_list_fixture(20.0)), encoding="utf-8"
    )
    completed = _run_agentfleet(["attempts", "ls", "web-1", "--timeout", "60", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]


def test_attempts_list_timeout_env_beats_slow_producer(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``AGENTFLEET_TIMEOUT=60`` does the same without a flag."""
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-list")
    fixture = json.loads((FIXTURES_DIR / "attempts-list.json").read_text(encoding="utf-8"))
    isolated = Path(env["FAKE_DOCKER_FIXTURES"])
    (isolated / "attempts-list.json").write_text(
        json.dumps(_slow_attempts_list_fixture(20.0)), encoding="utf-8"
    )
    env = {**env, "AGENTFLEET_TIMEOUT": "60"}
    monkeypatch.setenv("AGENTFLEET_TIMEOUT", "60")
    completed = _run_agentfleet(["attempts", "ls", "web-1", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]


def test_read_transport_retry_then_success(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read that times out and then succeeds exits 0 with one retry line.

    Two recordings share one masked argv: the first sleeps past the timeout,
    the second answers at once. The success envelope on stdout proves a later
    attempt succeeded, and stderr carries the retry line naming the operation,
    the cause and the attempt count. The attempt count is asserted from the
    consumer's own stderr, not from the fake's log: a fake killed before it
    records still counts as a spent attempt.
    """
    fixture = json.loads((FIXTURES_DIR / "attempts-list.json").read_text(encoding="utf-8"))
    slow = dict(fixture)
    slow["delay_seconds"] = 2.0
    isolated = tmp_path / "retry-fixtures"
    isolated.mkdir(exist_ok=True)
    (isolated / "01-slow.json").write_text(json.dumps(slow), encoding="utf-8")
    (isolated / "02-ok.json").write_text(json.dumps(fixture), encoding="utf-8")
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    completed = _run_agentfleet(
        ["attempts", "ls", "web-1", "--timeout", "0.5", "--max-attempts", "3", "--json"], env
    )

    assert completed.returncode == 0
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    execs = _exec_argvs(_recorded(consumer_env))
    assert execs
    assert all(argv == fixture["argv"] for argv in execs)
    stderr = completed.stderr.decode("utf-8")
    assert "attempts list" in stderr
    assert "transport failure" in stderr
    assert "retrying (2/3)" in stderr


def test_read_transport_retry_exhausted_keeps_envelope(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read that times out on every attempt exits 6 after ``--max-attempts``.

    The final envelope is exactly the last failure's envelope: the
    ``client.exec_failed`` document with its usual exit code.
    """
    fixture = json.loads((FIXTURES_DIR / "attempts-list.json").read_text(encoding="utf-8"))
    slow = dict(fixture)
    slow["delay_seconds"] = 2.0
    isolated = tmp_path / "exhausted-fixtures"
    isolated.mkdir(exist_ok=True)
    (isolated / "slow.json").write_text(json.dumps(slow), encoding="utf-8")
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    completed = _run_agentfleet(
        ["attempts", "ls", "web-1", "--timeout", "0.2", "--max-attempts", "2", "--json"], env
    )

    assert completed.returncode == 6
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.exec_failed"
    assert doc["error"]["retryable"] is True
    assert doc["contract"] == client.CLIENT_CONTRACT
    assert "retrying (2/2)" in completed.stderr.decode("utf-8")


def test_read_producer_retryable_envelope_is_not_retried(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A producer ``retryable: true`` envelope on a read is relayed after one call.

    ``agent_unreachable`` is ambiguous for a mutation, but for an idempotent
    read it is the producer's answer: no Transport Failure happened, so the
    envelope is relayed with no retry.
    """
    envelope = {
        "contract": "1.0",
        "ok": False,
        "error": {
            "code": "agent_unreachable",
            "message": "cannot reach the agent process",
            "retryable": True,
        },
    }
    recording = {
        "argv": ["--contract", "1", "attempts", "show", "#42/1"],
        "exit_code": 6,
        "stdout": json.dumps(envelope, sort_keys=True) + "\n",
        "stderr": "",
    }
    env = _attempts_env(consumer_env, tmp_path, monkeypatch, "attempts-show-sealed")
    isolated = Path(env["FAKE_DOCKER_FIXTURES"])
    (isolated / "attempts-show-sealed.json").write_text(json.dumps(recording), encoding="utf-8")
    completed = _run_agentfleet(["attempts", "show", "web-1", "#42/1", "--json"], env)

    assert completed.returncode == 6
    assert completed.stdout.decode("utf-8") == recording["stdout"]
    assert _exec_argvs(_recorded(consumer_env)) == [recording["argv"]]
    assert "retrying" not in completed.stderr.decode("utf-8")


def test_mutation_identity_read_uses_timeout_override(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``stop --timeout 60`` gets past the ``identity`` read on a slow producer.

    The staged identity answers after 11 s, past the fixed 10 s the mutation
    path used before; the override applies to the precheck as well as the
    submission, so the mutation is sent.
    """
    identity = json.loads((FIXTURES_DIR / "identity.json").read_text(encoding="utf-8"))
    identity["delay_seconds"] = 11.0
    request_id = "req-C0FFEE11"
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        [],
        {"identity": identity, "stop-slow-id": _stop_fixture(request_id)},
    )
    completed = _run_agentfleet(
        [
            "stop",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            request_id,
            "--timeout",
            "60",
        ],
        env,
    )

    assert completed.returncode == 0
    assert request_id in completed.stdout.decode("utf-8")
    assert _exec_argvs(_recorded(consumer_env)) == [
        ["--contract", "1", "identity"],
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
    ]


def test_mutation_class_timeout_env_applies_to_slow_mutation(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``AGENTFLEET_MUTATION_TIMEOUT`` overrides the mutation's Docker calls.

    The staged reply sleeps past the 0.2 s class timeout, so the submission
    times out; with the default 15 s it would succeed. The exit code alone
    proves the variable was honored.
    """
    placeholder = "req-PLACEHOLDER0004"
    slow = _stop_fixture(placeholder)
    slow["delay_seconds"] = 2.0
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["identity"], {"stop-slow": slow})
    env = {**env, "AGENTFLEET_MUTATION_TIMEOUT": "0.2"}
    monkeypatch.setenv("AGENTFLEET_MUTATION_TIMEOUT", "0.2")
    completed = _run_agentfleet(
        [
            "stop",
            "web-1",
            "--expect-repo",
            "example-owner/example-repo",
            "--request-id",
            "req-1a2b3c4d5e6f",
            "--max-attempts",
            "1",
        ],
        env,
    )

    assert completed.returncode == 6


def test_offline_read_retries_transport_failure(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An Offline Read that times out and then succeeds exits 0.

    Two recordings share one masked argv: the first ``run`` sleeps past the
    timeout, the second answers at once. Byte-equal stdout proves a later
    ``run`` succeeded and stderr carries the retry line.
    """
    fixture = json.loads((FIXTURES_DIR / "offline-status-halted.json").read_text(encoding="utf-8"))
    slow = dict(fixture)
    slow["delay_seconds"] = 2.0
    isolated = tmp_path / "offline-retry-fixtures"
    isolated.mkdir(exist_ok=True)
    (isolated / "01-slow.json").write_text(json.dumps(slow), encoding="utf-8")
    (isolated / "02-ok.json").write_text(json.dumps(fixture), encoding="utf-8")
    env = dict(consumer_env["env"])
    env["FAKE_DOCKER_FIXTURES"] = str(isolated)
    monkeypatch.setenv("FAKE_DOCKER_FIXTURES", str(isolated))
    completed = _run_agentfleet(["status", "web-2", "--timeout", "0.5", "--json"], env)

    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    assert _run_argvs(_recorded(consumer_env)) != []
    assert "retrying (2/3)" in completed.stderr.decode("utf-8")


def test_export_retry_count_follows_max_attempts(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stalled export is refetched ``--max-attempts`` times, then fails.

    The ``retrying (2/2)`` line on stderr proves the second attempt ran; the
    attempt count is asserted from the consumer's own stderr, not from the
    fake's log, because a fake killed before it records still counts as a
    spent attempt.
    """
    tar_bytes = _export_tar_bytes("#43/1", {"events.jsonl": b"", "transcript.jsonl": b"seed\n"})
    fixture = _export_fixture("#43/1", tar_bytes)
    fixture["delay_seconds"] = 2.0
    env = _export_env(consumer_env, tmp_path, monkeypatch, {"export-slow": fixture})
    completed = _run_agentfleet(
        ["attempts", "export", "web-1", "#43/1", "--timeout", "0.2", "--max-attempts", "2"],
        env,
    )

    assert completed.returncode == 6
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert doc["error"]["code"] == "client.exec_failed"
    assert "retrying (2/2)" in completed.stderr.decode("utf-8")


@pytest.mark.parametrize(
    ("env_update", "cli", "variable"),
    [
        ({"AGENTFLEET_TIMEOUT": "60s"}, ["ls"], "AGENTFLEET_TIMEOUT"),
        ({"AGENTFLEET_TIMEOUT": "0"}, ["ls"], "AGENTFLEET_TIMEOUT"),
        (
            {"AGENTFLEET_MUTATION_TIMEOUT": "abc"},
            ["stop", "web-1", "--expect-repo", "example-owner/example-repo"],
            "AGENTFLEET_MUTATION_TIMEOUT",
        ),
        ({"AGENTFLEET_MAX_ATTEMPTS": "2.5"}, ["ls"], "AGENTFLEET_MAX_ATTEMPTS"),
        ({"AGENTFLEET_MAX_ATTEMPTS": "0"}, ["ls"], "AGENTFLEET_MAX_ATTEMPTS"),
    ],
)
def test_invalid_numeric_env_is_client_usage(
    consumer_env: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    env_update: dict[str, str],
    cli: list[str],
    variable: str,
) -> None:
    """An unparsable or non-positive ``AGENTFLEET_*`` value is ``client.usage``.

    The failure names the variable, exits 2, and sends nothing to Docker past
    discovery setup: the command never runs.
    """
    env = dict(consumer_env["env"])
    for name, value in env_update.items():
        env[name] = value
        monkeypatch.setenv(name, value)
    completed = _run_agentfleet(cli, env)

    assert completed.returncode == 2
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.usage"
    assert variable in str(doc["error"].get("message", ""))
    assert variable in completed.stderr.decode("utf-8")


def _identity_with_capabilities(capabilities: list[str]) -> dict[str, Any]:
    """The ``identity`` recording with its advertised capabilities replaced."""
    recording = dict(json.loads((FIXTURES_DIR / "identity.json").read_text(encoding="utf-8")))
    envelope = json.loads(recording["stdout"])
    envelope["result"] = {**envelope["result"], "capabilities": capabilities}
    stdout = json.dumps(envelope, sort_keys=True, separators=(",", ":")) + "\n"
    return {**recording, "stdout": stdout}


QUEUE_IDENTITY = _identity_with_capabilities(["next-issue", "stop-after", "queue"])
IDENTITY_ARGV = ["--contract", "1", "identity"]
QUEUE_ARGV = ["--contract", "1", "queue", "list"]


def test_queue_renders_the_queue_list_for_a_terminal(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``agentfleet queue`` reads identity, then relays ``queue list`` (spec 7.7)."""
    env = _fixture_env(
        consumer_env, tmp_path, monkeypatch, ["queue-list"], {"identity": QUEUE_IDENTITY}
    )
    completed = _run_agentfleet(["queue", "web-1"], env)

    assert completed.returncode == 0, completed.stderr
    out = completed.stdout.decode("utf-8")
    assert out.splitlines() == [
        "queue_count: 3 count (measured)",
        "observed_at: 2026-11-06T09:12:03Z",
        "example-owner/example-repo#42 issue lane sweep",
        "example-owner/example-repo#51 pull request lane relay",
        "example-owner/example-repo#57 issue lane pickup",
    ]
    assert _exec_argvs(_recorded(consumer_env)) == [IDENTITY_ARGV, QUEUE_ARGV]


def test_queue_json_relays_stdout_byte_for_byte(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(
        consumer_env, tmp_path, monkeypatch, ["queue-list"], {"identity": QUEUE_IDENTITY}
    )
    completed = _run_agentfleet(["queue", "web-1", "--json"], env)

    fixture = documents.load_fixture("queue-list")
    assert completed.returncode == 0
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    assert documents.validate_queue_list(json.loads(completed.stdout)["result"]) == []


def test_queue_limit_is_passed_through_and_truncation_is_shown(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list-truncated"],
        {"identity": QUEUE_IDENTITY},
    )
    completed = _run_agentfleet(["queue", "web-1", "--limit", "2"], env)

    assert completed.returncode == 0, completed.stderr
    lines = completed.stdout.decode("utf-8").splitlines()
    assert lines[0] == "queue_count: 5 count (measured)"
    assert lines[-1] == "showing 2 of 5"
    assert _exec_argvs(_recorded(consumer_env)) == [
        IDENTITY_ARGV,
        [*QUEUE_ARGV, "--limit", "2"],
    ]


def test_queue_incomplete_read_is_marked_as_a_lower_bound(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list-incomplete"],
        {"identity": QUEUE_IDENTITY},
    )
    completed = _run_agentfleet(["queue", "web-1"], env)

    assert completed.returncode == 0, completed.stderr
    first = completed.stdout.decode("utf-8").splitlines()[0]
    assert first.startswith("queue_count: 1 count (measured)")
    assert "incomplete" in first


def test_queue_unavailable_exits_8_with_the_reason(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unreadable tracker is the producer's ``unavailable`` (spec section 4)."""
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list-unavailable"],
        {"identity": QUEUE_IDENTITY},
    )
    completed = _run_agentfleet(["queue", "web-1"], env)

    assert completed.returncode == 8
    assert completed.stdout == b""
    stderr = completed.stderr.decode("utf-8")
    assert "unavailable" in stderr
    assert "(reason: tracker_unreachable)" in stderr

    as_json = _run_agentfleet(["queue", "web-1", "--json"], env)
    assert as_json.returncode == 8
    doc = json.loads(as_json.stdout)
    assert doc["error"]["code"] == "unavailable"
    assert doc["error"]["retryable"] is True


def test_queue_refused_before_queue_list_when_capability_missing(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An instance not advertising ``queue`` is refused after the identity read."""
    env = _fixture_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list", "identity"],
    )
    completed = _run_agentfleet(["queue", "web-1", "--json"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.unsupported_capability"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.unsupported_capability"
    assert _exec_argvs(_recorded(consumer_env)) == [IDENTITY_ARGV]


PROBE_SECRET = "s3cr3t-tracker-token"
"""A tracker credential in the stopped container's environment: never in argv."""

PROBE_FLEET = {
    "containers": [
        {
            "id": "f" * 64,
            "name": "sleeper",
            "backend": "coding-agent",
            "contract": "1",
            "exec_user": "agent",
            "state": "exited",
            "image": "sha256:probe-image",
            "volumes": [{"name": "sleeper-data", "path": "/data"}],
            "binds": [{"source": "/host/cfg", "path": "/cfg"}],
            "networks": ["tracker-net", "bridge"],
            "env": [
                "PATH=/usr/local/bin:/usr/bin",
                f"GITHUB_TOKEN={PROBE_SECRET}",
                "TARGET_REPOSITORY=example-owner/example-repo",
            ],
            "cmd": ["agent", "worker"],
        }
    ]
}

PROBE_QUEUE_ARGV = ["--contract", "1", "--probe", "queue", "list", "--", "agent", "worker"]
OFFLINE_IDENTITY_ARGV = ["--contract", "1", "--offline", "identity"]


def _offline_identity(capabilities: list[str]) -> dict[str, Any]:
    """An Offline Read ``identity`` recording advertising ``capabilities``."""
    recording = _identity_with_capabilities(capabilities)
    envelope = json.loads(recording["stdout"])
    envelope["result"] = {**envelope["result"], "mode": "offline", "process_started_at": None}
    stdout = json.dumps(envelope, sort_keys=True, separators=(",", ":")) + "\n"
    return {**recording, "argv": OFFLINE_IDENTITY_ARGV, "stdout": stdout}


def _probe_env(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    names: list[str],
    extra: dict[str, Any] | None = None,
    fleet: dict[str, Any] | None = None,
) -> dict[str, str]:
    """Fixtures as ``_fixture_env``, served for the stopped ``sleeper`` instance."""
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, names, extra)
    fleet_file = tmp_path / "probe-fleet.json"
    fleet_file.write_text(json.dumps(fleet or PROBE_FLEET), encoding="utf-8")
    monkeypatch.setenv("FAKE_DOCKER_FLEET", str(fleet_file))
    env["FAKE_DOCKER_FLEET"] = str(fleet_file)
    return env


def _inspect_entry(**overrides: Any) -> dict[str, Any]:
    """A ``docker inspect`` entry of a stopped Managed Instance."""
    entry: dict[str, Any] = {
        "Id": "f" * 64,
        "Image": "sha256:probe-image",
        "Config": {
            "Env": [
                "PATH=/usr/local/bin:/usr/bin",
                "HOME=/home/agent",
                "DOCKER_HOST=unix:///run/sandbox.sock",
                "LD_PRELOAD=/opt/sandbox/hook.so",
                "DYLD_INSERT_LIBRARIES=/opt/sandbox/hook.dylib",
                f"GITHUB_TOKEN={PROBE_SECRET}",
                "EMPTY=",
                "NO_EQUALS_SIGN",
                "MODE=first",
                "MODE=second",
            ],
            "Cmd": ["agent", "worker", "--repo", "example-owner/example-repo"],
            "Labels": {},
        },
        "NetworkSettings": {"Networks": {"bridge": {}, "tracker-net": {}}},
        "HostConfig": {"NetworkMode": "tracker-net"},
        "Mounts": [
            {"Type": "volume", "Name": "sleeper-data", "Destination": "/data"},
            {"Type": "bind", "Source": "/host/cfg", "Destination": "/cfg"},
            {"Type": "tmpfs", "Destination": "/tmp"},
        ],
        "State": {"Status": "exited", "Running": False},
    }
    entry.update(overrides)
    return entry


def test_probe_target_reads_every_value_from_docker_inspect() -> None:
    """Image, mounts, networks, environment and ``Config.Cmd`` (spec section 3.4)."""
    target = client.probe_target_from_inspect(_inspect_entry(), name="sleeper", exec_user="agent")

    assert target.image == "sha256:probe-image"
    assert target.exec_user == "agent"
    assert target.mounts == (
        client.VolumeMount("volume", "sleeper-data", "/data"),
        client.VolumeMount("bind", "/host/cfg", "/cfg"),
    )
    assert target.networks == ("bridge", "tracker-net")
    assert target.command == ("agent", "worker", "--repo", "example-owner/example-repo")
    # Names the Docker CLI reads itself stay out, so the Probe cannot redirect it;
    # the last value of a repeated name wins, and an empty value is a value.
    assert target.environment == (
        ("GITHUB_TOKEN", PROBE_SECRET),
        ("EMPTY", ""),
        ("MODE", "second"),
    )


def test_probe_target_falls_back_to_the_network_mode_and_no_command() -> None:
    entry = _inspect_entry(
        NetworkSettings={"Networks": {}},
        HostConfig={"NetworkMode": "host"},
        Config={"Env": None, "Cmd": None},
    )

    target = client.probe_target_from_inspect(entry, name="sleeper", exec_user="agent")

    assert target.networks == ("host",)
    assert target.environment == ()
    assert target.command == ()


def test_probe_target_never_shows_an_environment_value() -> None:
    target = client.probe_target_from_inspect(_inspect_entry(), name="sleeper", exec_user="agent")

    assert PROBE_SECRET not in repr(target)
    assert PROBE_SECRET not in str(target)


@pytest.mark.parametrize(
    "state",
    [
        {"Status": "running", "Running": True},
        {"Status": "paused", "Running": True, "Paused": True},
        {"Status": "restarting", "Running": False},
        {"Status": "removing", "Running": False},
        {"Status": "something-new"},
        {},
        None,
    ],
)
def test_probe_target_refuses_a_running_or_unknown_container(state: Any) -> None:
    """A Probe never runs beside a live or maybe-live engine (spec section 12.2)."""
    entry = _inspect_entry(State=state)

    with pytest.raises(client.InstanceRunningError) as exc_info:
        client.probe_target_from_inspect(entry, name="sleeper", exec_user="agent")

    assert exc_info.value.code == "client.instance_running"
    assert "Probe" in exc_info.value.message
    built = client.probe_target_from_inspect(
        entry, name="sleeper", exec_user="agent", allow_running=True
    )
    assert built.image == "sha256:probe-image"


@pytest.mark.parametrize("status", ["exited", "created", "dead"])
def test_probe_target_accepts_a_stopped_container(status: str) -> None:
    entry = _inspect_entry(State={"Status": status, "Running": False})

    target = client.probe_target_from_inspect(entry, name="sleeper", exec_user="agent")

    assert target.image == "sha256:probe-image"


def test_probe_target_needs_an_image() -> None:
    with pytest.raises(client.DockerUnavailableError):
        client.probe_target_from_inspect(
            _inspect_entry(Image=""), name="sleeper", exec_user="agent"
        )


def test_probe_docker_argv_pins_the_spec_shape_with_no_environment_value() -> None:
    target = client.probe_target_from_inspect(_inspect_entry(), name="sleeper", exec_user="agent")

    argv = client.probe_docker_argv(target, ["queue", "list", "--limit", "5"])

    assert argv == [
        "run",
        "--rm",
        "--user",
        "agent",
        "--network",
        "bridge",
        "--network",
        "tracker-net",
        "-e",
        "GITHUB_TOKEN",
        "-e",
        "EMPTY",
        "-e",
        "MODE",
        "--mount",
        "type=volume,src=sleeper-data,dst=/data,readonly",
        "--mount",
        "type=bind,src=/host/cfg,dst=/cfg,readonly",
        "--entrypoint",
        "/usr/local/bin/agentctl",
        "sha256:probe-image",
        "--contract",
        "1",
        "--probe",
        "queue",
        "list",
        "--limit",
        "5",
        "--",
        "agent",
        "worker",
        "--repo",
        "example-owner/example-repo",
    ]
    assert not any(PROBE_SECRET in arg or "second" in arg for arg in argv)
    assert not {"-t", "-i", "--tty"} & set(argv)


def test_probe_environment_adds_the_container_values_to_the_docker_process() -> None:
    target = client.probe_target_from_inspect(_inspect_entry(), name="sleeper", exec_user="agent")

    env = client.probe_environment(target, {"PATH": "/host/bin", "MODE": "host", "HOME": "/me"})

    assert env == {
        "PATH": "/host/bin",
        "HOME": "/me",
        "MODE": "second",
        "GITHUB_TOKEN": PROBE_SECRET,
        "EMPTY": "",
    }


def test_invoke_probe_passes_values_only_in_the_child_environment(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fake ``docker`` reads each ``-e NAME`` from its own environment (spec 13)."""
    _probe_env(consumer_env, tmp_path, monkeypatch, ["queue-list-probe"])
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    fleet = client.discover(str(FAKE_DOCKER))
    instance = client.resolve(fleet, "sleeper")

    target = client.inspect_probe_target(str(FAKE_DOCKER), instance)
    result = client.invoke_probe(str(FAKE_DOCKER), target, ["queue", "list"])

    assert client.interpret(result)["ok"] is True
    runs = [entry for entry in _recorded(consumer_env) if entry["argv"][0] == "run"]
    assert len(runs) == 1
    assert not any(PROBE_SECRET in arg for arg in runs[0]["argv"])
    assert runs[0]["env"] == {
        "GITHUB_TOKEN": PROBE_SECRET,
        "TARGET_REPOSITORY": "example-owner/example-repo",
    }
    assert "GITHUB_TOKEN" not in os.environ


def test_inspect_probe_target_refuses_a_container_that_runs_again(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Discovery saw it stopped; the fresh ``docker inspect`` decides (spec 12.2)."""
    _probe_env(consumer_env, tmp_path, monkeypatch, [])
    fleet = client.discover(str(FAKE_DOCKER))
    instance = client.resolve(fleet, "sleeper")
    running = json.loads(json.dumps(PROBE_FLEET))
    running["containers"][0]["state"] = "running"
    Path(os.environ["FAKE_DOCKER_FLEET"]).write_text(json.dumps(running), encoding="utf-8")

    with pytest.raises(client.InstanceRunningError):
        client.inspect_probe_target(str(FAKE_DOCKER), instance)

    assert not any(entry["argv"][0] == "run" for entry in _recorded(consumer_env))


def test_queue_of_a_stopped_instance_reads_identity_offline_then_probes(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``agentfleet queue <stopped>`` prints the Queue Count read through a Probe."""
    env = _probe_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list-probe"],
        {"offline-identity": _offline_identity(["queue"])},
    )
    env.pop("GITHUB_TOKEN", None)
    completed = _run_agentfleet(["queue", "sleeper"], env)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.decode("utf-8").splitlines()[0] == "queue_count: 2 count (measured)"
    recorded = _recorded(consumer_env)
    assert _exec_argvs(recorded) == []
    runs = _run_argvs(recorded)
    assert [_agentctl_argvs_of_run(run) for run in runs] == [
        OFFLINE_IDENTITY_ARGV,
        PROBE_QUEUE_ARGV,
    ]
    assert runs[0][runs[0].index("--network") + 1] == "none"
    assert not any(PROBE_SECRET in arg for run in runs for arg in run)


def test_queue_of_a_stopped_instance_passes_the_limit_to_the_probe(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe_limited = {
        **documents.load_fixture("queue-list-probe"),
        "argv": [
            "--contract",
            "1",
            "--probe",
            "queue",
            "list",
            "--limit",
            "1",
            "--",
            "agent",
            "worker",
        ],
    }
    env = _probe_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        [],
        {"offline-identity": _offline_identity(["queue"]), "probe-limited": probe_limited},
    )
    completed = _run_agentfleet(["queue", "sleeper", "--limit", "1", "--json"], env)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.decode("utf-8") == probe_limited["stdout"]


def test_queue_of_a_stopped_instance_without_queue_is_refused_before_any_probe(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _probe_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list-probe"],
        {"offline-identity": _offline_identity(["next-issue", "stop-after"])},
    )
    completed = _run_agentfleet(["queue", "sleeper", "--json"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.unsupported_capability"]["exit_code"])
    doc = json.loads(completed.stdout.decode("utf-8"))
    assert documents.validate_client_envelope(doc) == []
    assert doc["error"]["code"] == "client.unsupported_capability"
    runs = _run_argvs(_recorded(consumer_env))
    assert [_agentctl_argvs_of_run(run) for run in runs] == [OFFLINE_IDENTITY_ARGV]


def test_queue_of_a_stopped_instance_relays_a_refused_offline_identity(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A producer that finds a live engine answers ``instance_running``: no Probe."""
    env = _probe_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["offline-identity-running", "queue-list-probe"],
    )
    completed = _run_agentfleet(["queue", "sleeper", "--json"], env)

    fixture = documents.load_fixture("offline-identity-running")
    assert completed.returncode == fixture["exit_code"]
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    runs = _run_argvs(_recorded(consumer_env))
    assert [_agentctl_argvs_of_run(run) for run in runs] == [OFFLINE_IDENTITY_ARGV]


@pytest.mark.parametrize(
    "fixture_name", ["queue-list-probe-running", "queue-list-probe-unsupported"]
)
def test_queue_of_a_stopped_instance_relays_the_probe_refusal(
    consumer_env: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fixture_name: str,
) -> None:
    refusal = {**documents.load_fixture(fixture_name), "argv": PROBE_QUEUE_ARGV}
    env = _probe_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        [],
        {"offline-identity": _offline_identity(["queue"]), "probe-refusal": refusal},
    )
    completed = _run_agentfleet(["queue", "sleeper", "--json"], env)

    assert completed.returncode == refusal["exit_code"]
    assert completed.stdout.decode("utf-8") == refusal["stdout"]


def test_queue_of_a_paused_instance_is_refused_with_no_run(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paused = json.loads(json.dumps(PROBE_FLEET))
    paused["containers"][0]["state"] = "paused"
    env = _probe_env(consumer_env, tmp_path, monkeypatch, [], fleet=paused)
    completed = _run_agentfleet(["queue", "sleeper", "--json"], env)

    table = documents.client_table()
    assert completed.returncode == int(table["client.instance_running"]["exit_code"])
    assert _run_argvs(_recorded(consumer_env)) == []
    assert _exec_argvs(_recorded(consumer_env)) == []


def test_queue_list_probe_timeout_is_the_queue_list_default() -> None:
    assert client.timeout_for("queue-list") == client.QUEUE_LIST_TIMEOUT == 30.0


def test_identity_of_an_unstarted_instance_renders_an_unknown_repository(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An Unstarted Instance names no Target Repository offline (spec section 12.1, 1.4)."""
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["offline-identity-unstarted"])
    completed = _run_agentfleet(["identity", "web-2"], env)

    assert completed.returncode == 0, completed.stderr
    lines = completed.stdout.decode("utf-8").splitlines()
    assert "repository: unknown (unstarted)" in lines
    assert "mode: offline" in lines
    assert not any(line.startswith("repository: None") for line in lines)


def test_identity_of_an_unstarted_instance_keeps_null_in_json(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["offline-identity-unstarted"])
    fixture = documents.load_fixture("offline-identity-unstarted")
    completed = _run_agentfleet(["identity", "web-2", "--json"], env)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.decode("utf-8") == fixture["stdout"]
    assert json.loads(completed.stdout)["result"]["repository"] is None


def test_status_of_an_unstarted_instance_renders_an_unknown_repository(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _fixture_env(consumer_env, tmp_path, monkeypatch, ["offline-status-unstarted"])
    completed = _run_agentfleet(["status", "web-2"], env)

    assert completed.returncode == 0, completed.stderr
    lines = completed.stdout.decode("utf-8").splitlines()
    assert "repository: unknown (unstarted)" in lines
    assert "instance: stopped (observed 2026-11-06T10:00:00Z)" in lines


def test_queue_of_an_unstarted_instance_probes_without_a_repository(
    consumer_env: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A null repository blocks nothing: the Probe runs and no argv carries it."""
    env = _probe_env(
        consumer_env,
        tmp_path,
        monkeypatch,
        ["queue-list-probe", "offline-identity-unstarted"],
    )
    completed = _run_agentfleet(["queue", "sleeper"], env)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.decode("utf-8").splitlines()[0] == "queue_count: 2 count (measured)"
    runs = _run_argvs(_recorded(consumer_env))
    assert [_agentctl_argvs_of_run(run) for run in runs] == [
        OFFLINE_IDENTITY_ARGV,
        PROBE_QUEUE_ARGV,
    ]
    assert not any(arg in ("None", "null", "") for run in runs for arg in run)
