"""Unit tests for the stub producer scripts without Docker.

``agentctl`` is executed directly with the package on ``PYTHONPATH``; the
harness verbs that need no container run as-is, while ``setup`` against a
missing Docker CLI must answer ``failed`` instead of crashing.
"""

import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from agent_operator_contract import CONTRACT_MAJOR, documents, shared, status

REPO_ROOT = Path(__file__).parent.parent
AGENTCTL = REPO_ROOT / "stub-producer" / "agentctl"
HARNESS = REPO_ROOT / "stub-producer" / "harness"
PACKAGE_SRC = REPO_ROOT / "src"


def _agentctl_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(PACKAGE_SRC) + os.pathsep + env.get("PYTHONPATH", "")
    env.setdefault("CONTRACT_REPOSITORY", "example-owner/example-repo")
    env.setdefault("CONTRACT_CAPABILITIES", "next-issue,stop-after")
    if extra:
        env.update(extra)
    return env


def _run_agentctl(argv: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(AGENTCTL), *argv],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
    )


def _durable_env(tmp_path: Path) -> dict[str, str]:
    state_dir = tmp_path / "volume"
    state_dir.mkdir()
    env = _agentctl_env()
    env["CONTRACT_STATE_DIR"] = str(state_dir)
    return env


def _stop(argv_repo: str, request_id: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            request_id,
            "--expect-repo",
            argv_repo,
        ],
        env,
    )


def _command(request_id: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(["--contract", "1", "command", request_id], env)


def test_agentctl_identity() -> None:
    completed = _run_agentctl(["--contract", "1", "identity"], _agentctl_env())

    assert completed.returncode == 0
    assert completed.stdout.endswith("\n")
    assert completed.stdout.count("\n") == 1
    doc = json.loads(completed.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_identity(doc["result"]) == []
    assert doc["result"]["repository"] == "example-owner/example-repo"
    assert doc["result"]["mode"] == "online"
    assert doc["result"]["capabilities"] == ["next-issue", "stop-after"]


def test_agentctl_identity_offline_has_null_started_at() -> None:
    completed = _run_agentctl(["--contract", "1", "--offline", "identity"], _agentctl_env())

    assert completed.returncode == 0
    doc = json.loads(completed.stdout)
    assert doc["result"]["mode"] == "offline"
    assert doc["result"]["process_started_at"] is None


def test_agentctl_status_serves_an_idle_snapshot() -> None:
    completed = _run_agentctl(["--contract", "1", "status"], _agentctl_env())

    assert completed.returncode == 0
    assert completed.stdout.endswith("\n")
    assert completed.stdout.count("\n") == 1
    doc = json.loads(completed.stdout)
    assert documents.validate_envelope(doc) == []
    snapshot = doc["result"]
    assert documents.validate_status(snapshot) == []
    assert snapshot["identity"]["repository"] == "example-owner/example-repo"
    assert snapshot["identity"]["mode"] == "online"
    assert snapshot["instance"]["state"] == "idle"
    assert snapshot["current_attempt"] is None


def test_agentctl_status_offline_serves_a_stopped_snapshot() -> None:
    completed = _run_agentctl(["--contract", "1", "--offline", "status"], _agentctl_env())

    assert completed.returncode == 0
    doc = json.loads(completed.stdout)
    assert documents.validate_envelope(doc) == []
    snapshot = doc["result"]
    assert documents.validate_status(snapshot) == []
    assert snapshot["identity"]["mode"] == "offline"
    assert snapshot["identity"]["process_started_at"] is None
    assert snapshot["instance"]["state"] == "stopped"


def test_agentctl_contract_mismatch() -> None:
    completed = _run_agentctl(["--contract", "2", "status"], _agentctl_env())

    assert completed.returncode == 4
    doc = json.loads(completed.stdout)
    assert doc["error"]["code"] == "contract_mismatch"
    assert doc["error"]["details"] == {"supported": [1]}


def test_agentctl_usage() -> None:
    completed = _run_agentctl(["--contract", "1", "stop", "--after"], _agentctl_env())

    assert completed.returncode == 2
    assert json.loads(completed.stdout)["error"]["code"] == "usage"


def test_agentctl_unsupported_capability() -> None:
    completed = _run_agentctl(
        [
            "--contract",
            "1",
            "handoff",
            "now",
            "--request-id",
            "req-ABC123",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        _agentctl_env(),
    )

    assert completed.returncode == 3
    doc = json.loads(completed.stdout)
    assert doc["error"]["code"] == "unsupported"
    assert doc["error"]["details"] == {"capability": "operator-handoff"}


def test_stub_stop_commits_and_closes_intake(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    completed = _stop("example-owner/example-repo", "req-000000000001", env)

    assert completed.returncode == 0
    doc = json.loads(completed.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_mutation_result(doc["result"]) == []
    assert doc["result"]["replayed"] is False
    record = doc["result"]["command"]
    assert record["request_id"] == "req-000000000001"
    assert record["kind"] == "stop"
    assert record["acknowledgement"] == "completed"

    status = _run_agentctl(["--contract", "1", "status"], env)
    snapshot = json.loads(status.stdout)["result"]
    assert documents.validate_status(snapshot) == []
    assert snapshot["intake"]["state"] == "closed"
    assert [command["request_id"] for command in snapshot["recent_commands"]] == [
        "req-000000000001"
    ]


def test_stub_identical_resend_replays_without_side_effects(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    first = _stop("example-owner/example-repo", "req-000000000002", env)
    second = _stop("example-owner/example-repo", "req-000000000002", env)

    assert second.returncode == 0
    replayed = json.loads(second.stdout)
    assert replayed["result"]["replayed"] is True
    assert replayed["result"]["command"] == json.loads(first.stdout)["result"]["command"]


def test_stub_same_request_id_different_payload_is_rejected(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    committed = _stop("example-owner/example-repo", "req-000000000003", env)

    assert committed.returncode == 0
    different = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-000000000003",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert different.returncode == 1
    doc = json.loads(different.stdout)
    assert doc["error"]["code"] == "payload_mismatch"

    stored = _command("req-000000000003", env)
    assert (
        json.loads(stored.stdout)["result"]["command"]
        == json.loads(committed.stdout)["result"]["command"]
    )


def test_stub_wrong_expect_repo_on_any_mutation_stores_nothing(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    for operation in ("stop", "resume"):
        argv = [operation] if operation == "stop" else ["resume"]
        completed = _run_agentctl(
            [
                "--contract",
                "1",
                *argv,
                "--request-id",
                f"req-00000000{operation}",
                "--expect-repo",
                "example-owner/other-repo",
            ],
            env,
        )

        assert completed.returncode == 1
        doc = json.loads(completed.stdout)
        assert doc["error"]["code"] == "repository_mismatch"
        assert doc["error"]["request_id"] == f"req-00000000{operation}"

        stored = _command(f"req-00000000{operation}", env)
        assert stored.returncode == 5
        assert json.loads(stored.stdout)["error"]["code"] == "not_found"


def test_stub_resume_reopens_and_second_resume_is_rejected(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    assert _stop("example-owner/example-repo", "req-000000000004", env).returncode == 0

    reopened = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-000000000005",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert reopened.returncode == 0
    doc = json.loads(reopened.stdout)
    assert documents.validate_mutation_result(doc["result"]) == []
    assert doc["result"]["command"]["kind"] == "resume"

    refused = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-000000000006",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000006", env).returncode == 5


def test_stub_resume_supersedes_a_pending_stop_plan(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    planned = _run_agentctl(
        [
            "--contract",
            "1",
            "stop",
            "--after",
            "3",
            "--request-id",
            "req-000000000010",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert planned.returncode == 0
    assert json.loads(planned.stdout)["result"]["command"]["kind"] == "stop_after"

    reopened = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-000000000011",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert reopened.returncode == 0
    doc = json.loads(reopened.stdout)
    assert doc["result"]["command"]["kind"] == "resume"
    assert (
        json.loads(_command("req-000000000010", env).stdout)["result"]["command"]["acknowledgement"]
        == "superseded"
    )


def test_stub_stop_after_counts_down_remaining(tmp_path: Path) -> None:
    """``stop --after 2`` decrements ``remaining`` as finalized Attempts count."""

    agentctl_env, harness_env = _stub_stack(tmp_path)
    _stub_claim(agentctl_env, harness_env, 111)
    planned = _run_agentctl(
        [
            "--contract",
            "1",
            "stop",
            "--after",
            "2",
            "--request-id",
            "req-stop-after-count",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        agentctl_env,
    )
    assert planned.returncode == 0, planned.stdout + planned.stderr
    assert json.loads(planned.stdout)["result"]["command"]["acknowledgement"] == "accepted"

    _harness_verb(harness_env, "finish-attempt", {"native_outcome": "complete"})
    _harness_verb(harness_env, "set-issue", {"issue": 111, "eligible": False})
    snapshot = _status(agentctl_env)
    intake = snapshot["intake"]
    assert isinstance(intake, dict)
    plan = intake["stop_plan"]
    assert isinstance(plan, dict)
    assert plan["remaining"] == 1
    assert plan["counted"] == 1
    assert intake["state"] == "open"
    assert (
        json.loads(_command("req-stop-after-count", agentctl_env).stdout)["result"]["command"][
            "acknowledgement"
        ]
        == "accepted"
    )

    _harness_verb(harness_env, "stop-container", {})
    _harness_verb(harness_env, "start-container", {})
    _harness_verb(harness_env, "release", {})
    snapshot = _status(agentctl_env)
    intake = snapshot["intake"]
    assert isinstance(intake, dict)
    plan = intake["stop_plan"]
    assert isinstance(plan, dict)
    assert plan["remaining"] == 1
    assert plan["counted"] == 1
    assert intake["state"] == "open"

    _stub_claim(agentctl_env, harness_env, 112)
    _harness_verb(harness_env, "finish-attempt", {"native_outcome": "complete"})
    snapshot = _status(agentctl_env)
    intake = snapshot["intake"]
    assert isinstance(intake, dict)
    assert intake["stop_plan"] is None
    assert intake["state"] == "closed"
    assert (
        json.loads(_command("req-stop-after-count", agentctl_env).stdout)["result"]["command"][
            "acknowledgement"
        ]
        == "completed"
    )


def _next_issue(
    issue: int, request_id: str, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(
        [
            "--contract",
            "1",
            "next",
            "issue",
            str(issue),
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )


def test_stub_stop_after_zero_is_invalid_argument(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    refused = _run_agentctl(
        [
            "--contract",
            "1",
            "stop",
            "--after",
            "0",
            "--request-id",
            "req-000000000020",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "invalid_argument"
    assert _command("req-000000000020", env).returncode == 5
    assert _stop("example-owner/example-repo", "req-000000000020", env).returncode == 0


def test_stub_next_issue_commits_priority_and_claims_it(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 122, True)
    _patch_state(env, "doc['hold'] = {'point': 'before-claim', 'scope': 'next'}")

    prioritized = _next_issue(122, "req-000000000021", env)

    assert prioritized.returncode == 0
    record = json.loads(prioritized.stdout)["result"]["command"]
    assert record["kind"] == "next_issue"
    assert record["acknowledgement"] == "accepted"
    held = _status(env)
    assert held["current_attempt"] is None
    assert held["intake"]["priority"]["issue"] == 122  # type: ignore[index]

    _patch_state(env, "doc['hold'] = None")
    snapshot = _status(env)

    assert snapshot["current_attempt"]["issue"]["number"] == 122  # type: ignore[index]
    assert snapshot["intake"]["priority"] is None  # type: ignore[index]
    stored = _command("req-000000000021", env)
    assert json.loads(stored.stdout)["result"]["command"]["acknowledgement"] == "completed"


def test_stub_next_issue_supersedes_the_previous_priority(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 122, True)
    _patch_state(env, "doc['hold'] = {'point': 'before-claim', 'scope': 'next'}")

    assert _next_issue(121, "req-000000000022", env).returncode == 0
    assert _next_issue(122, "req-000000000023", env).returncode == 0

    _patch_state(env, "doc['hold'] = None")
    snapshot = _status(env)

    assert snapshot["current_attempt"]["issue"]["number"] == 122  # type: ignore[index]
    assert (
        json.loads(_command("req-000000000022", env).stdout)["result"]["command"]["acknowledgement"]
        == "superseded"
    )
    assert (
        json.loads(_command("req-000000000023", env).stdout)["result"]["command"]["acknowledgement"]
        == "completed"
    )


def test_stub_next_issue_ineligible_at_commit_is_rejected(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 124, False)

    refused = _next_issue(124, "req-000000000024", env)

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000024", env).returncode == 5
    assert _stop("example-owner/example-repo", "req-000000000024", env).returncode == 0


def test_stub_next_issue_ineligible_at_claim_is_not_fulfilled(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 123, True)
    _set_issue(env, 124, True)
    _patch_state(env, "doc['hold'] = {'point': 'before-claim', 'scope': 'next'}")

    assert _next_issue(124, "req-000000000025", env).returncode == 0
    _set_issue(env, 124, False)
    _patch_state(env, "doc['hold'] = None")
    snapshot = _status(env)

    assert snapshot["current_attempt"]["issue"]["number"] == 123  # type: ignore[index]
    stored = _command("req-000000000025", env)
    assert json.loads(stored.stdout)["result"]["command"]["acknowledgement"] == "not_fulfilled"


def test_stub_command_found_and_not_found(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    assert _stop("example-owner/example-repo", "req-000000000007", env).returncode == 0

    found = _command("req-000000000007", env)

    assert found.returncode == 0
    doc = json.loads(found.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_command_result(doc["result"]) == []
    assert doc["result"]["command"]["request_id"] == "req-000000000007"

    missing = _command("req-000000000008", env)

    assert missing.returncode == 5
    assert json.loads(missing.stdout)["error"]["code"] == "not_found"


def test_stub_invalid_request_id_is_invalid_argument(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    completed = _stop("example-owner/example-repo", "not a valid id!", env)

    assert completed.returncode == 1
    assert json.loads(completed.stdout)["error"]["code"] == "invalid_argument"


def test_stub_intake_is_durable_offline(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    assert _stop("example-owner/example-repo", "req-000000000009", env).returncode == 0

    offline = _run_agentctl(["--contract", "1", "--offline", "status"], env)
    snapshot = json.loads(offline.stdout)["result"]

    assert offline.returncode == 0
    assert snapshot["instance"]["state"] == "stopped"
    assert snapshot["intake"]["state"] == "closed"

    read = _run_agentctl(["--contract", "1", "--offline", "command", "req-000000000009"], env)

    assert read.returncode == 0
    assert json.loads(read.stdout)["result"]["command"]["kind"] == "stop"

    state_files = list((tmp_path / "volume").glob("*.json"))
    assert state_files, "the stub keeps its Intake and command store on its volume"


@pytest.mark.parametrize(
    ("operation", "request_id"),
    [
        (["stop"], "req-000000000041"),
        (["resume"], "req-000000000042"),
        (["stop", "--after", "2"], "req-000000000043"),
        (["next", "issue", "7"], "req-000000000044"),
        (["handoff", "now"], "req-000000000046"),
        (["recovery", "retry", "attempt-1"], "req-000000000047"),
        (
            ["recovery", "release", "attempt-1", "--saved-at", "somewhere"],
            "req-000000000048",
        ),
        (["errors", "reset"], "req-000000000049"),
    ],
)
def test_stub_offline_mutations_are_unsupported_and_store_nothing(
    tmp_path: Path, operation: list[str], request_id: str
) -> None:
    env = _durable_env(tmp_path)
    argv = [
        "--contract",
        "1",
        "--offline",
        *operation,
        "--request-id",
        request_id,
        "--expect-repo",
        "example-owner/example-repo",
    ]
    refused = _run_agentctl(argv, env)

    assert refused.returncode == 3, refused.stdout + refused.stderr
    doc = json.loads(refused.stdout)
    assert documents.validate_envelope(doc) == []
    assert doc["error"]["code"] == "unsupported"
    assert doc["error"]["details"] == {"mode": "offline"}
    assert doc["error"]["request_id"] == request_id

    missing = _run_agentctl(["--contract", "1", "command", request_id], env)
    assert missing.returncode == 5
    assert json.loads(missing.stdout)["error"]["code"] == "not_found"


def test_stub_offline_reads_serve_every_read_from_the_volume(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 302, True)
    claimed = _status(env)
    current = claimed["current_attempt"]
    assert isinstance(current, dict)
    assert isinstance(current["attempt_id"], str)
    attempt_id: str = current["attempt_id"]
    assert _stop("example-owner/example-repo", "req-000000000045", env).returncode == 0

    identity = _run_agentctl(["--contract", "1", "--offline", "identity"], env)
    assert identity.returncode == 0, identity.stdout + identity.stderr
    identity_doc = json.loads(identity.stdout)
    assert documents.validate_envelope(identity_doc) == []
    assert documents.validate_identity(identity_doc["result"]) == []
    assert identity_doc["result"]["mode"] == "offline"
    assert identity_doc["result"]["process_started_at"] is None

    offline_status = _run_agentctl(["--contract", "1", "--offline", "status"], env)
    assert offline_status.returncode == 0, offline_status.stdout + offline_status.stderr
    snapshot = json.loads(offline_status.stdout)["result"]
    assert documents.validate_status(snapshot) == []
    assert snapshot["identity"]["mode"] == "offline"
    assert snapshot["identity"]["process_started_at"] is None
    assert snapshot["instance"]["state"] == "stopped"
    assert snapshot["current_attempt"] is None

    read = _run_agentctl(["--contract", "1", "--offline", "command", "req-000000000045"], env)
    assert read.returncode == 0, read.stdout + read.stderr
    assert json.loads(read.stdout)["result"]["command"]["kind"] == "stop"

    listed = _run_agentctl(["--contract", "1", "--offline", "attempts", "list"], env)
    assert listed.returncode == 0, listed.stdout + listed.stderr
    listed_doc = json.loads(listed.stdout)
    assert documents.validate_envelope(listed_doc) == []
    assert attempt_id in [entry["attempt_id"] for entry in listed_doc["result"]["attempts"]]

    shown = _run_agentctl(["--contract", "1", "--offline", "attempts", "show", attempt_id], env)
    assert shown.returncode == 0, shown.stdout + shown.stderr
    shown_doc = json.loads(shown.stdout)
    assert documents.validate_envelope(shown_doc) == []
    assert shown_doc["result"]["attempt"]["attempt_id"] == attempt_id

    exported = _run_agentctl_raw(
        ["--contract", "1", "--offline", "attempts", "export", attempt_id], env
    )
    assert exported.returncode == 0, exported.stderr.decode("utf-8", "replace")
    with tarfile.open(fileobj=io.BytesIO(exported.stdout), mode="r:") as archive:
        names = archive.getnames()
        assert names
        assert names[0] == "manifest.json"
        manifest_file = archive.extractfile("manifest.json")
        assert manifest_file is not None
        manifest = json.loads(manifest_file.read())
        assert manifest["attempt"]["attempt_id"] == attempt_id


def test_stub_offline_reads_write_nothing(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 303, True)
    claimed = _status(env)
    current = claimed["current_attempt"]
    assert isinstance(current, dict)
    assert isinstance(current["attempt_id"], str)
    attempt_id: str = current["attempt_id"]
    assert _stop("example-owner/example-repo", "req-000000000046", env).returncode == 0

    # Prime one offline read: probing the engine lock may create the lock file.
    assert _run_agentctl(["--contract", "1", "--offline", "identity"], env).returncode == 0
    volume = tmp_path / "volume"

    def _tree() -> dict[str, bytes]:
        tree: dict[str, bytes] = {}
        for path in sorted(volume.rglob("*")):
            key = str(path.relative_to(volume))
            tree[key] = path.read_bytes() if path.is_file() else b"<dir>"
        return tree

    before = _tree()

    assert _run_agentctl(["--contract", "1", "--offline", "identity"], env).returncode == 0
    assert _run_agentctl(["--contract", "1", "--offline", "status"], env).returncode == 0
    assert (
        _run_agentctl(
            ["--contract", "1", "--offline", "command", "req-000000000046"], env
        ).returncode
        == 0
    )
    assert _run_agentctl(["--contract", "1", "--offline", "attempts", "list"], env).returncode == 0
    assert (
        _run_agentctl(
            ["--contract", "1", "--offline", "attempts", "show", attempt_id], env
        ).returncode
        == 0
    )
    assert (
        _run_agentctl_raw(
            ["--contract", "1", "--offline", "attempts", "export", attempt_id], env
        ).returncode
        == 0
    )

    after = _tree()
    assert after == before, "offline reads must not write to the volume"


def test_stub_offline_read_refused_while_engine_holds_the_lock(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    env = _durable_env(tmp_path)
    lock_path = tmp_path / "volume" / "agent-operator-contract.lock"
    with open(lock_path, "a", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            refused = _run_agentctl(["--contract", "1", "--offline", "identity"], env)
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    fixture_path = (
        REPO_ROOT
        / "src"
        / "agent_operator_contract"
        / "fixtures"
        / "agentctl"
        / "offline-identity-running.json"
    )
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))

    assert refused.returncode == 1
    assert refused.returncode == fixture["exit_code"]
    # The fixture records a contract 1.0 producer; the stub speaks this library's minor.
    reply = json.loads(refused.stdout)
    recorded = json.loads(fixture["stdout"])
    assert reply.pop("contract") == shared.CONTRACT_VERSION
    recorded.pop("contract")
    assert reply == recorded
    assert refused.stderr == fixture["stderr"]


def test_stub_offline_identity_reads_its_configuration_from_the_volume(tmp_path: Path) -> None:
    # docker run for an Offline Read carries no environment (spec 3.2).
    env = _durable_env(tmp_path)
    env.pop("CONTRACT_CAPABILITIES", None)
    env.pop("CONTRACT_REPOSITORY", None)
    (tmp_path / "volume" / "agent-operator-contract.config.json").write_text(
        json.dumps({"repository": "acme/widgets", "capabilities": ["pool", "stop-after"]}),
        encoding="utf-8",
    )

    answered = _run_agentctl(["--contract", "1", "--offline", "identity"], env)

    identity = json.loads(answered.stdout)["result"]
    assert identity["repository"] == "acme/widgets"
    assert identity["capabilities"] == ["pool", "stop-after"]


def test_stub_offline_lock_probe_works_on_a_read_only_volume(tmp_path: Path) -> None:
    # An Offline Read mounts the volume read-only (spec 3.2): the probe must
    # still see a live holder, and must still serve when the lock is free.
    fcntl = pytest.importorskip("fcntl")
    env = _durable_env(tmp_path)
    volume = tmp_path / "volume"
    lock_path = volume / "agent-operator-contract.lock"
    lock_path.touch()
    with open(lock_path, "a", encoding="utf-8") as handle:
        lock_path.chmod(0o444)
        volume.chmod(0o555)
        try:
            served = _run_agentctl(["--contract", "1", "--offline", "identity"], env)
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            try:
                refused = _run_agentctl(["--contract", "1", "--offline", "identity"], env)
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            volume.chmod(0o755)
            lock_path.chmod(0o644)

    assert served.returncode == 0, served.stdout
    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["details"] == {"reason": "instance_running"}


def test_stub_crash_between_commit_and_reply_replays_on_retry(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _patch_state(env, "doc['crash_armed'] = {'point': 'between-commit-and-reply'}")
    crashed = _stop("example-owner/example-repo", "req-000000000020", env)

    assert crashed.returncode == 6
    doc = json.loads(crashed.stdout)
    assert documents.validate_envelope(doc) == []
    assert doc["error"]["code"] == "agent_unreachable"

    _patch_state(env, "doc['engine_alive'] = True")
    retry = _stop("example-owner/example-repo", "req-000000000020", env)

    assert retry.returncode == 0
    doc = json.loads(retry.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_mutation_result(doc["result"]) == []
    assert doc["result"]["replayed"] is True
    stored = _command("req-000000000020", env)
    assert json.loads(stored.stdout)["result"]["command"] == doc["result"]["command"]
    status = _run_agentctl(["--contract", "1", "status"], env)
    snapshot = json.loads(status.stdout)["result"]
    assert snapshot["intake"]["state"] == "closed"
    assert [command["request_id"] for command in snapshot["recent_commands"]] == [
        "req-000000000020"
    ]


def test_stub_crash_flag_is_one_shot(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _patch_state(env, "doc['crash_armed'] = {'point': 'between-commit-and-reply'}")
    crashed = _stop("example-owner/example-repo", "req-000000000021", env)

    assert crashed.returncode == 6
    assert json.loads(crashed.stdout)["error"]["code"] == "agent_unreachable"

    # The crash commit closed the intake, so after a restart a resume commits
    # normally: the one-shot was consumed and the process replies.
    _patch_state(env, "doc['engine_alive'] = True")
    reopened = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-000000000022",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )

    assert reopened.returncode == 0
    assert json.loads(reopened.stdout)["result"]["replayed"] is False


def _run_harness(
    argv: list[str], env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(HARNESS), *argv],
        capture_output=True,
        text=True,
        timeout=60,
        env=env or dict(os.environ),
    )


def test_harness_without_a_verb_answers_usage() -> None:
    completed = _run_harness([])

    assert completed.returncode == 2
    doc = json.loads(completed.stdout)
    assert "verb" not in doc
    assert documents.validate_harness_reply(doc) == []


def test_harness_unknown_verb_answers_usage() -> None:
    completed = _run_harness(["frobnicate", json.dumps({"verb": "frobnicate", "params": {}})])

    assert completed.returncode == 2
    assert json.loads(completed.stdout)["error"]["code"] == "usage"


def test_harness_verb_mismatch_answers_usage() -> None:
    completed = _run_harness(["setup", json.dumps({"verb": "teardown", "params": {}})])

    assert completed.returncode == 2


def test_harness_hold_without_instance_answers_failed(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")

    completed = _run_harness(["hold", json.dumps({"verb": "hold", "params": {}})], env)

    assert completed.returncode == 1
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["error"]["code"] == "failed"


def test_harness_hold_points_match_library() -> None:
    import runpy

    namespace = runpy.run_path(str(HARNESS), run_name="stub_harness_consts")

    assert tuple(namespace["HOLD_POINTS"]) == documents.HOLD_POINTS


def test_harness_crash_points_match_library() -> None:
    import runpy

    namespace = runpy.run_path(str(HARNESS), run_name="stub_harness_consts")

    assert tuple(namespace["CRASH_POINTS"]) == documents.CRASH_POINTS


def test_harness_crash_unknown_point_answers_usage(tmp_path: Path) -> None:
    env = _harness_env(tmp_path)
    completed = _run_harness(
        ["crash", json.dumps({"verb": "crash", "params": {"point": "mid-sentence"}})], env
    )

    assert completed.returncode == 2
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["error"]["code"] == "usage"


def test_harness_crash_known_points_are_supported(tmp_path: Path) -> None:
    import runpy

    namespace = runpy.run_path(str(HARNESS), run_name="stub_harness_consts")
    for point in namespace["CRASH_POINTS"]:
        env = _harness_env(tmp_path)
        completed = _run_harness(
            ["crash", json.dumps({"verb": "crash", "params": {"point": point}})], env
        )
        # The stub harness implements every crash point; without a real
        # container the mutation fails at the Docker step, not as unsupported.
        assert completed.returncode == 1, point
        doc = json.loads(completed.stdout)
        assert documents.validate_harness_reply(doc) == []
        assert doc["error"]["code"] == "failed", point


def test_harness_crash_without_setup_answers_failed(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")

    completed = _run_harness(
        ["crash", json.dumps({"verb": "crash", "params": {"point": "between-commit-and-reply"}})],
        env,
    )

    assert completed.returncode == 1
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["error"]["code"] == "failed"


def test_harness_crash_arms_the_stub_flag(tmp_path: Path) -> None:
    import runpy

    namespace = runpy.run_path(str(HARNESS), run_name="stub_harness_consts")
    engine_state = tmp_path / "engine-state.json"
    engine_state.write_text(namespace["_FRESH_DOC"], encoding="utf-8")
    # Fake `docker exec ... python3 -` by running the stdin script against a
    # local engine state file instead of a container volume.
    fake_docker = tmp_path / "docker"
    fake_docker.write_text(
        "#!/usr/bin/env python3\n"
        "import os\n"
        "import sys\n"
        "if len(sys.argv) < 2 or sys.argv[1] != 'exec':\n"
        "    sys.exit(0)\n"
        "target = os.environ['FAKE_ENGINE_STATE']\n"
        "script = sys.stdin.read().replace('/data/agent-operator-contract.json', target)\n"
        "exec(compile(script, '<engine>', 'exec'), {})\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"container": "stub-1", "volume": "stub-1-data"}), encoding="utf-8")
    env = dict(os.environ)
    env["DOCKER"] = str(fake_docker)
    env["STUB_HARNESS_STATE"] = str(state)
    env["FAKE_ENGINE_STATE"] = str(engine_state)

    completed = _run_harness(
        ["crash", json.dumps({"verb": "crash", "params": {"point": "between-commit-and-reply"}})],
        env,
    )

    assert completed.returncode == 0
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["result"] == {"point": "between-commit-and-reply"}
    engine = json.loads(engine_state.read_text(encoding="utf-8"))
    assert engine["crash_armed"] == {"point": "between-commit-and-reply"}


def test_harness_teardown_without_state_removes_nothing(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")

    completed = _run_harness(["teardown", json.dumps({"verb": "teardown", "params": {}})], env)

    assert completed.returncode == 0
    assert json.loads(completed.stdout)["result"] == {"removed": False}


def test_harness_setup_without_docker_answers_failed(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")
    env["DOCKER"] = "nonexistent-docker-binary-for-tests"

    completed = _run_harness(
        [
            "setup",
            json.dumps(
                {
                    "verb": "setup",
                    "params": {
                        "repository": "example-owner/example-repo",
                        "capabilities": ["next-issue", "stop-after"],
                    },
                }
            ),
        ],
        env,
    )

    assert completed.returncode == 1
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["error"]["code"] == "failed"


def _state_file(env: dict[str, str]) -> Path:
    return Path(env["CONTRACT_STATE_DIR"]) / "agent-operator-contract.json"


def _patch_state(env: dict[str, str], mutator: str) -> None:
    path = _state_file(env)
    lines = [
        "import json",
        f"path = {str(path)!r}",
        "try:",
        "    doc = json.load(open(path))",
        "    assert isinstance(doc, dict)",
        "except Exception:",
        "    doc = {}",
        mutator,
        'tmp = path + ".tmp"',
        'json.dump(doc, open(tmp, "w"), sort_keys=True)',
        "import os",
        "os.replace(tmp, path)",
    ]
    script = "\n".join(lines) + "\n"
    subprocess.run([sys.executable, "-c", script], check=True, timeout=60)


def _status(env: dict[str, str]) -> dict[str, object]:
    completed = _run_agentctl(["--contract", "1", "status"], env)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    doc = json.loads(completed.stdout)
    assert documents.validate_envelope(doc) == []
    snapshot = doc["result"]
    assert documents.validate_status(snapshot) == []
    assert isinstance(snapshot, dict)
    return snapshot


def _set_issue(env: dict[str, str], issue: int, eligible: bool) -> None:
    _patch_state(
        env,
        f"doc.setdefault('issues', {{}})[str({issue})]"
        f" = {{'eligible': {eligible!r}, 'title': 'Issue {issue}'}}",
    )


def test_stub_claim_opens_for_an_eligible_issue(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 101, True)

    snapshot = _status(env)

    assert snapshot["current_attempt"] is not None
    assert snapshot["instance"]["state"] == "active"  # type: ignore[index]


def test_stub_speaks_the_library_contract_version(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 111, True)
    identity = json.loads(_run_agentctl(["--contract", "1", "identity"], env).stdout)
    snapshot = _status(env)
    current = snapshot["current_attempt"]
    assert isinstance(current, dict)

    completed = _run_agentctl_raw(
        ["--contract", "1", "attempts", "export", current["attempt_id"]], env
    )
    assert completed.returncode == 0, completed.stderr
    with tarfile.open(fileobj=io.BytesIO(completed.stdout), mode="r:") as archive:
        member = archive.extractfile("manifest.json")
        assert member is not None
        manifest = json.loads(member.read())

    expected = {"major": CONTRACT_MAJOR, "minor": shared.CONTRACT_MINOR}
    assert identity["contract"] == shared.CONTRACT_VERSION
    assert identity["result"]["contract"] == expected
    assert snapshot["identity"]["contract"] == expected  # type: ignore[index]
    assert manifest["contract"] == shared.CONTRACT_VERSION


def test_stub_reports_spend_per_usage_origin_without_telemetry(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 112, True)

    snapshot = _status(env)
    parsed = status.parse_status_strict(snapshot)

    assert parsed.current_attempt is not None
    by_origin = parsed.current_attempt.budget.by_origin
    assert by_origin is not None
    assert set(by_origin) == {"main"}
    assert by_origin["main"].effective_tokens.basis == "unavailable"
    assert by_origin["main"].cost_usd.unit == "usd"
    figures = parsed.current_attempt.figures
    for name in ("context_threshold", "subagents_running", "subagents_ended"):
        assert figures[name].basis == "unavailable"


def test_stub_hold_before_claim_blocks_the_claim(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 101, True)
    _patch_state(env, "doc['hold'] = {'point': 'before-claim', 'scope': 'next'}")

    snapshot = _status(env)

    assert snapshot["current_attempt"] is None
    assert snapshot["instance"]["state"] == "idle"  # type: ignore[index]


def test_stub_stop_before_claim_then_crash_stays_closed(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 101, True)
    _patch_state(env, "doc['hold'] = {'point': 'before-claim', 'scope': 'next'}")
    assert _stop("example-owner/example-repo", "req-before-claim-1", env).returncode == 0

    _patch_state(env, "doc['engine_alive'] = False\ndoc['recovery_pending'] = False")
    crashed = _run_agentctl(["--contract", "1", "status"], env)
    assert crashed.returncode == 6
    assert json.loads(crashed.stdout)["error"]["code"] == "agent_unreachable"

    _patch_state(env, "doc['engine_alive'] = True\ndoc['startup_hold'] = True")
    starting = _status(env)
    assert starting["instance"]["state"] == "starting"  # type: ignore[index]
    assert starting["current_attempt"] is None

    _patch_state(env, "doc['startup_hold'] = False\ndoc['hold'] = None")
    snapshot = _status(env)

    assert snapshot["intake"]["state"] == "closed"  # type: ignore[index]
    assert snapshot["current_attempt"] is None
    stored = _command("req-before-claim-1", env)
    assert json.loads(stored.stdout)["result"]["command"]["acknowledgement"] == "completed"


def test_stub_stop_after_claim_is_accepted_until_the_attempt_finishes(
    tmp_path: Path,
) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 102, True)
    claimed = _status(env)
    assert claimed["current_attempt"] is not None
    attempt_id = claimed["current_attempt"]["attempt_id"]  # type: ignore[index]

    stopped = _run_agentctl(
        [
            "--contract",
            "1",
            "stop",
            "--request-id",
            "req-after-claim-1",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )
    assert stopped.returncode == 0
    record = json.loads(stopped.stdout)["result"]["command"]
    assert record["acknowledgement"] == "accepted"

    draining = _status(env)
    assert draining["instance"]["state"] == "draining"  # type: ignore[index]
    assert draining["intake"]["pending_stop"] is not None  # type: ignore[index]

    _patch_state(
        env,
        "active = doc.pop('active_attempt')\n"
        "import datetime\n"
        "now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)"
        ".isoformat().replace('+00:00', 'Z')\n"
        "summary = {'attempt_id': active['attempt_id'], "
        "'issue': {'number': active['issue_number'], 'title': active['issue_title']}, "
        "'started_at': active['started_at'], 'finished_at': now, "
        "'lifecycle_state': 'finished', "
        "'outcome': {'native': 'complete', 'reason': None, 'label': 'Complete'}, "
        "'delivery': None, 'attention_required': False, 'sealed': True, "
        "'sealed_at': now}\n"
        "doc.setdefault('attempts', {})[summary['attempt_id']] = summary\n"
        "doc.setdefault('attempt_order', []).append(summary['attempt_id'])\n"
        "doc['last_finished'] = summary",
    )
    finished = _status(env)

    assert finished["current_attempt"] is None
    assert finished["last_finished"]["attempt_id"] == attempt_id  # type: ignore[index]
    stored = _command("req-after-claim-1", env)
    assert json.loads(stored.stdout)["result"]["command"]["acknowledgement"] == "completed"


def test_stub_stop_during_starting_never_opens_a_claim(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 103, True)
    _patch_state(env, "doc['startup_hold'] = True")

    starting = _status(env)
    assert starting["instance"]["state"] == "starting"  # type: ignore[index]

    stopped = _stop("example-owner/example-repo", "req-starting-1", env)
    assert stopped.returncode == 0
    assert json.loads(stopped.stdout)["result"]["command"]["acknowledgement"] == "completed"

    _patch_state(env, "doc['startup_hold'] = False")
    snapshot = _status(env)

    assert snapshot["current_attempt"] is None
    assert snapshot["intake"]["state"] == "closed"  # type: ignore[index]
    assert snapshot["instance"]["state"] == "paused"  # type: ignore[index]


def test_stub_resume_supersedes_an_accepted_stop(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 104, True)
    assert _status(env)["current_attempt"] is not None

    assert _stop("example-owner/example-repo", "req-supersede-stop", env).returncode == 0
    reopened = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-supersede-resume",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )
    assert reopened.returncode == 0

    assert (
        json.loads(_command("req-supersede-stop", env).stdout)["result"]["command"][
            "acknowledgement"
        ]
        == "superseded"
    )
    snapshot = _status(env)
    assert snapshot["intake"]["state"] == "open"  # type: ignore[index]
    assert snapshot["instance"]["state"] == "active"  # type: ignore[index]


def test_stub_halt_is_reported_after_restart_and_offline(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _patch_state(
        env,
        "import datetime\n"
        "now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)"
        ".isoformat().replace('+00:00', 'Z')\n"
        "doc['last_halt'] = {'reason': 'stub-halt', 'detail': '', 'at': now}\n"
        "doc.setdefault('recent_events', []).append({'at': now, 'level': 'error', "
        "'event': 'halted', 'reason': 'stub-halt', 'text': 'halted stub-halt'})\n"
        "doc['engine_alive'] = False",
    )
    dead = _run_agentctl(["--contract", "1", "status"], env)
    assert dead.returncode == 6

    _patch_state(env, "doc['engine_alive'] = True\ndoc['startup_hold'] = True")
    starting = _status(env)
    assert starting["instance"]["last_halt"]["reason"] == "stub-halt"  # type: ignore[index]

    _patch_state(env, "doc['startup_hold'] = False")
    snapshot = _status(env)
    assert snapshot["instance"]["last_halt"]["reason"] == "stub-halt"  # type: ignore[index]
    recent_events = snapshot["recent_events"]
    assert isinstance(recent_events, list)
    events = [
        event
        for event in recent_events
        if isinstance(event, dict) and event.get("event") == "halted"
    ]
    assert events
    last = events[-1]
    assert isinstance(last, dict)
    assert last.get("reason") == "stub-halt"

    offline = _run_agentctl(["--contract", "1", "--offline", "status"], env)
    assert offline.returncode == 0
    offline_snapshot = json.loads(offline.stdout)["result"]
    assert documents.validate_status(offline_snapshot) == []
    assert offline_snapshot["instance"]["state"] == "stopped"
    assert offline_snapshot["instance"]["last_halt"]["reason"] == "stub-halt"


def test_stub_publication_pending_recovers_without_changing_the_verdict(
    tmp_path: Path,
) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 106, True)
    claimed = _status(env)
    assert claimed["current_attempt"] is not None
    attempt_id = claimed["current_attempt"]["attempt_id"]  # type: ignore[index]

    _patch_state(
        env,
        "doc['active_attempt']['outcome_native'] = 'complete'\n"
        "doc['active_attempt']['publication_pending'] = True\n"
        "doc['defer_armed'] = False\n"
        "doc['recovery_pending'] = True",
    )
    recovering = _status(env)
    assert recovering["instance"]["state"] == "recovering"  # type: ignore[index]
    assert recovering["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]

    _patch_state(
        env,
        "import datetime\n"
        "now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)"
        ".isoformat().replace('+00:00', 'Z')\n"
        "active = doc['active_attempt']\n"
        "summary = {'attempt_id': active['attempt_id'], "
        "'issue': {'number': active['issue_number'], 'title': active['issue_title']}, "
        "'started_at': active['started_at'], 'finished_at': now, "
        "'lifecycle_state': 'finished', "
        "'outcome': {'native': active['outcome_native'], 'reason': None, "
        "'label': 'Complete'}, 'delivery': None, 'attention_required': False, "
        "'sealed': True, 'sealed_at': now}\n"
        "doc.setdefault('attempts', {})[summary['attempt_id']] = summary\n"
        "doc.setdefault('attempt_order', []).append(summary['attempt_id'])\n"
        "doc['last_finished'] = summary\n"
        "doc['active_attempt'] = None\n"
        "doc['recovery_pending'] = False",
    )
    done = _status(env)
    assert done["last_finished"]["outcome"]["native"] == "complete"  # type: ignore[index]

    assert _stop("example-owner/example-repo", "req-verdict-stop", env).returncode == 0
    resumed = _run_agentctl(
        [
            "--contract",
            "1",
            "resume",
            "--request-id",
            "req-verdict-resume",
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )
    assert resumed.returncode == 0
    again = _status(env)
    assert again["last_finished"]["outcome"]["native"] == "complete"  # type: ignore[index]


def test_stub_attempts_list_and_show_validate(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 107, True)
    claimed = _status(env)
    assert claimed["current_attempt"] is not None
    attempt_id = claimed["current_attempt"]["attempt_id"]  # type: ignore[index]

    listed = _run_agentctl(["--contract", "1", "attempts", "list"], env)
    assert listed.returncode == 0
    assert json.loads(listed.stdout)["result"]["attempts"]

    shown = _run_agentctl(["--contract", "1", "attempts", "show", attempt_id], env)
    assert shown.returncode == 0
    doc = json.loads(shown.stdout)
    assert doc["result"]["attempt"]["attempt_id"] == attempt_id

    missing = _run_agentctl(["--contract", "1", "attempts", "show", "no-such-attempt"], env)
    assert missing.returncode == 5
    assert json.loads(missing.stdout)["error"]["code"] == "not_found"


def test_stub_attempts_list_pages_newest_first_with_opaque_cursor(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _patch_state(
        env,
        "doc.setdefault('attempts', {})\n"
        "doc.setdefault('attempt_order', [])\n"
        "for i in range(1, 26):\n"
        "    started = '2026-11-06T07:' + ('%02d' % i) + ':00Z'\n"
        "    summary = {'attempt_id': 'seeded-' + str(i), "
        "'issue': {'number': 40 + i, 'title': 'Issue ' + str(40 + i)}, "
        "'started_at': started, 'finished_at': '2026-11-06T09:00:00Z', "
        "'lifecycle_state': 'finished', "
        "'outcome': {'native': 'complete', 'reason': None, 'label': 'Complete'}, "
        "'delivery': None, 'attention_required': False, "
        "'sealed': True, 'sealed_at': '2026-11-06T09:00:00Z'}\n"
        "    doc['attempts'][summary['attempt_id']] = summary\n"
        "    doc['attempt_order'].append(summary['attempt_id'])\n"
        "doc['last_finished'] = doc['attempts']['seeded-25']",
    )

    listed = _run_agentctl(["--contract", "1", "attempts", "list"], env)
    assert listed.returncode == 0, listed.stderr
    result = json.loads(listed.stdout)["result"]
    assert documents.validate_attempts_list(result) == []
    assert next(entry["attempt_id"] for entry in result["attempts"]) == "seeded-25"
    assert len(result["attempts"]) == 20
    assert result["next_cursor"] is None or isinstance(result["next_cursor"], str)

    first = _run_agentctl(["--contract", "1", "attempts", "list", "--limit", "1"], env)
    assert first.returncode == 0, first.stderr
    first_doc = json.loads(first.stdout)["result"]
    assert [entry["attempt_id"] for entry in first_doc["attempts"]] == ["seeded-25"]
    cursor = first_doc["next_cursor"]
    assert isinstance(cursor, str)
    assert cursor
    assert cursor not in ("0", "1")

    second = _run_agentctl(
        ["--contract", "1", "attempts", "list", "--limit", "1", "--before", cursor], env
    )
    assert second.returncode == 0, second.stderr
    second_doc = json.loads(second.stdout)["result"]
    assert [entry["attempt_id"] for entry in second_doc["attempts"]] == ["seeded-24"]

    over = _run_agentctl(["--contract", "1", "attempts", "list", "--limit", "101"], env)
    assert over.returncode == 1
    assert json.loads(over.stdout)["error"]["code"] == "invalid_argument"

    bad = _run_agentctl(["--contract", "1", "attempts", "list", "--before", "not-a-cursor"], env)
    assert bad.returncode == 1
    assert json.loads(bad.stdout)["error"]["code"] == "invalid_argument"


def test_stub_attempt_archives_carry_valid_contract_events(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 109, True)
    snapshot = _status(env)
    current = snapshot["current_attempt"]
    assert isinstance(current, dict)
    assert isinstance(current["attempt_id"], str)
    attempt_id: str = current["attempt_id"]

    events = snapshot["recent_events"]
    assert isinstance(events, list)
    assert events
    for entry in events:
        assert documents.validate_contract_event(entry) == []

    shown = _run_agentctl(["--contract", "1", "attempts", "show", attempt_id], env)
    assert shown.returncode == 0, shown.stderr
    manifest = json.loads(shown.stdout)["result"]["manifest"]
    events_entries = [entry for entry in manifest if entry["path"] == "events.jsonl"]
    assert events_entries
    assert all(entry["kind"] == "events" for entry in events_entries)

    completed = _run_agentctl_raw(["--contract", "1", "attempts", "export", attempt_id], env)
    assert completed.returncode == 0, completed.stderr
    with tarfile.open(fileobj=io.BytesIO(completed.stdout), mode="r:") as archive:
        assert archive.getnames()[0] == "manifest.json"
        member = archive.extractfile("events.jsonl")
        assert member is not None
        payload = member.read()
    lines = [line for line in payload.decode("utf-8").splitlines() if line.strip()]
    assert lines
    for line in lines:
        assert documents.validate_contract_event(json.loads(line)) == []


def test_stub_crash_between_commit_and_reply_replays(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _patch_state(env, "doc['crash_armed'] = {'point': 'between-commit-and-reply'}")

    crashed = _stop("example-owner/example-repo", "req-armed-1", env)
    assert crashed.returncode == 6
    assert json.loads(crashed.stdout)["error"]["code"] == "agent_unreachable"

    _patch_state(env, "doc['engine_alive'] = True")
    replayed = _stop("example-owner/example-repo", "req-armed-1", env)
    assert replayed.returncode == 0
    assert json.loads(replayed.stdout)["result"]["replayed"] is True


def _harness_env(tmp_path: Path, container: str = "stub-test-container") -> dict[str, str]:
    env = dict(os.environ)
    state_file = tmp_path / "harness-state.json"
    state_file.write_text(json.dumps({"container": container, "volume": "stub-test-data"}))
    env["STUB_HARNESS_STATE"] = str(state_file)
    env["DOCKER"] = "nonexistent-docker-binary-for-tests"
    return env


def _stub_stack(tmp_path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """Wire the real agentctl and the real harness to one local volume.

    A fake ``docker`` routes the harness ``exec`` snippets at the local engine
    state file (no daemon, no container), while agentctl serves the same
    volume through ``CONTRACT_STATE_DIR``. Returns ``(agentctl_env,
    harness_env)``.
    """
    agentctl_env = _durable_env(tmp_path)
    volume = tmp_path / "volume"
    fake_docker = tmp_path / "docker"
    fake_docker.write_text(
        "#!/usr/bin/env python3\n"
        "import os\n"
        "import sys\n"
        "if len(sys.argv) > 1 and sys.argv[1] == 'inspect':\n"
        "    print('sha256:fake-image')\n"
        "if len(sys.argv) < 2 or sys.argv[1] != 'exec':\n"
        "    sys.exit(0)\n"
        "state = os.environ['FAKE_ENGINE_STATE']\n"
        "archives = os.environ['FAKE_ENGINE_ARCHIVES']\n"
        "config = os.environ['FAKE_ENGINE_CONFIG']\n"
        "script = sys.stdin.read()\n"
        "script = script.replace('/data/archives', archives)\n"
        "script = script.replace('/data/agent-operator-contract.config.json', config)\n"
        "script = script.replace('/data/agent-operator-contract.json', state)\n"
        "exec(compile(script, '<engine>', 'exec'), {})\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    harness_state = tmp_path / "harness-state.json"
    harness_state.write_text(
        json.dumps({"container": "stub-test", "volume": "stub-test-data"}),
        encoding="utf-8",
    )
    harness_env = dict(os.environ)
    harness_env["DOCKER"] = str(fake_docker)
    harness_env["STUB_HARNESS_STATE"] = str(harness_state)
    harness_env["FAKE_ENGINE_STATE"] = str(volume / "agent-operator-contract.json")
    harness_env["FAKE_ENGINE_ARCHIVES"] = str(volume / "archives")
    harness_env["FAKE_ENGINE_CONFIG"] = str(volume / "agent-operator-contract.config.json")
    return agentctl_env, harness_env


def test_harness_setup_honors_startup_hold_and_stores_the_configuration(tmp_path: Path) -> None:
    agentctl_env, harness_env = _stub_stack(tmp_path)
    Path(harness_env["STUB_HARNESS_STATE"]).write_text("{}", encoding="utf-8")

    _harness_verb(
        harness_env,
        "setup",
        {
            "repository": "acme/widgets",
            "capabilities": ["stop-after"],
            "config": {"native.startup_hold": True},
        },
    )

    instance = _status(agentctl_env)["instance"]
    assert isinstance(instance, dict)
    assert instance["state"] == "starting"
    offline_env = dict(agentctl_env)
    offline_env.pop("CONTRACT_CAPABILITIES", None)
    offline_env.pop("CONTRACT_REPOSITORY", None)
    identity = json.loads(
        _run_agentctl(["--contract", "1", "--offline", "identity"], offline_env).stdout
    )["result"]
    assert identity["repository"] == "acme/widgets"
    assert identity["capabilities"] == ["stop-after"]


def _harness_verb(harness_env: dict[str, str], verb: str, params: dict[str, Any]) -> dict[str, Any]:
    completed = _run_harness([verb, json.dumps({"verb": verb, "params": params})], harness_env)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["ok"] is True, completed.stdout
    assert isinstance(doc["result"], dict)
    return doc["result"]


def _export_stream(argv: list[str], env: dict[str, str]) -> tuple[int, bytes, bytes]:
    completed = _run_agentctl_raw(argv, env)
    return completed.returncode, completed.stdout, completed.stderr


def _read_export_tar(data: bytes) -> tuple[dict[str, Any], dict[str, bytes], list[str]]:
    members: dict[str, bytes] = {}
    order: list[str] = []
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        for member in archive:
            extracted = archive.extractfile(member)
            order.append(member.name)
            members[member.name] = extracted.read() if extracted is not None else b""
    assert order
    assert order[0] == "manifest.json"
    manifest = json.loads(members["manifest.json"])
    assert isinstance(manifest, dict)
    return manifest, members, order


def _mismatches(manifest: dict[str, Any], members: dict[str, bytes]) -> list[str]:
    problems: list[str] = []
    entries = manifest["files"]
    assert isinstance(entries, list)
    for entry in entries:
        assert isinstance(entry, dict)
        content = members.get(str(entry["path"]))
        assert content is not None, f"tar lacks {entry['path']!r}"
        if len(content) != entry["size"] or hashlib.sha256(content).hexdigest() != entry["sha256"]:
            problems.append(str(entry["path"]))
    return problems


def test_harness_verbs_without_a_container_answer_failed(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "missing-state.json")
    for verb in (
        "set-issue",
        "hold",
        "hold-lock",
        "release",
        "finish-attempt",
        "crash",
        "terminate",
        "stop-container",
        "start-container",
        "halt",
        "grow-archive",
        "defer-publication",
    ):
        completed = _run_harness([verb, json.dumps({"verb": verb, "params": {}})], env)
        assert completed.returncode == 1, verb
        assert json.loads(completed.stdout)["error"]["code"] == "failed"


def test_harness_hold_lock_validates_duration(tmp_path: Path) -> None:
    env = _harness_env(tmp_path)
    completed = _run_harness(
        ["hold-lock", json.dumps({"verb": "hold-lock", "params": {"duration_ms": 0}})],
        env,
    )

    assert completed.returncode == 2
    assert json.loads(completed.stdout)["error"]["code"] == "usage"


def test_harness_set_issue_validates_params(tmp_path: Path) -> None:
    env = _harness_env(tmp_path)
    completed = _run_harness(
        ["set-issue", json.dumps({"verb": "set-issue", "params": {"issue": 0, "eligible": True}})],
        env,
    )

    assert completed.returncode == 2
    assert json.loads(completed.stdout)["error"]["code"] == "usage"


def test_harness_finish_unknown_outcome_is_unsupported(tmp_path: Path) -> None:
    env = _harness_env(tmp_path)
    completed = _run_harness(
        [
            "finish-attempt",
            json.dumps({"verb": "finish-attempt", "params": {"native_outcome": "bogus"}}),
        ],
        env,
    )

    assert completed.returncode == 3
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["error"]["code"] == "unsupported"
    assert doc["error"]["details"] == {"what": "native-outcome", "name": "bogus"}


def test_harness_setup_unknown_capability_is_unsupported(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")
    env["DOCKER"] = "nonexistent-docker-binary-for-tests"
    completed = _run_harness(
        [
            "setup",
            json.dumps(
                {
                    "verb": "setup",
                    "params": {
                        "repository": "example-owner/example-repo",
                        "capabilities": ["time-travel"],
                    },
                }
            ),
        ],
        env,
    )

    assert completed.returncode == 3
    doc = json.loads(completed.stdout)
    assert doc["error"]["details"] == {"what": "capability", "name": "time-travel"}


def _run_agentctl_raw(argv: list[str], env: dict[str, str]) -> subprocess.CompletedProcess[bytes]:
    """Run ``agentctl`` capturing raw bytes (``attempts export`` streams a tar)."""
    return subprocess.run(
        [sys.executable, str(AGENTCTL), *argv],
        capture_output=True,
        timeout=60,
        env=env,
    )


def _agentctl_module(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Load the stub ``agentctl`` as a module so tests can drive its bounds."""
    import runpy

    monkeypatch.syspath_prepend(str(PACKAGE_SRC))
    return runpy.run_path(str(AGENTCTL), run_name="stub_agentctl_bounds")


def _sized_event(index: int, size: int) -> dict[str, Any]:
    return {
        "at": f"2026-01-01T00:{index // 60:02d}:{index % 60:02d}Z",
        "level": "info",
        "event": "note",
        "text": f"event-{index}-" + "x" * size,
    }


def _sized_command(sequence: int, size: int) -> dict[str, Any]:
    return {
        "request_id": f"req-bound-{sequence:06d}",
        "sequence": sequence,
        "kind": "stop",
        "detail": "y" * size,
    }


def test_stub_apply_bounds_drops_oldest_events_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import copy

    namespace = _agentctl_module(monkeypatch)
    events = [_sized_event(index, 6000) for index in range(50)]
    commands = [_sized_command(1, 100)]
    figures = {"load": "small"}
    snapshot: dict[str, Any] = {
        "recent_events": events,
        "recent_commands": commands,
        "current_attempt": {"attempt_id": "stub-1", "figures": figures},
        "truncated": False,
    }
    saved_events = copy.deepcopy(events)
    saved_commands = copy.deepcopy(commands)

    bounded: dict[str, Any] = namespace["_apply_bounds"](snapshot)

    assert namespace["_snapshot_size_bytes"](bounded) <= namespace["SNAPSHOT_MAX_BYTES"]
    assert bounded["truncated"] is True
    assert events == saved_events
    assert commands == saved_commands
    assert bounded["recent_commands"] == commands
    assert bounded["current_attempt"]["figures"] == figures
    remaining = bounded["recent_events"]
    assert len(remaining) < len(events)
    assert remaining == events[len(events) - len(remaining) :]
    assert remaining[-1] == events[-1]


def test_stub_apply_bounds_drops_figures_before_commands(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _agentctl_module(monkeypatch)
    commands = [_sized_command(1, 100), _sized_command(2, 100)]
    snapshot: dict[str, Any] = {
        "recent_events": [_sized_event(0, 100)],
        "recent_commands": commands,
        "current_attempt": {
            "attempt_id": "stub-1",
            "figures": {f"figure-{index}": "y" * 100_000 for index in range(3)},
        },
        "truncated": False,
    }

    bounded: dict[str, Any] = namespace["_apply_bounds"](snapshot)

    assert namespace["_snapshot_size_bytes"](bounded) <= namespace["SNAPSHOT_MAX_BYTES"]
    assert bounded["truncated"] is True
    assert bounded["recent_events"] == []
    assert len(bounded["current_attempt"]["figures"]) < 3
    assert bounded["recent_commands"] == commands


def test_stub_apply_bounds_drops_oldest_commands_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = _agentctl_module(monkeypatch)
    commands = [_sized_command(sequence, 60_000) for sequence in range(1, 6)]
    snapshot: dict[str, Any] = {
        "recent_events": [_sized_event(0, 100)],
        "recent_commands": commands,
        "current_attempt": {"attempt_id": "stub-1", "figures": {"load": "small"}},
        "truncated": False,
    }

    bounded: dict[str, Any] = namespace["_apply_bounds"](snapshot)

    assert namespace["_snapshot_size_bytes"](bounded) <= namespace["SNAPSHOT_MAX_BYTES"]
    assert bounded["truncated"] is True
    assert bounded["recent_events"] == []
    assert bounded["current_attempt"]["figures"] == {}
    remaining = bounded["recent_commands"]
    assert 1 <= len(remaining) < len(commands)
    assert remaining == commands[len(commands) - len(remaining) :]
    assert [record["sequence"] for record in remaining] == sorted(
        record["sequence"] for record in remaining
    )


def test_stub_recent_commands_capped_at_twenty(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    for index in range(11):
        assert _stop("example-owner/example-repo", f"req-cap-{index:06d}-stop", env).returncode == 0
        reopened = _run_agentctl(
            [
                "--contract",
                "1",
                "resume",
                "--request-id",
                f"req-cap-{index:06d}-resume",
                "--expect-repo",
                "example-owner/example-repo",
            ],
            env,
        )
        assert reopened.returncode == 0

    snapshot = _status(env)
    recent = snapshot["recent_commands"]
    assert isinstance(recent, list)
    assert len(recent) == 20
    sequences = [record["sequence"] for record in recent if isinstance(record, dict)]
    assert sequences == list(range(3, 23))


def test_stub_capabilities_are_sorted(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    env["CONTRACT_CAPABILITIES"] = "stop-after,next-issue"

    identity = _run_agentctl(["--contract", "1", "identity"], env)

    assert identity.returncode == 0
    assert json.loads(identity.stdout)["result"]["capabilities"] == [
        "next-issue",
        "stop-after",
    ]

    snapshot = _status(env)
    identity_doc = snapshot["identity"]
    assert isinstance(identity_doc, dict)
    assert identity_doc["capabilities"] == ["next-issue", "stop-after"]


def test_stub_status_under_held_lock_serves_prepared_state(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    env = _durable_env(tmp_path)
    baseline = _status(env)
    baseline_instance = baseline["instance"]
    baseline_intake = baseline["intake"]
    assert isinstance(baseline_instance, dict)
    assert isinstance(baseline_intake, dict)

    lock_path = tmp_path / "volume" / "agent-operator-contract.lock"
    with open(lock_path, "a", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            started = time.monotonic()
            answered = _run_agentctl(["--contract", "1", "status"], env)
            elapsed = time.monotonic() - started
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    assert answered.returncode == 0, answered.stderr
    doc = json.loads(answered.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_status(doc["result"]) == []
    assert elapsed < 3.0
    during = doc["result"]
    assert isinstance(during, dict)
    assert isinstance(during["instance"], dict)
    assert isinstance(during["intake"], dict)
    assert during["instance"]["observed_at"] <= baseline_instance["observed_at"]
    assert during["intake"]["observed_at"] <= baseline_intake["observed_at"]


def test_stub_mutation_waits_for_the_engine_lock(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    env = _durable_env(tmp_path)
    lock_path = tmp_path / "volume" / "agent-operator-contract.lock"
    lock_path.write_text("", encoding="utf-8")
    outcome: dict[str, Any] = {}

    def _commit() -> None:
        started = time.monotonic()
        completed = _stop("example-owner/example-repo", "req-lock-wait-1", env)
        outcome["elapsed"] = time.monotonic() - started
        outcome["returncode"] = completed.returncode
        outcome["stdout"] = completed.stdout

    with open(lock_path, encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        worker = threading.Thread(target=_commit)
        worker.start()
        time.sleep(1.5)
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    worker.join(timeout=60)

    assert outcome["elapsed"] >= 1.0
    assert outcome["returncode"] == 0
    assert json.loads(outcome["stdout"])["result"]["command"]["request_id"] == "req-lock-wait-1"


def test_stub_attempts_export_streams_manifest_first(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 201, True)
    snapshot = _status(env)
    current = snapshot["current_attempt"]
    assert isinstance(current, dict)
    assert isinstance(current["attempt_id"], str)
    attempt_id: str = current["attempt_id"]

    completed = _run_agentctl_raw(["--contract", "1", "attempts", "export", attempt_id], env)

    assert completed.returncode == 0, completed.stderr
    with tarfile.open(fileobj=io.BytesIO(completed.stdout), mode="r:") as archive:
        names = archive.getnames()
        assert names
        assert names[0] == "manifest.json"
        manifest_file = archive.extractfile("manifest.json")
        assert manifest_file is not None
        manifest = json.loads(manifest_file.read())
        assert manifest["attempt"]["attempt_id"] == attempt_id
        for entry in manifest["files"]:
            member = archive.extractfile(entry["path"])
            assert member is not None
            data = member.read()
            assert len(data) == entry["size"]
            assert hashlib.sha256(data).hexdigest() == entry["sha256"]


def test_stub_attempts_export_unknown_attempt_is_not_found(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)

    completed = _run_agentctl(["--contract", "1", "attempts", "export", "no-such-attempt"], env)

    assert completed.returncode == 5
    assert json.loads(completed.stdout)["error"]["code"] == "not_found"


def test_stub_attempts_export_unknown_path_is_not_found(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)
    _set_issue(env, 202, True)
    snapshot = _status(env)
    current = snapshot["current_attempt"]
    assert isinstance(current, dict)
    assert isinstance(current["attempt_id"], str)

    completed = _run_agentctl(
        ["--contract", "1", "attempts", "export", current["attempt_id"], "--path", "nope.bin"],
        env,
    )

    assert completed.returncode == 5
    assert json.loads(completed.stdout)["error"]["code"] == "not_found"


def _stub_claim(agentctl_env: dict[str, str], harness_env: dict[str, str], issue: int) -> str:
    """Open a claim through the harness and return its attempt id."""
    _harness_verb(harness_env, "set-issue", {"issue": issue, "eligible": True})
    snapshot = _status(agentctl_env)
    current = snapshot["current_attempt"]
    assert isinstance(current, dict)
    attempt_id = current["attempt_id"]
    assert isinstance(attempt_id, str)
    return attempt_id


def _show_attempt(agentctl_env: dict[str, str], attempt_id: str) -> dict[str, Any]:
    shown = _run_agentctl(["--contract", "1", "attempts", "show", attempt_id], agentctl_env)
    assert shown.returncode == 0, shown.stdout + shown.stderr
    doc = json.loads(shown.stdout)
    assert documents.validate_envelope(doc) == []
    result = doc["result"]
    assert documents.validate_attempts_show(result) == []
    assert isinstance(result, dict)
    return result


def test_stub_sealed_after_outcome_freezes_the_manifest(tmp_path: Path) -> None:
    """An outcome recorded mid-finalization seals only after the release."""
    agentctl_env, harness_env = _stub_stack(tmp_path)
    attempt_id = _stub_claim(agentctl_env, harness_env, 301)

    _harness_verb(harness_env, "hold", {"point": "after-outcome", "scope": "active"})
    _harness_verb(harness_env, "finish-attempt", {"native_outcome": "complete"})

    held = _show_attempt(agentctl_env, attempt_id)
    assert held["attempt"]["sealed"] is False
    assert isinstance(held["attempt"]["outcome"], dict)

    code, data, err = _export_stream(
        ["--contract", "1", "attempts", "export", attempt_id], agentctl_env
    )
    assert code == 0, err
    manifest, members, _order = _read_export_tar(data)
    assert documents.validate_export_manifest(manifest) == []
    assert _mismatches(manifest, members) == []

    code, narrowed, err = _export_stream(
        ["--contract", "1", "attempts", "export", attempt_id, "--path", "transcript.jsonl"],
        agentctl_env,
    )
    assert code == 0, err
    narrowed_manifest, narrowed_members, _order = _read_export_tar(narrowed)
    assert [entry["path"] for entry in narrowed_manifest["files"]] == ["transcript.jsonl"]
    assert _mismatches(narrowed_manifest, narrowed_members) == []

    _harness_verb(harness_env, "release", {})

    snapshot = _status(agentctl_env)
    recent_events = snapshot["recent_events"]
    assert isinstance(recent_events, list)
    sealed_events = [
        event
        for event in recent_events
        if isinstance(event, dict)
        and event.get("event") == "sealed"
        and event.get("attempt_id") == attempt_id
    ]
    assert sealed_events, "no sealed event follows the release"

    first_show = _show_attempt(agentctl_env, attempt_id)
    assert first_show["attempt"]["sealed"] is True
    assert first_show["attempt"]["sealed_at"] is not None
    second_show = _show_attempt(agentctl_env, attempt_id)
    assert second_show["manifest"] == first_show["manifest"]

    first_code, first, first_err = _export_stream(
        ["--contract", "1", "attempts", "export", attempt_id], agentctl_env
    )
    assert first_code == 0, first_err
    second_code, second, second_err = _export_stream(
        ["--contract", "1", "attempts", "export", attempt_id], agentctl_env
    )
    assert second_code == 0, second_err
    assert first == second, "the sealed export must be byte-identical"
    sealed_manifest, sealed_members, _order = _read_export_tar(first)
    assert documents.validate_export_manifest(sealed_manifest) == []
    assert _mismatches(sealed_manifest, sealed_members) == []
    sealed_lines = sealed_members["events.jsonl"].decode("utf-8").splitlines()
    assert any('"event": "sealed"' in line for line in sealed_lines)

    sealed_grow = _run_harness(
        [
            "grow-archive",
            json.dumps(
                {
                    "verb": "grow-archive",
                    "params": {"attempt_id": attempt_id, "append_bytes": 16},
                }
            ),
        ],
        harness_env,
    )
    assert sealed_grow.returncode == 1
    assert json.loads(sealed_grow.stdout)["error"]["code"] == "failed"


def test_stub_export_torn_read_during_export(tmp_path: Path) -> None:
    """A file grown mid-export tears the same export after its manifest."""
    import threading

    agentctl_env, harness_env = _stub_stack(tmp_path)
    attempt_id = _stub_claim(agentctl_env, harness_env, 302)

    code, data, err = _export_stream(
        ["--contract", "1", "attempts", "export", attempt_id], agentctl_env
    )
    assert code == 0, err
    manifest, members, _order = _read_export_tar(data)
    assert documents.validate_export_manifest(manifest) == []
    assert _mismatches(manifest, members) == []

    held = _harness_verb(harness_env, "hold", {"point": "during-export", "scope": "active"})
    assert held["point"] == "during-export"

    proc = subprocess.Popen(
        [sys.executable, str(AGENTCTL), "--contract", "1", "attempts", "export", attempt_id],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=agentctl_env,
    )
    assert proc.stderr is not None
    ready: list[bytes] = []

    def _read_ready() -> None:
        try:
            assert proc.stderr is not None
            ready.append(proc.stderr.readline())
        except (OSError, ValueError):
            ready.append(b"")

    reader = threading.Thread(target=_read_ready, daemon=True)
    reader.start()
    reader.join(timeout=10.0)
    assert ready
    assert b"export-manifest-ready" in ready[0]

    grown = _harness_verb(
        harness_env, "grow-archive", {"attempt_id": attempt_id, "append_bytes": 64}
    )
    assert grown["path"] == "transcript.jsonl"

    _harness_verb(harness_env, "release", {})
    try:
        data, _ = proc.communicate(timeout=60)
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        raise AssertionError("held export did not finish after release") from exc
    assert proc.returncode == 0, data[:200]
    torn_manifest, torn_members, _order = _read_export_tar(data)
    assert documents.validate_export_manifest(torn_manifest) == []
    assert "transcript.jsonl" in _mismatches(torn_manifest, torn_members)


def test_harness_hold_lock_holds_the_engine_lock(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    lock_file = tmp_path / "engine.lock"
    lock_file.write_text("", encoding="utf-8")
    fake_docker = tmp_path / "docker"
    fake_docker.write_text(
        "#!/usr/bin/env python3\n"
        "import os\n"
        "import sys\n"
        "if len(sys.argv) < 2 or sys.argv[1] != 'exec':\n"
        "    sys.exit(0)\n"
        "target = os.environ['FAKE_LOCK_PATH']\n"
        "script = sys.stdin.read().replace('/data/agent-operator-contract.lock', target)\n"
        "exec(compile(script, '<engine>', 'exec'), {})\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"container": "stub-1", "volume": "stub-1-data"}))
    env = dict(os.environ)
    env["DOCKER"] = str(fake_docker)
    env["STUB_HARNESS_STATE"] = str(state)
    env["FAKE_LOCK_PATH"] = str(lock_file)
    replies: list[subprocess.CompletedProcess[str]] = []

    def _hold() -> None:
        replies.append(
            _run_harness(
                [
                    "hold-lock",
                    json.dumps({"verb": "hold-lock", "params": {"duration_ms": 2000}}),
                ],
                env,
            )
        )

    holder = threading.Thread(target=_hold)
    started = time.monotonic()
    holder.start()
    deadline = time.monotonic() + 30.0
    saw_locked = False
    while time.monotonic() < deadline:
        with open(lock_file, encoding="utf-8") as probe:
            try:
                fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                saw_locked = True
                break
            fcntl.flock(probe.fileno(), fcntl.LOCK_UN)
        if replies:
            break
        time.sleep(0.05)
    holder.join(timeout=60)
    elapsed = time.monotonic() - started

    assert saw_locked, "hold-lock never held the engine lock"
    assert elapsed >= 1.5
    assert len(replies) == 1
    assert replies[0].returncode == 0, replies[0].stdout
    doc = json.loads(replies[0].stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["result"]["held_ms"] >= 2000


FULL_OPERATOR_CAPABILITIES = (
    "next-issue,stop-after,operator-handoff,recovery-retry,recovery-release,errors-reset"
)


def _full_env(tmp_path: Path) -> dict[str, str]:
    """A durable stub env advertising every optional mutation capability."""
    env = _durable_env(tmp_path)
    env["CONTRACT_CAPABILITIES"] = FULL_OPERATOR_CAPABILITIES
    return env


def _handoff(request_id: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(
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
        env,
    )


def _recovery_retry(
    attempt_id: str, request_id: str, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(
        [
            "--contract",
            "1",
            "recovery",
            "retry",
            attempt_id,
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )


def _recovery_release(
    attempt_id: str, saved_at: str, request_id: str, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(
        [
            "--contract",
            "1",
            "recovery",
            "release",
            attempt_id,
            "--saved-at",
            saved_at,
            "--request-id",
            request_id,
            "--expect-repo",
            "example-owner/example-repo",
        ],
        env,
    )


def _errors_reset(request_id: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return _run_agentctl(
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
        env,
    )


def test_stub_handoff_completes_and_seals_the_active_attempt(tmp_path: Path) -> None:
    env = _full_env(tmp_path)
    _set_issue(env, 301, True)
    claimed = _status(env)
    assert isinstance(claimed["current_attempt"], dict)
    attempt_id = claimed["current_attempt"]["attempt_id"]
    _set_issue(env, 301, False)

    completed = _handoff("req-000000000101", env)

    assert completed.returncode == 0
    doc = json.loads(completed.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_mutation_result(doc["result"]) == []
    record = doc["result"]["command"]
    assert record["kind"] == "handoff"
    assert record["acknowledgement"] == "completed"
    assert doc["result"]["replayed"] is False

    snapshot = _status(env)
    assert snapshot["current_attempt"] is None
    finished = snapshot["last_finished"]
    assert isinstance(finished, dict)
    assert finished["attempt_id"] == attempt_id
    assert finished["sealed"] is True


def test_stub_handoff_without_an_active_attempt_is_rejected(tmp_path: Path) -> None:
    env = _full_env(tmp_path)

    refused = _handoff("req-000000000102", env)

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000102", env).returncode == 5


def test_stub_handoff_identical_resend_replays(tmp_path: Path) -> None:
    env = _full_env(tmp_path)
    _set_issue(env, 302, True)
    assert isinstance(_status(env)["current_attempt"], dict)

    first = _handoff("req-000000000103", env)
    second = _handoff("req-000000000103", env)

    assert first.returncode == 0
    assert second.returncode == 0
    replayed = json.loads(second.stdout)
    assert replayed["result"]["replayed"] is True
    assert replayed["result"]["command"] == json.loads(first.stdout)["result"]["command"]


def test_stub_handoff_during_finalization_crash_retains_partial_work(tmp_path: Path) -> None:
    env = _full_env(tmp_path)
    _set_issue(env, 303, True)
    claimed = _status(env)
    assert isinstance(claimed["current_attempt"], dict)
    attempt_id = claimed["current_attempt"]["attempt_id"]
    _patch_state(env, "doc['crash_armed'] = {'point': 'during-finalization'}")

    crashed = _handoff("req-000000000104", env)

    assert crashed.returncode == 0
    record = json.loads(crashed.stdout)["result"]["command"]
    assert record["acknowledgement"] == "not_fulfilled"

    dead = _run_agentctl(["--contract", "1", "status"], env)
    assert dead.returncode == 6
    assert json.loads(dead.stdout)["error"]["code"] == "agent_unreachable"

    _patch_state(env, "doc['engine_alive'] = True")
    stored = _command("req-000000000104", env)
    assert json.loads(stored.stdout)["result"]["command"]["acknowledgement"] == "not_fulfilled"
    recovering = _status(env)
    assert recovering["instance"]["state"] == "recovering"  # type: ignore[index]
    assert isinstance(recovering["current_attempt"], dict)
    assert recovering["current_attempt"]["attempt_id"] == attempt_id


def test_stub_handoff_unsupported_without_capability(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)

    completed = _handoff("req-000000000105", env)

    assert completed.returncode == 3
    assert json.loads(completed.stdout)["error"]["code"] == "unsupported"


def test_stub_recovery_retry_of_a_finalized_attempt_is_a_no_op(tmp_path: Path) -> None:
    env = _full_env(tmp_path)
    _set_issue(env, 305, True)
    assert isinstance(_status(env)["current_attempt"], dict)
    assert _handoff("req-000000000107", env).returncode == 0
    finished_id: str = _status(env)["last_finished"]["attempt_id"]  # type: ignore[index]

    completed = _recovery_retry(finished_id, "req-000000000108", env)

    assert completed.returncode == 0
    assert json.loads(completed.stdout)["result"]["command"]["acknowledgement"] == "completed"
    snapshot = _status(env)
    assert snapshot["last_finished"]["attempt_id"] == finished_id  # type: ignore[index]
    assert snapshot["last_finished"]["outcome"]["native"] == "handoff"  # type: ignore[index]


def test_stub_recovery_retry_unknown_attempt_is_not_found(tmp_path: Path) -> None:
    env = _full_env(tmp_path)

    missing = _recovery_retry("no-such-attempt", "req-000000000109", env)

    assert missing.returncode == 5
    assert json.loads(missing.stdout)["error"]["code"] == "not_found"
    assert _command("req-000000000109", env).returncode == 5


def test_stub_recovery_retry_unsupported_without_capability(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)

    completed = _recovery_retry("stub-1", "req-000000000110", env)

    assert completed.returncode == 3
    assert json.loads(completed.stdout)["error"]["code"] == "unsupported"


def test_stub_recovery_release_unknown_attempt_is_not_found(tmp_path: Path) -> None:
    env = _full_env(tmp_path)

    missing = _recovery_release("no-such-attempt", "shelf-999", "req-000000000114", env)

    assert missing.returncode == 5
    assert json.loads(missing.stdout)["error"]["code"] == "not_found"


def test_stub_recovery_release_unsupported_without_capability(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)

    completed = _recovery_release("stub-1", "shelf-1", "req-000000000115", env)

    assert completed.returncode == 3
    assert json.loads(completed.stdout)["error"]["code"] == "unsupported"


def _retain_an_attempt(
    tmp_path: Path, issue: int, native_outcome: str = "complete"
) -> tuple[dict[str, str], dict[str, str], str]:
    """Open a claim and fail its finalization: it becomes a Retained Attempt."""
    agentctl_env, harness_env = _stub_stack(tmp_path)
    agentctl_env["CONTRACT_CAPABILITIES"] = FULL_OPERATOR_CAPABILITIES
    attempt_id = _stub_claim(agentctl_env, harness_env, issue)
    _harness_verb(harness_env, "set-issue", {"issue": issue, "eligible": False})
    assert _harness_verb(harness_env, "fail-finalization", {}) == {"armed": True}
    _harness_verb(harness_env, "finish-attempt", {"native_outcome": native_outcome})
    return agentctl_env, harness_env, attempt_id


def test_stub_fail_finalization_leaves_a_retained_attempt(tmp_path: Path) -> None:
    agentctl_env, harness_env, attempt_id = _retain_an_attempt(tmp_path, 308)

    snapshot = _status(agentctl_env)
    assert documents.validate_status(snapshot) == []
    assert snapshot["instance"]["state"] == "recovering"  # type: ignore[index]
    assert snapshot["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]
    assert snapshot["last_finished"] is None
    shown = _show_attempt(agentctl_env, attempt_id)["attempt"]
    assert shown["attention_required"] is True
    assert shown["sealed"] is False
    # The one-shot is spent: the next Attempt finalizes normally.
    _harness_verb(harness_env, "set-issue", {"issue": 309, "eligible": True})
    assert _status(agentctl_env)["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]


def test_stub_harness_release_does_not_clear_a_retained_attempt(tmp_path: Path) -> None:
    agentctl_env, harness_env, attempt_id = _retain_an_attempt(tmp_path, 310)

    released = _harness_verb(harness_env, "release", {})

    assert released == {"released": False}
    snapshot = _status(agentctl_env)
    assert snapshot["instance"]["state"] == "recovering"  # type: ignore[index]
    assert snapshot["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]


def test_stub_handoff_cannot_finalize_a_retained_attempt(tmp_path: Path) -> None:
    agentctl_env, _, attempt_id = _retain_an_attempt(tmp_path, 316)

    refused = _handoff("req-000000000125", agentctl_env)

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000125", agentctl_env).returncode == 5
    assert _status(agentctl_env)["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]


def test_stub_fail_finalization_applies_to_handoff_and_is_one_shot(tmp_path: Path) -> None:
    agentctl_env, harness_env = _stub_stack(tmp_path)
    agentctl_env["CONTRACT_CAPABILITIES"] = FULL_OPERATOR_CAPABILITIES
    attempt_id = _stub_claim(agentctl_env, harness_env, 317)
    _harness_verb(harness_env, "set-issue", {"issue": 317, "eligible": False})
    _harness_verb(harness_env, "fail-finalization", {})

    interrupted = _handoff("req-000000000126", agentctl_env)

    assert interrupted.returncode == 0
    assert json.loads(interrupted.stdout)["result"]["command"]["acknowledgement"] == "not_fulfilled"
    snapshot = _status(agentctl_env)
    assert snapshot["instance"]["state"] == "recovering"  # type: ignore[index]
    assert snapshot["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]
    assert snapshot["last_finished"] is None
    assert _recovery_retry(attempt_id, "req-000000000127", agentctl_env).returncode == 0
    assert _status(agentctl_env)["last_finished"]["outcome"]["native"] == "handoff"  # type: ignore[index]
    next_id = _stub_claim(agentctl_env, harness_env, 318)
    _harness_verb(harness_env, "set-issue", {"issue": 318, "eligible": False})
    _harness_verb(harness_env, "finish-attempt", {"native_outcome": "complete"})
    assert _status(agentctl_env)["last_finished"]["attempt_id"] == next_id  # type: ignore[index]


def test_stub_fail_finalization_applies_after_an_outcome_hold(tmp_path: Path) -> None:
    agentctl_env, harness_env = _stub_stack(tmp_path)
    attempt_id = _stub_claim(agentctl_env, harness_env, 319)
    _harness_verb(harness_env, "set-issue", {"issue": 319, "eligible": False})
    _harness_verb(harness_env, "hold", {"point": "after-outcome"})
    _harness_verb(harness_env, "fail-finalization", {})
    _harness_verb(harness_env, "finish-attempt", {"native_outcome": "complete"})

    _harness_verb(harness_env, "release", {})

    snapshot = _status(agentctl_env)
    assert snapshot["instance"]["state"] == "recovering"  # type: ignore[index]
    assert snapshot["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]
    assert snapshot["last_finished"] is None
    summary = _show_attempt(agentctl_env, attempt_id)["attempt"]
    assert summary["attention_required"] is True
    assert summary["sealed"] is False


@pytest.mark.parametrize("verb", ["terminate", "stop-container"])
def test_stub_stopping_an_active_attempt_requires_recovery(tmp_path: Path, verb: str) -> None:
    agentctl_env, harness_env = _stub_stack(tmp_path)
    attempt_id = _stub_claim(agentctl_env, harness_env, 320)
    stopped = _stop("example-owner/example-repo", "req-000000000130", agentctl_env)
    assert json.loads(stopped.stdout)["result"]["command"]["acknowledgement"] == "accepted"

    _harness_verb(harness_env, verb, {})
    _harness_verb(harness_env, "start-container", {})
    assert _status(agentctl_env)["instance"]["state"] == "starting"  # type: ignore[index]
    _harness_verb(harness_env, "release", {})
    recovering = _status(agentctl_env)
    assert recovering["instance"]["state"] == "recovering"  # type: ignore[index]
    assert recovering["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]

    _harness_verb(harness_env, "release", {})
    recovered = _status(agentctl_env)
    assert recovered["current_attempt"] is None
    assert recovered["intake"]["state"] == "closed"  # type: ignore[index]
    summary = _show_attempt(agentctl_env, attempt_id)["attempt"]
    assert summary["lifecycle_state"] == "finished"
    assert summary["outcome"]["native"] == "infrastructure_error"
    assert summary["finished_at"] is not None
    command = json.loads(_command("req-000000000130", agentctl_env).stdout)["result"]["command"]
    assert command["acknowledgement"] == "completed"


def test_stub_retained_attempt_survives_a_restart_and_blocks_claims(tmp_path: Path) -> None:
    agentctl_env, harness_env, attempt_id = _retain_an_attempt(tmp_path, 311)
    _harness_verb(harness_env, "set-issue", {"issue": 312, "eligible": True})

    _patch_state(agentctl_env, "doc['startup_hold'] = False")
    snapshot = _status(agentctl_env)

    assert snapshot["instance"]["state"] == "recovering"  # type: ignore[index]
    assert snapshot["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]


def test_stub_recovery_release_finalizes_a_retained_attempt_as_released(tmp_path: Path) -> None:
    agentctl_env, _, attempt_id = _retain_an_attempt(tmp_path, 313)

    completed = _recovery_release(attempt_id, "shelf-313", "req-000000000120", agentctl_env)

    assert completed.returncode == 0, completed.stdout
    record = json.loads(completed.stdout)["result"]["command"]
    assert record["kind"] == "recovery_release"
    assert record["acknowledgement"] == "completed"
    assert record["arguments"] == {"attempt_id": attempt_id, "saved_at": "shelf-313"}
    snapshot = _status(agentctl_env)
    assert snapshot["current_attempt"] is None
    assert snapshot["instance"]["state"] == "idle"  # type: ignore[index]
    finished = snapshot["last_finished"]
    assert isinstance(finished, dict)
    assert finished["attempt_id"] == attempt_id
    assert finished["lifecycle_state"] == "released"
    assert finished["sealed"] is True
    assert finished["outcome"]["native"] == "complete"
    again = _recovery_release(attempt_id, "shelf-313", "req-000000000121", agentctl_env)
    assert again.returncode == 1
    assert json.loads(again.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000121", agentctl_env).returncode == 5


def test_stub_recovery_retry_finalizes_a_retained_attempt_and_is_then_a_no_op(
    tmp_path: Path,
) -> None:
    agentctl_env, _, attempt_id = _retain_an_attempt(tmp_path, 314)

    completed = _recovery_retry(attempt_id, "req-000000000122", agentctl_env)

    assert completed.returncode == 0, completed.stdout
    record = json.loads(completed.stdout)["result"]["command"]
    assert record["kind"] == "recovery_retry"
    assert record["acknowledgement"] == "completed"
    snapshot = _status(agentctl_env)
    assert snapshot["current_attempt"] is None
    finished = snapshot["last_finished"]
    assert isinstance(finished, dict)
    assert finished["attempt_id"] == attempt_id
    assert finished["lifecycle_state"] == "finished"
    assert finished["sealed"] is True
    assert finished["outcome"]["native"] == "complete"
    again = _recovery_retry(attempt_id, "req-000000000123", agentctl_env)
    assert again.returncode == 0
    assert json.loads(again.stdout)["result"]["command"]["acknowledgement"] == "completed"
    assert _status(agentctl_env)["last_finished"] == finished


@pytest.mark.parametrize("operation", ["retry", "release"])
def test_stub_recovery_of_an_active_attempt_is_rejected_and_stores_nothing(
    tmp_path: Path, operation: str
) -> None:
    env = _full_env(tmp_path)
    _set_issue(env, 315, True)
    claimed = _status(env)
    assert isinstance(claimed["current_attempt"], dict)
    attempt_id: str = claimed["current_attempt"]["attempt_id"]
    _set_issue(env, 315, False)

    if operation == "retry":
        refused = _recovery_retry(attempt_id, "req-000000000124", env)
    else:
        refused = _recovery_release(attempt_id, "shelf-315", "req-000000000124", env)

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000124", env).returncode == 5
    assert _status(env)["current_attempt"]["attempt_id"] == attempt_id  # type: ignore[index]


def test_stub_recovery_release_of_a_finalized_attempt_is_rejected(tmp_path: Path) -> None:
    env = _full_env(tmp_path)
    _set_issue(env, 307, True)
    assert isinstance(_status(env)["current_attempt"], dict)
    assert _handoff("req-000000000112", env).returncode == 0
    finished = _status(env)["last_finished"]
    assert isinstance(finished, dict)

    refused = _recovery_release(finished["attempt_id"], "shelf-307", "req-000000000113", env)

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000113", env).returncode == 5
    assert _status(env)["last_finished"] == finished


def test_stub_errors_reset_rejects_when_guard_is_clear(tmp_path: Path) -> None:
    env = _full_env(tmp_path)

    refused = _errors_reset("req-000000000116", env)

    assert refused.returncode == 1
    assert json.loads(refused.stdout)["error"]["code"] == "rejected"
    assert _command("req-000000000116", env).returncode == 5


def test_stub_errors_reset_completes_and_rejects_again(tmp_path: Path) -> None:
    env = _full_env(tmp_path)
    _patch_state(env, "doc['error_guard'] = True")

    completed = _errors_reset("req-000000000117", env)

    assert completed.returncode == 0
    record = json.loads(completed.stdout)["result"]["command"]
    assert record["kind"] == "errors_reset"
    assert record["acknowledgement"] == "completed"

    replayed = _errors_reset("req-000000000117", env)
    assert replayed.returncode == 0
    assert json.loads(replayed.stdout)["result"]["replayed"] is True

    again = _errors_reset("req-000000000118", env)
    assert again.returncode == 1
    assert json.loads(again.stdout)["error"]["code"] == "rejected"


def test_stub_errors_reset_unsupported_without_capability(tmp_path: Path) -> None:
    env = _durable_env(tmp_path)

    completed = _errors_reset("req-000000000119", env)

    assert completed.returncode == 3
    assert json.loads(completed.stdout)["error"]["code"] == "unsupported"


@pytest.mark.parametrize(
    "argv",
    [
        ["frobnicate", json.dumps({"verb": "frobnicate", "params": {}})],
        ["release", json.dumps({"verb": "hold", "params": {}})],
        ["release", "not json"],
    ],
)
def test_harness_usage_error_echoes_the_argv_verb(argv: list[str]) -> None:
    """Spec section 15.1: ``verb`` is absent only when argv named no verb."""
    completed = _run_harness(argv)

    assert completed.returncode == 2
    doc = json.loads(completed.stdout)
    assert doc["verb"] == argv[0]
    assert doc["error"]["code"] == "usage"
    assert documents.validate_harness_reply(doc) == []


def _queue_env(tmp_path: Path) -> dict[str, str]:
    env = _durable_env(tmp_path)
    env["CONTRACT_CAPABILITIES"] = "next-issue,queue,stop-after"
    return env


def _queue_list(env: dict[str, str], *extra: str) -> tuple[int, dict[str, Any]]:
    completed = _run_agentctl(["--contract", "1", "queue", "list", *extra], env)
    doc = json.loads(completed.stdout)
    assert completed.stdout.count("\n") == 1
    assert documents.validate_envelope(doc) == []
    if doc["ok"] is True:
        assert documents.validate_queue_list(doc["result"]) == []
        assert all(
            shared.repositories_match(item["repository"], "example-owner/example-repo")
            for item in doc["result"]["items"]
        )
    return completed.returncode, doc


def _numbers(doc: dict[str, Any]) -> list[int]:
    return [item["number"] for item in doc["result"]["items"]]


def test_stub_queue_list_excludes_the_claimed_issue(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    for issue in (9, 3, 5):
        _set_issue(env, issue, True)
    _set_issue(env, 4, False)
    claimed = _status(env)["current_attempt"]
    assert isinstance(claimed, dict)
    assert claimed["issue"]["number"] == 3

    exit_code, doc = _queue_list(env)

    assert exit_code == 0
    assert _numbers(doc) == [5, 9]
    assert doc["result"]["count"] == {"value": 2, "unit": "count", "basis": "measured"}
    assert doc["result"]["complete"] is True
    assert {item["lane"] for item in doc["result"]["items"]} == {"select"}


def test_stub_queue_list_ignores_intake_and_writes_nothing(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    _set_issue(env, 7, True)
    _set_issue(env, 8, True)
    _patch_state(env, "doc['intake'] = 'closed'")
    before = _state_file(env).read_bytes()

    exit_code, doc = _queue_list(env)

    assert exit_code == 0
    assert doc["result"]["count"]["value"] == 2
    assert _state_file(env).read_bytes() == before


def test_stub_queue_list_ignores_a_retained_attempt_but_excludes_its_issue(
    tmp_path: Path,
) -> None:
    env = _queue_env(tmp_path)
    _set_issue(env, 11, True)
    _set_issue(env, 12, True)
    _status(env)
    _patch_state(env, "doc['active_attempt']['retained'] = True\ndoc['recovery_pending'] = True")

    _, doc = _queue_list(env)

    assert _numbers(doc) == [12]


def test_stub_queue_list_puts_the_priority_first(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    for issue in (21, 22, 23):
        _set_issue(env, issue, True)
    _patch_state(
        env,
        "doc['intake'] = 'closed'\ndoc['priority'] = {'request_id': 'req-1', 'issue': 23}",
    )

    _, doc = _queue_list(env)

    assert _numbers(doc) == [23, 21, 22]


def test_stub_queue_list_limit_caps_items_not_count(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    _patch_state(env, "doc['intake'] = 'closed'")
    for issue in range(31, 36):
        _set_issue(env, issue, True)

    _, doc = _queue_list(env, "--limit", "2")

    assert _numbers(doc) == [31, 32]
    assert doc["result"]["count"]["value"] == 5


@pytest.mark.parametrize("limit", ["0", "101"])
def test_stub_queue_list_rejects_a_limit_out_of_range(tmp_path: Path, limit: str) -> None:
    exit_code, doc = _queue_list(_queue_env(tmp_path), "--limit", limit)

    assert exit_code == 1
    assert doc["error"]["code"] == "invalid_argument"


def test_stub_queue_list_is_unsupported_offline_and_without_the_capability(
    tmp_path: Path,
) -> None:
    env = _queue_env(tmp_path)
    offline = _run_agentctl(["--contract", "1", "--offline", "queue", "list"], env)
    assert offline.returncode == 3
    assert json.loads(offline.stdout)["error"]["details"] == {"mode": "offline"}

    env["CONTRACT_CAPABILITIES"] = "stop-after"
    exit_code, doc = _queue_list(env)
    assert exit_code == 3
    assert doc["error"]["details"] == {"capability": "queue"}


def test_stub_queue_list_follows_the_fake_tracker_state(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    _patch_state(env, "doc['intake'] = 'closed'")
    for issue in (41, 42, 43):
        _set_issue(env, issue, True)

    _patch_state(env, "doc['tracker'] = {'state': 'unavailable', 'reason': 'rate_limited'}")
    exit_code, doc = _queue_list(env)
    assert exit_code == 8
    assert doc["error"]["code"] == "unavailable"
    assert doc["error"]["retryable"] is True
    assert doc["error"]["details"] == {"reason": "rate_limited"}

    _patch_state(env, "doc['tracker'] = {'state': 'partial'}")
    exit_code, doc = _queue_list(env)
    assert exit_code == 0
    assert doc["result"]["complete"] is False
    assert _numbers(doc) == [41, 42]
    assert doc["result"]["count"]["value"] == 2

    _patch_state(env, "doc['tracker'] = {'state': 'ok'}")
    _, doc = _queue_list(env)
    assert doc["result"]["complete"] is True
    assert doc["result"]["count"]["value"] == 3


def test_harness_set_tracker_steers_queue_list(tmp_path: Path) -> None:
    agentctl_env, harness_env = _stub_stack(tmp_path)
    agentctl_env["CONTRACT_CAPABILITIES"] = "queue"
    _harness_verb(harness_env, "set-issue", {"issue": 51, "eligible": True})
    _harness_verb(harness_env, "set-issue", {"issue": 52, "eligible": True})
    _status(agentctl_env)

    result = _harness_verb(
        harness_env, "set-tracker", {"state": "unavailable", "reason": "credentials_missing"}
    )
    assert result == {"state": "unavailable"}
    exit_code, doc = _queue_list(agentctl_env)
    assert exit_code == 8
    assert doc["error"]["details"]["reason"] == "credentials_missing"

    assert _harness_verb(harness_env, "set-tracker", {"state": "partial"}) == {"state": "partial"}
    _, doc = _queue_list(agentctl_env)
    assert doc["result"]["complete"] is False

    assert _harness_verb(harness_env, "set-tracker", {"state": "ok"}) == {"state": "ok"}
    _, doc = _queue_list(agentctl_env)
    assert doc["result"]["complete"] is True
    assert _numbers(doc) == [52]


@pytest.mark.parametrize(
    "params",
    [
        {"state": "unavailable"},
        {"state": "ok", "reason": "rate_limited"},
        {"state": "flaky"},
        {"state": "ok", "pages": 1},
    ],
)
def test_harness_set_tracker_validates_params(tmp_path: Path, params: dict[str, Any]) -> None:
    completed = _run_harness(
        ["set-tracker", json.dumps({"verb": "set-tracker", "params": params})],
        _harness_env(tmp_path),
    )

    assert completed.returncode == 2
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["error"]["code"] == "usage"
    assert doc["harness"] == documents.HARNESS_VERSION


PROBE_ARGV = ["--contract", "1", "--probe", "queue", "list"]


def _volume_tree(volume: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(volume)): path.read_bytes() if path.is_file() else b"<dir>"
        for path in sorted(volume.rglob("*"))
    }


def test_stub_probe_serves_the_same_queue_as_online_and_writes_nothing(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    for issue in (61, 62, 63):
        _set_issue(env, issue, True)
    claimed = _status(env)["current_attempt"]
    assert isinstance(claimed, dict)
    _, online = _queue_list(env, "--limit", "1")
    _patch_state(env, "doc['engine_alive'] = False")
    # Prime one probe: checking the engine lock may create the lock file.
    assert _run_agentctl([*PROBE_ARGV, "--", "sleep", "infinity"], env).returncode == 0
    before = _volume_tree(tmp_path / "volume")

    probed = _run_agentctl([*PROBE_ARGV, "--limit", "1", "--", "sleep", "infinity"], env)

    assert probed.returncode == 0, probed.stdout
    doc = json.loads(probed.stdout)
    assert documents.validate_envelope(doc) == []
    assert documents.validate_queue_list(doc["result"]) == []
    assert doc["result"]["items"] == online["result"]["items"]
    assert (
        doc["result"]["count"]
        == online["result"]["count"]
        == {
            "value": 2,
            "unit": "count",
            "basis": "measured",
        }
    )
    assert _volume_tree(tmp_path / "volume") == before


@pytest.mark.parametrize(
    "operation",
    [
        ["identity"],
        ["status"],
        ["command", "req-000000000001"],
        ["attempts", "list"],
        ["stop", "--request-id", "req-000000000070", "--expect-repo", "example-owner/example-repo"],
    ],
)
def test_stub_probe_answers_only_queue_list(tmp_path: Path, operation: list[str]) -> None:
    env = _queue_env(tmp_path)

    refused = _run_agentctl(["--contract", "1", "--probe", *operation, "--", "x"], env)

    assert refused.returncode == 3
    doc = json.loads(refused.stdout)
    assert doc["error"]["code"] == "unsupported"
    assert doc["error"]["details"] == {"mode": "probe"}
    assert not _state_file(env).exists()


@pytest.mark.parametrize(
    "argv",
    [
        ["--contract", "1", "--probe", "--offline", "queue", "list"],
        ["--contract", "1", "--offline", "queue", "list", "--", "x"],
        ["--contract", "1", "queue", "list", "--", "x"],
    ],
)
def test_stub_probe_grammar_is_usage(tmp_path: Path, argv: list[str]) -> None:
    refused = _run_agentctl(argv, _queue_env(tmp_path))

    assert refused.returncode == 2
    assert json.loads(refused.stdout)["error"]["code"] == "usage"


def test_stub_probe_refused_while_engine_holds_the_lock(tmp_path: Path) -> None:
    fcntl = pytest.importorskip("fcntl")
    env = _queue_env(tmp_path)
    _set_issue(env, 64, True)
    lock_path = tmp_path / "volume" / "agent-operator-contract.lock"
    with open(lock_path, "a", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            refused = _run_agentctl(PROBE_ARGV, env)
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    assert refused.returncode == 1
    doc = json.loads(refused.stdout)
    assert doc["error"]["code"] == "rejected"
    assert doc["error"]["details"] == {"reason": "instance_running"}


def test_stub_probe_needs_the_containers_environment(tmp_path: Path) -> None:
    """Without the instance's environment the fake tracker cannot be read."""
    env = _queue_env(tmp_path)
    _set_issue(env, 65, True)
    env.pop("CONTRACT_REPOSITORY")

    refused = _run_agentctl(PROBE_ARGV, env)

    assert refused.returncode == 8
    doc = json.loads(refused.stdout)
    assert doc["error"]["code"] == "unavailable"
    assert doc["error"]["details"] == {"reason": "credentials_missing"}


def test_stub_probe_follows_the_fake_tracker_and_the_capability(tmp_path: Path) -> None:
    env = _queue_env(tmp_path)
    _set_issue(env, 66, True)
    _patch_state(env, "doc['tracker'] = {'state': 'unavailable', 'reason': 'rate_limited'}")

    unreadable = _run_agentctl(PROBE_ARGV, env)
    assert unreadable.returncode == 8
    assert json.loads(unreadable.stdout)["error"]["details"] == {"reason": "rate_limited"}

    env["CONTRACT_CAPABILITIES"] = "stop-after"
    unadvertised = _run_agentctl(PROBE_ARGV, env)
    assert unadvertised.returncode == 3
    assert json.loads(unadvertised.stdout)["error"]["details"] == {"capability": "queue"}


def _unstarted_env(tmp_path: Path, config: dict[str, Any] | None = None) -> dict[str, str]:
    """An Offline Read environment over a volume the engine never ran on (spec 12.1)."""
    env = _durable_env(tmp_path)
    env.pop("CONTRACT_CAPABILITIES", None)
    env.pop("CONTRACT_REPOSITORY", None)
    if config is not None:
        (tmp_path / "volume" / "agent-operator-contract.config.json").write_text(
            json.dumps(config), encoding="utf-8"
        )
    return env


def test_stub_offline_identity_of_an_unstarted_instance_names_no_repository(
    tmp_path: Path,
) -> None:
    env = _unstarted_env(tmp_path, {"capabilities": ["queue", "stop-after"]})

    answered = _run_agentctl(["--contract", "1", "--offline", "identity"], env)

    assert answered.returncode == 0, answered.stdout
    identity = json.loads(answered.stdout)["result"]
    assert documents.validate_identity(identity) == []
    assert identity["repository"] is None
    assert identity["mode"] == "offline"
    assert identity["process_started_at"] is None
    assert identity["contract"] == {"major": CONTRACT_MAJOR, "minor": shared.CONTRACT_MINOR}
    assert shared.CONTRACT_MINOR >= 4
    assert identity["capabilities"] == ["queue", "stop-after"]


def test_stub_offline_reads_of_an_unstarted_instance_give_the_normative_answers(
    tmp_path: Path,
) -> None:
    env = _unstarted_env(tmp_path, {"capabilities": ["queue"]})

    snapshot = json.loads(_run_agentctl(["--contract", "1", "--offline", "status"], env).stdout)[
        "result"
    ]
    listed = _run_agentctl(["--contract", "1", "--offline", "attempts", "list"], env)
    not_found = [
        _run_agentctl(["--contract", "1", "--offline", *operation], env)
        for operation in (
            ["command", "req-unknown-1"],
            ["attempts", "show", "attempt-unknown"],
            ["attempts", "export", "attempt-unknown"],
        )
    ]

    assert documents.validate_status(snapshot) == []
    assert snapshot["identity"]["repository"] is None
    assert snapshot["instance"]["state"] == "stopped"
    assert snapshot["instance"]["startup_check"] is None
    assert snapshot["instance"]["last_halt"] is None
    assert snapshot["intake"]["state"] == "open"
    for key in ("pending_stop", "stop_plan", "priority"):
        assert snapshot["intake"][key] is None, key
    assert snapshot["current_attempt"] is None
    assert snapshot["last_finished"] is None
    assert snapshot["recent_commands"] == []
    assert snapshot["recent_events"] == []
    assert snapshot["truncated"] is False
    assert json.loads(listed.stdout)["result"] == {"attempts": [], "next_cursor": None}
    for answered in not_found:
        assert answered.returncode == 5, answered.stdout
        assert json.loads(answered.stdout)["error"]["code"] == "not_found"


def test_stub_online_identity_still_names_a_repository_without_configuration(
    tmp_path: Path,
) -> None:
    env = _unstarted_env(tmp_path)

    identity = json.loads(_run_agentctl(["--contract", "1", "identity"], env).stdout)["result"]

    assert identity["mode"] == "online"
    assert identity["repository"] == "example-owner/example-repo"


def test_harness_setup_rejects_a_non_boolean_started(tmp_path: Path) -> None:
    env = dict(os.environ)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")
    request = {"verb": "setup", "params": {"repository": "acme/widgets", "started": "no"}}

    completed = _run_harness(["setup", json.dumps(request)], env)

    assert completed.returncode == 2
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["harness"] == documents.HARNESS_VERSION
    assert doc["error"]["code"] == "usage"


def _recording_docker(tmp_path: Path) -> tuple[Path, Path, Path]:
    """A fake ``docker`` that records argv and runs ``python3 -`` scripts on a local volume.

    ``exec``/``run`` scripts see ``/data`` replaced by a temporary directory,
    and ``exec`` runs with the container's ``CONTRACT_REPOSITORY``.
    """
    volume = tmp_path / "fake-volume"
    volume.mkdir()
    log = tmp_path / "docker-log.jsonl"
    fake_docker = tmp_path / "docker"
    fake_docker.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "args = sys.argv[1:]\n"
        f"open({str(log)!r}, 'a').write(json.dumps(args) + '\\n')\n"
        "if args[:1] == ['inspect']:\n"
        "    print('sha256:stub-image')\n"
        "    sys.exit(0)\n"
        "if args and args[-1] == '-' and args[0] in ('exec', 'run'):\n"
        f"    script = sys.stdin.read().replace('/data', {str(volume)!r})\n"
        "    if args[0] == 'exec':\n"
        "        os.environ['CONTRACT_REPOSITORY'] = 'acme/widgets'\n"
        "    exec(compile(script, '<engine>', 'exec'), {})\n"
        "    sys.exit(0)\n"
        "if args[:1] in (['create'], ['run']):\n"
        "    print('container-id')\n"
        "sys.exit(0)\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)
    return fake_docker, volume, log


def test_harness_setup_started_false_creates_without_starting(tmp_path: Path) -> None:
    fake_docker, volume, log = _recording_docker(tmp_path)
    env = dict(os.environ)
    env["DOCKER"] = str(fake_docker)
    env["STUB_HARNESS_STATE"] = str(tmp_path / "state.json")
    request = {
        "verb": "setup",
        "params": {"repository": "acme/widgets", "capabilities": ["queue"], "started": False},
    }

    completed = _run_harness(["setup", json.dumps(request)], env)

    assert completed.returncode == 0, completed.stdout
    doc = json.loads(completed.stdout)
    assert documents.validate_harness_reply(doc) == []
    assert doc["result"]["repository"] == "acme/widgets"
    assert doc["result"]["capabilities"] == ["queue"]
    calls = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    verbs = [call[0] for call in calls]
    assert "create" in verbs
    assert ["run", "-d"] not in [call[:2] for call in calls]
    assert "exec" not in verbs
    assert "start" not in verbs
    config = json.loads((volume / "agent-operator-contract.config.json").read_text("utf-8"))
    assert config == {"capabilities": ["queue"]}
    assert not (volume / "agent-operator-contract.json").exists()

    started = _run_harness(
        ["start-container", json.dumps({"verb": "start-container", "params": {}})], env
    )

    assert started.returncode == 0, started.stdout
    config = json.loads((volume / "agent-operator-contract.config.json").read_text("utf-8"))
    assert config == {"capabilities": ["queue"], "repository": "acme/widgets"}
