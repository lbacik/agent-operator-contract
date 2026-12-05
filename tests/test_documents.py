"""Unit tests for the standard-library document validation.

These tests use synthetic documents and the error table only; agreement with
the JSON Schemas over the whole fixture set is covered in test_schemas.py.
"""

import json
from typing import Any

import pytest

from agent_operator_contract import documents

#: The spec section 4 table, written out so the test pins error-table.json to it.
SPEC_SECTION_4: dict[str, dict[str, object]] = {
    "rejected": {"exit_code": 1, "retryable": False},
    "repository_mismatch": {"exit_code": 1, "retryable": False},
    "payload_mismatch": {"exit_code": 1, "retryable": False},
    "invalid_argument": {"exit_code": 1, "retryable": False},
    "usage": {"exit_code": 2, "retryable": False},
    "unsupported": {"exit_code": 3, "retryable": False},
    "contract_mismatch": {"exit_code": 4, "retryable": False},
    "not_found": {"exit_code": 5, "retryable": False},
    "agent_unreachable": {"exit_code": 6, "retryable": True},
    "internal": {"exit_code": 7, "retryable": True},
    "unavailable": {"exit_code": 8, "retryable": True},
}


def test_error_table_matches_spec_section_4() -> None:
    table = documents.error_table()

    assert set(table) == set(SPEC_SECTION_4)
    for code, expected in SPEC_SECTION_4.items():
        assert table[code]["exit_code"] == expected["exit_code"], code
        assert table[code]["retryable"] is expected["retryable"], code


def _ok_envelope() -> dict[str, object]:
    return {"contract": "1.0", "ok": True, "result": {}}


def _error_envelope(**error: object) -> dict[str, object]:
    fields: dict[str, object] = {"code": "internal", "message": "boom", "retryable": True}
    fields.update(error)
    return {"contract": "1.0", "ok": False, "error": fields}


def test_validate_envelope_accepts_success_and_error() -> None:
    assert documents.validate_envelope(_ok_envelope()) == []
    assert documents.validate_envelope(_error_envelope()) == []
    assert documents.validate_envelope(_error_envelope(request_id="req-3f1c9a2b7d10")) == []


def test_validate_envelope_rejects_non_objects() -> None:
    assert documents.validate_envelope(None) != []
    assert documents.validate_envelope([{"contract": "1.0", "ok": True}]) != []
    assert documents.validate_envelope("ok") != []


@pytest.mark.parametrize("doc", [{}, {"ok": True, "result": {}}, {"contract": "1.0"}])
def test_validate_envelope_requires_contract_and_ok(doc: dict[str, object]) -> None:
    assert documents.validate_envelope(doc) != []


@pytest.mark.parametrize("contract", ["1", "v1.0", "1.0.0", "", 1, None])
def test_validate_envelope_rejects_bad_contract(contract: object) -> None:
    assert documents.validate_envelope({"contract": contract, "ok": True, "result": {}}) != []


def test_validate_envelope_rejects_non_boolean_ok() -> None:
    assert documents.validate_envelope({"contract": "1.0", "ok": "yes", "result": {}}) != []


def test_validate_envelope_rejects_missing_result() -> None:
    assert documents.validate_envelope({"contract": "1.0", "ok": True}) != []


def test_validate_envelope_rejects_error_alongside_ok_true() -> None:
    doc = _ok_envelope()
    doc["error"] = {"code": "internal", "message": "boom", "retryable": True}

    assert documents.validate_envelope(doc) != []


def test_validate_envelope_rejects_missing_error() -> None:
    assert documents.validate_envelope({"contract": "1.0", "ok": False}) != []


def test_validate_envelope_rejects_result_alongside_ok_false() -> None:
    doc = _error_envelope()
    doc["result"] = {}

    assert documents.validate_envelope(doc) != []


@pytest.mark.parametrize(
    "error",
    [
        {"code": "timeout", "message": "boom", "retryable": True},
        {"code": ["internal"], "message": "boom", "retryable": True},
        {"code": "internal", "retryable": True},
        {"code": "internal", "message": "", "retryable": "yes"},
        {"code": "internal", "message": 7, "retryable": True},
        {"code": "internal", "message": "boom", "retryable": 1},
        {"code": "internal", "message": "boom", "retryable": True, "request_id": "bad id!"},
        {"code": "internal", "message": "boom", "retryable": True, "details": []},
    ],
)
def test_validate_envelope_rejects_bad_error(error: dict[str, object]) -> None:
    assert documents.validate_envelope({"contract": "1.0", "ok": False, "error": error}) != []


def _identity() -> dict[str, Any]:
    return {
        "backend": "coding-agent",
        "agent_version": "0.9.0",
        "contract": {"major": 1, "minor": 0},
        "repository": "acme/widgets",
        "mode": "online",
        "process_started_at": "2026-11-06T08:00:00Z",
        "capabilities": ["next-issue"],
    }


def test_validate_identity_accepts_online_and_offline() -> None:
    assert documents.validate_identity(_identity()) == []

    offline = _identity()
    offline["mode"] = "offline"
    offline["process_started_at"] = None
    assert documents.validate_identity(offline) == []


def test_validate_identity_rejects_non_objects() -> None:
    assert documents.validate_identity(None) != []
    assert documents.validate_identity([]) != []


def test_validate_identity_requires_every_field() -> None:
    for key in list(_identity()):
        doc = _identity()
        del doc[key]

        assert documents.validate_identity(doc) != [], key


@pytest.mark.parametrize("mode", ["Online", "OFFLINE", "", None, True])
def test_validate_identity_rejects_bad_mode(mode: object) -> None:
    doc = _identity()
    doc["mode"] = mode

    assert documents.validate_identity(doc) != []


def test_validate_identity_requires_null_started_at_offline() -> None:
    doc = _identity()
    doc["mode"] = "offline"

    assert documents.validate_identity(doc) != []


def test_validate_identity_requires_string_started_at_online() -> None:
    doc = _identity()
    doc["process_started_at"] = None

    assert documents.validate_identity(doc) != []


@pytest.mark.parametrize("started_at", ["2026-11-06 08:00:00", "not-a-time", "2026-11-06", 0])
def test_validate_identity_rejects_bad_timestamps(started_at: object) -> None:
    doc = _identity()
    doc["process_started_at"] = started_at

    assert documents.validate_identity(doc) != []


def test_validate_identity_accepts_fractional_timestamps() -> None:
    doc = _identity()
    doc["process_started_at"] = "2026-11-06T08:00:00.123Z"

    assert documents.validate_identity(doc) == []


@pytest.mark.parametrize("repository", ["acme", "acme/widgets/extra", "/widgets", "", None])
def test_validate_identity_rejects_bad_repository(repository: object) -> None:
    doc = _identity()
    doc["repository"] = repository

    assert documents.validate_identity(doc) != []


def test_validate_identity_accepts_null_repository_offline() -> None:
    doc = _identity()
    doc["mode"] = "offline"
    doc["process_started_at"] = None
    doc["repository"] = None

    assert documents.validate_identity(doc) == []


def test_validate_identity_rejects_null_repository_online() -> None:
    doc = _identity()
    doc["repository"] = None

    assert documents.validate_identity(doc) == [
        "identity.repository may be null only offline (an Unstarted Instance)"
    ]


@pytest.mark.parametrize("repository", ["", "acme", 0])
def test_validate_identity_rejects_bad_repository_offline(repository: object) -> None:
    doc = _identity()
    doc["mode"] = "offline"
    doc["process_started_at"] = None
    doc["repository"] = repository

    assert documents.validate_identity(doc) == ["identity.repository must be written owner/name"]


def test_validate_status_rejects_null_repository_online() -> None:
    snapshot = json.loads(documents.load_fixture("status-idle")["stdout"])["result"]
    snapshot["identity"]["repository"] = None

    assert documents.validate_status(snapshot) != []


def test_validate_status_accepts_the_unstarted_snapshot() -> None:
    snapshot = json.loads(documents.load_fixture("offline-status-unstarted")["stdout"])["result"]

    assert snapshot["identity"]["repository"] is None
    assert documents.validate_status(snapshot) == []


def test_validate_identity_rejects_bad_contract() -> None:
    for contract in ({"major": 1}, {"major": True, "minor": 0}, {"major": 0, "minor": 0}):
        doc = _identity()
        doc["contract"] = contract

        assert documents.validate_identity(doc) != [], contract


def test_validate_fixture_rejects_shape_mistakes() -> None:
    good: dict[str, object] = {
        "argv": ["--contract", "1", "status"],
        "exit_code": 0,
        "stdout": "{}\n",
        "stderr": "",
    }
    assert documents.validate_fixture(good) == []

    missing = dict(good)
    del missing["stderr"]
    assert documents.validate_fixture(missing) != []

    extra = dict(good)
    extra["note"] = "nope"
    assert documents.validate_fixture(extra) != []

    for bad in ([], ["--contract", 1], "argv", None):
        doc = dict(good)
        doc["argv"] = bad
        assert documents.validate_fixture(doc) != [], bad

    for bad_exit in (True, "0", -1, 256, None):
        doc = dict(good)
        doc["exit_code"] = bad_exit
        assert documents.validate_fixture(doc) != [], bad_exit


@pytest.mark.parametrize("name", ["web-1", "a", "x" * 63, "0abc"])
def test_validate_instance_name_accepts_contract_names(name: str) -> None:
    assert documents.validate_instance_name(name) == []


@pytest.mark.parametrize("name", ["Web-1", "-web", "a" * 64, "", "a b", "a_b", 7, None])
def test_validate_instance_name_rejects_other_names(name: object) -> None:
    assert documents.validate_instance_name(name) != []


def _fixture(exit_code: object, stdout_doc: object) -> dict[str, object]:
    return {
        "argv": ["--contract", "1", "status"],
        "exit_code": exit_code,
        "stdout": json.dumps(stdout_doc) + "\n",
        "stderr": "",
    }


def test_classify_success_and_replay() -> None:
    assert documents.classify_fixture(_fixture(0, _ok_envelope())) == "success"

    replayed = {"contract": "1.0", "ok": True, "result": {"command": {}, "replayed": True}}
    assert documents.classify_fixture(_fixture(0, replayed)) == "replay"


def test_classify_rejections() -> None:
    rejected = {
        "contract": "1.0",
        "ok": False,
        "error": {"code": "rejected", "message": "no", "retryable": False},
    }
    assert documents.classify_fixture(_fixture(1, rejected)) == "rejection"

    usage = {
        "contract": "1.0",
        "ok": False,
        "error": {"code": "usage", "message": "no", "retryable": False},
    }
    assert documents.classify_fixture(_fixture(2, usage)) == "rejection"


@pytest.mark.parametrize(
    ("code", "exit_code", "expected"),
    [
        ("unsupported", 3, "unsupported"),
        ("contract_mismatch", 4, "contract_mismatch"),
        ("not_found", 5, "not_found"),
        ("agent_unreachable", 6, "ambiguous_outcome"),
        ("internal", 7, "ambiguous_outcome"),
    ],
)
def test_classify_special_codes(code: str, exit_code: int, expected: str) -> None:
    doc: dict[str, Any] = {
        "contract": "1.0",
        "ok": False,
        "error": {
            "code": code,
            "message": "no",
            "retryable": code in ("agent_unreachable", "internal"),
        },
    }
    if code == "contract_mismatch":
        doc["error"]["details"] = {"supported": [1]}

    assert documents.classify_fixture(_fixture(exit_code, doc)) == expected


def test_classify_internal_with_stored_false_is_rejection() -> None:
    doc = {
        "contract": "1.0",
        "ok": False,
        "error": {
            "code": "internal",
            "message": "no",
            "retryable": True,
            "details": {"stored": False},
        },
    }

    assert documents.classify_fixture(_fixture(7, doc)) == "rejection"


@pytest.mark.parametrize(
    "fixture",
    [
        None,
        [],
        {"argv": [], "exit_code": 0, "stdout": "{}\n", "stderr": ""},
        {"argv": ["x"], "exit_code": True, "stdout": "{}\n", "stderr": ""},
        {"argv": ["x"], "exit_code": 0, "stdout": "not json\n", "stderr": ""},
        {"argv": ["x"], "exit_code": 0, "stdout": "[1]\n", "stderr": ""},
        {"argv": ["x"], "exit_code": 1, "stdout": json.dumps(_ok_envelope()) + "\n", "stderr": ""},
    ],
)
def test_classify_malformed_stdout(fixture: object) -> None:
    assert documents.classify_fixture(fixture) == "malformed_stdout"


def _command_record() -> dict[str, object]:
    return {
        "request_id": "req-3f1c9a2b7d10",
        "sequence": 7,
        "kind": "stop",
        "arguments": {},
        "repository": "acme/widgets",
        "acknowledgement": "accepted",
        "detail": "finish the active attempt, then close intake",
        "created_at": "2026-11-06T09:12:03Z",
        "updated_at": "2026-11-06T09:12:03Z",
    }


def test_validate_command_record_accepts_a_stop_record() -> None:
    assert documents.validate_command_record(_command_record()) == []


def test_validate_command_record_rejects_bad_enums_and_shapes() -> None:
    assert documents.validate_command_record(None) != []
    assert documents.validate_command_record({}) != []

    bad_kind = _command_record()
    bad_kind["kind"] = "halt"
    assert documents.validate_command_record(bad_kind) != []

    bad_ack = _command_record()
    bad_ack["acknowledgement"] = "done"
    assert documents.validate_command_record(bad_ack) != []

    bad_id = _command_record()
    bad_id["request_id"] = "bad id!"
    assert documents.validate_command_record(bad_id) != []

    bad_sequence = _command_record()
    bad_sequence["sequence"] = -1
    assert documents.validate_command_record(bad_sequence) != []


def test_command_kind_and_acknowledgement_enums_match_the_spec() -> None:
    assert documents.COMMAND_KINDS == (
        "stop",
        "stop_after",
        "resume",
        "next_issue",
        "handoff",
        "recovery_retry",
        "recovery_release",
        "errors_reset",
    )
    assert documents.ACKNOWLEDGEMENTS == (
        "accepted",
        "completed",
        "superseded",
        "not_fulfilled",
    )


def test_validate_command_ref_accepts_a_reference() -> None:
    assert documents.validate_command_ref({"request_id": "req-3f1c9a2b7d10", "sequence": 7}) == []
    assert documents.validate_command_ref({}) != []
    assert documents.validate_command_ref({"request_id": "bad id!", "sequence": 7}) != []


def test_validate_command_result_accepts_a_command_read() -> None:
    assert documents.validate_command_result({"command": _command_record()}) == []
    assert documents.validate_command_result({}) != []
    assert documents.validate_command_result({"command": {}}) != []


def test_validate_mutation_result_accepts_a_commit_and_rejects_shape_mistakes() -> None:
    assert (
        documents.validate_mutation_result({"command": _command_record(), "replayed": False}) == []
    )
    assert (
        documents.validate_mutation_result({"command": _command_record(), "replayed": True}) == []
    )
    assert documents.validate_mutation_result({"command": _command_record()}) != []
    assert (
        documents.validate_mutation_result({"command": _command_record(), "replayed": "no"}) != []
    )
    assert documents.validate_mutation_result({"replayed": False}) != []


def test_resource_loaders_expose_package_data() -> None:
    assert set(documents.SCHEMA_NAMES) == {
        "envelope",
        "identity",
        "fixture",
        "instance-name",
        "harness-request",
        "harness-reply",
        "client-envelope",
        "ls",
        "status",
        "figure",
        "command",
        "mutation-result",
        "attempt-summary",
        "manifest-entry",
        "attempts-list",
        "attempts-show",
        "contract-event",
        "export-manifest",
        "queue-list",
    }
    for name in documents.SCHEMA_NAMES:
        schema = documents.load_schema(name)
        assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"

    assert "identity" in documents.fixture_names()
    assert documents.negative_names()
    assert documents.harness_example_names()
    assert documents.load_harness_example("setup.request")["verb"] == "setup"

    index = documents.load_fixture_index()
    assert index["version"] == 1
    assert isinstance(index["fixtures"], dict)


def _client_error(code: str = "client.unknown_instance") -> dict[str, object]:
    table = documents.client_table()
    entry = table[code]
    return {
        "contract": "1.0",
        "ok": False,
        "error": {
            "code": code,
            "message": "nope",
            "retryable": entry["retryable"],
        },
    }


def test_client_table_exit_classes_are_spec_section_4_classes() -> None:
    producer_exits = {entry["exit_code"] for entry in documents.error_table().values()}
    allowed = producer_exits | {2}

    for code, entry in documents.client_table().items():
        assert code.startswith("client.")
        assert entry["exit_code"] in allowed, code
        assert isinstance(entry["retryable"], bool), code


def test_validate_client_envelope_accepts_known_codes() -> None:
    for code in documents.client_table():
        assert documents.validate_client_envelope(_client_error(code)) == [], code


def test_validate_client_envelope_rejects_producer_codes_and_ok_true() -> None:
    producer = {
        "contract": "1.0",
        "ok": False,
        "error": {"code": "usage", "message": "x", "retryable": False},
    }
    assert documents.validate_client_envelope(producer) != []

    ok_true = {"contract": "1.0", "ok": True, "result": {}}
    assert documents.validate_client_envelope(ok_true) != []
    assert documents.validate_client_envelope(None) != []
    assert documents.validate_client_envelope({}) != []


def _ls_doc() -> dict[str, object]:
    return {
        "version": 1,
        "instances": [
            {
                "name": "web-1",
                "backend": "coding-agent",
                "contract": "1",
                "state": "running",
                "duplicate": False,
            },
            {
                "name": "dup",
                "backend": "coding-agent",
                "contract": "1",
                "state": "exited",
                "duplicate": True,
            },
        ],
    }


def test_validate_ls_accepts_listing() -> None:
    assert documents.validate_ls(_ls_doc()) == []
    assert documents.validate_ls({"version": 1, "instances": []}) == []


def test_validate_ls_rejects_bad_documents() -> None:
    assert documents.validate_ls(None) != []
    assert documents.validate_ls({}) != []

    missing = _ls_doc()
    del missing["instances"]
    assert documents.validate_ls(missing) != []

    bad_version = _ls_doc()
    bad_version["version"] = 2
    assert documents.validate_ls(bad_version) != []

    bad_name = _ls_doc()
    instances = bad_name["instances"]
    assert isinstance(instances, list)
    first = instances[0]
    assert isinstance(first, dict)
    first["name"] = "Web-1"
    assert documents.validate_ls(bad_name) != []


def _measured_figure(value: object = 118) -> dict[str, object]:
    return {"value": value, "unit": "count", "basis": "measured"}


def test_validate_figure_accepts_a_measured_number() -> None:
    assert documents.validate_figure(_measured_figure()) == []
    assert documents.validate_figure({"value": None, "unit": "ratio", "basis": "unavailable"}) == []
    assert (
        documents.validate_figure({"value": None, "unit": "count", "basis": "not_applicable"}) == []
    )


def test_validate_figure_rejects_a_measured_null() -> None:
    assert documents.validate_figure({"value": None, "unit": "tokens", "basis": "measured"}) != []


def test_validate_figure_rejects_an_unavailable_value() -> None:
    assert documents.validate_figure({"value": 5, "unit": "tokens", "basis": "unavailable"}) != []


def test_validate_figure_rejects_unknown_enums_and_booleans() -> None:
    bad_unit = _measured_figure()
    bad_unit["unit"] = "furlongs"
    assert documents.validate_figure(bad_unit) != []

    bad_basis = _measured_figure()
    bad_basis["basis"] = "guessed"
    assert documents.validate_figure(bad_basis) != []

    assert documents.validate_figure(_measured_figure(True)) != []


def _idle_snapshot() -> dict[str, Any]:
    doc: dict[str, Any] = json.loads(documents.load_fixture("status-idle")["stdout"])
    result: dict[str, Any] = doc["result"]
    return result


def test_validate_status_accepts_an_idle_snapshot() -> None:
    assert documents.validate_status(_idle_snapshot()) == []


def test_validate_status_rejects_an_unknown_state() -> None:
    snapshot = _idle_snapshot()
    instance = snapshot["instance"]
    assert isinstance(instance, dict)
    instance["state"] = "flying"

    assert documents.validate_status(snapshot) != []


def test_validate_status_rejects_a_measured_null_figure() -> None:
    assert documents.validate_status(documents.load_negative("status-unknown-state")) != []
    assert documents.validate_figure(documents.load_negative("figure-measured-null")) != []
    assert documents.validate_figure(documents.load_negative("figure-unavailable-with-value")) != []


def _tool_calls_show() -> dict[str, Any]:
    doc: dict[str, Any] = json.loads(documents.load_fixture("attempts-show-tool-calls")["stdout"])
    result: dict[str, Any] = doc["result"]
    return result


def _entry_of_kind(kind: str) -> dict[str, Any]:
    for entry in _tool_calls_show()["manifest"]:
        if entry["kind"] == kind:
            assert isinstance(entry, dict)
            return entry
    raise AssertionError(kind)


@pytest.mark.parametrize("kind", ["tool_call", "tool_result", "model_output"])
def test_validate_manifest_entry_accepts_the_1_2_link_fields(kind: str) -> None:
    entry = _entry_of_kind(kind)
    assert "at" in entry
    assert "origin" in entry

    assert documents.validate_manifest_entry(entry) == []


def test_validate_manifest_entry_accepts_an_unknown_origin() -> None:
    entry = dict(_entry_of_kind("tool_call"), origin="compaction")

    assert documents.validate_manifest_entry(entry) == []


@pytest.mark.parametrize("field", ["call_id", "tool"])
def test_validate_manifest_entry_rejects_call_fields_on_a_model_output(field: str) -> None:
    entry = dict(_entry_of_kind("model_output"), **{field: "toolu_01"})

    assert documents.validate_manifest_entry(entry) != []


@pytest.mark.parametrize("field", ["call_id", "tool"])
@pytest.mark.parametrize("kind", ["events", "transcript", "command_output", "record", "other"])
def test_validate_manifest_entry_rejects_call_fields_on_other_kinds(field: str, kind: str) -> None:
    entry = dict(_entry_of_kind("events"), kind=kind, **{field: "x"})

    assert documents.validate_manifest_entry(entry) != []


@pytest.mark.parametrize("field", ["at", "origin", "conversation"])
def test_validate_manifest_entry_does_not_forbid_time_and_origin_on_other_kinds(
    field: str,
) -> None:
    link = _entry_of_kind("tool_call")[field]
    entry = dict(_entry_of_kind("events"), kind="transcript", **{field: link})

    assert documents.validate_manifest_entry(entry) == []


@pytest.mark.parametrize("field", ["call_id", "tool", "origin", "conversation"])
@pytest.mark.parametrize("value", ["", 7, None])
def test_validate_manifest_entry_requires_non_empty_string_links(field: str, value: object) -> None:
    entry = dict(_entry_of_kind("tool_call"), **{field: value})

    assert documents.validate_manifest_entry(entry) != []


@pytest.mark.parametrize("value", ["2026-11-21 09:00:05", "2026-11-21T09:00:05+01:00", None])
def test_validate_manifest_entry_requires_a_utc_timestamp_at(value: object) -> None:
    entry = dict(_entry_of_kind("tool_result"), at=value)

    assert documents.validate_manifest_entry(entry) != []


def test_validate_attempts_show_accepts_paired_calls_and_an_interrupted_call() -> None:
    show = _tool_calls_show()
    calls = {e["call_id"] for e in show["manifest"] if e["kind"] == "tool_call"}
    results = {e["call_id"] for e in show["manifest"] if e["kind"] == "tool_result"}
    assert show["attempt"]["sealed"] is True
    assert calls - results

    assert documents.validate_attempts_show(show) == []


@pytest.mark.parametrize("kind", ["tool_call", "tool_result"])
def test_validate_attempts_show_rejects_a_call_id_twice_in_one_kind(kind: str) -> None:
    show = _tool_calls_show()
    show["manifest"].append(dict(_entry_of_kind(kind), path=f"artifacts/again_{kind}.json"))

    errors = documents.validate_attempts_show(show)

    assert any("call_id" in error for error in errors), errors


def test_validate_attempts_show_rejects_a_sealed_result_without_its_call() -> None:
    show = _tool_calls_show()
    show["manifest"] = [e for e in show["manifest"] if e.get("call_id") != "toolu_02"]
    show["manifest"].append(_entry_of_kind("tool_result") | {"call_id": "toolu_09"})

    errors = documents.validate_attempts_show(show)

    assert any("toolu_09" in error for error in errors), errors


def test_validate_attempts_show_accepts_an_unsealed_result_without_its_call() -> None:
    show = _tool_calls_show()
    show["attempt"] = dict(show["attempt"], sealed=False, sealed_at=None, finished_at=None)
    show["manifest"] = [
        e for e in show["manifest"] if not (e["kind"] == "tool_call" and e.get("call_id"))
    ]

    assert documents.validate_attempts_show(show) == []


def test_validate_attempts_show_accepts_a_result_without_a_call_id() -> None:
    show = _tool_calls_show()
    show["manifest"] = [
        {k: v for k, v in e.items() if k not in ("call_id", "tool")}
        for e in show["manifest"]
        if e["kind"] != "tool_call"
    ]

    assert documents.validate_attempts_show(show) == []


def test_validate_export_manifest_rejects_a_duplicate_call_id() -> None:
    show = _tool_calls_show()
    files = [*show["manifest"], dict(_entry_of_kind("tool_call"), path="artifacts/again.json")]
    manifest = {"contract": "1.2", "attempt": show["attempt"], "files": files}

    assert documents.validate_export_manifest(manifest) != []


def test_validate_export_manifest_accepts_a_path_filtered_result_without_its_call() -> None:
    show = _tool_calls_show()
    files = [e for e in show["manifest"] if e["kind"] == "tool_result"]
    manifest = {"contract": "1.2", "attempt": show["attempt"], "files": files}

    assert documents.validate_export_manifest(manifest) == []


def _queue_list(**changes: Any) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "items": [
            {"repository": "acme/widgets", "kind": "issue", "number": 42, "lane": "sweep"},
            {"repository": "acme/widgets", "kind": "pull_request", "number": 51, "lane": "relay"},
        ],
        "count": {"value": 5, "unit": "count", "basis": "measured"},
        "complete": True,
        "observed_at": "2026-11-06T09:12:03Z",
    }
    doc.update(changes)
    return doc


def test_validate_queue_list_accepts_a_truncated_and_an_incomplete_list() -> None:
    assert documents.validate_queue_list(_queue_list()) == []
    assert documents.validate_queue_list(_queue_list(complete=False)) == []
    empty = _queue_list(items=[], count={"value": 0, "unit": "count", "basis": "measured"})
    assert documents.validate_queue_list(empty) == []


def test_validate_queue_list_ignores_unknown_fields() -> None:
    doc = _queue_list(native_budget_ms=900)
    doc["items"][0]["title"] = "Add CSV export"

    assert documents.validate_queue_list(doc) == []


@pytest.mark.parametrize(
    "count",
    [
        {"value": 5, "unit": "tokens", "basis": "measured"},
        {"value": 5, "unit": "count", "basis": "estimated"},
        {"value": None, "unit": "count", "basis": "unavailable"},
        {"value": 2.5, "unit": "count", "basis": "measured"},
        {"value": -1, "unit": "count", "basis": "measured"},
        {"value": True, "unit": "count", "basis": "measured"},
    ],
)
def test_validate_queue_list_requires_a_measured_whole_count(count: dict[str, Any]) -> None:
    assert documents.validate_queue_list(_queue_list(count=count)) != []


def test_validate_queue_list_rejects_more_items_than_count() -> None:
    doc = _queue_list(count={"value": 1, "unit": "count", "basis": "measured"})

    assert "queue list result.items must not be longer than count" in (
        documents.validate_queue_list(doc)
    )


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("repository", "widgets"),
        ("kind", "discussion"),
        ("number", 0),
        ("number", "42"),
        ("lane", ""),
        ("lane", None),
    ],
)
def test_validate_queue_list_checks_each_item(key: str, value: Any) -> None:
    doc = _queue_list()
    doc["items"][1][key] = value

    assert documents.validate_queue_list(doc) != []


def test_validate_queue_list_bounds_items_and_requires_every_key() -> None:
    item = {"repository": "acme/widgets", "kind": "issue", "number": 1, "lane": "sweep"}
    over = _queue_list(
        items=[dict(item, number=n) for n in range(1, 102)],
        count={"value": 101, "unit": "count", "basis": "measured"},
    )
    assert documents.validate_queue_list(over) != []
    for key in ("items", "count", "complete", "observed_at"):
        doc = _queue_list()
        del doc[key]
        assert documents.validate_queue_list(doc) != [], key
    assert documents.validate_queue_list(_queue_list(observed_at="yesterday")) != []
    assert documents.validate_queue_list(_queue_list(complete="no")) != []
    assert documents.validate_queue_list([]) != []


def test_unavailable_requires_a_reason_and_is_retryable() -> None:
    reason = {"reason": "tracker_unreachable"}
    assert (
        documents.validate_envelope(
            _error_envelope(code="unavailable", retryable=True, details=reason)
        )
        == []
    )
    native = {"reason": "native.github_secondary_limit"}
    assert (
        documents.validate_envelope(
            _error_envelope(code="unavailable", retryable=True, details=native)
        )
        == []
    )
    assert documents.validate_envelope(_error_envelope(code="unavailable", retryable=True)) != []
    assert (
        documents.validate_envelope(
            _error_envelope(code="unavailable", retryable=True, details={"reason": ""})
        )
        != []
    )
    assert (
        documents.validate_envelope(
            _error_envelope(code="unavailable", retryable=False, details=reason)
        )
        != []
    )


def test_unavailable_is_a_coherent_producer_answer() -> None:
    fixture = documents.load_fixture("queue-list-unavailable")

    assert fixture["exit_code"] == 8
    assert documents.classify_fixture(fixture) == "rejection"
    assert set(documents.UNAVAILABLE_REASONS) == {
        "tracker_unreachable",
        "credentials_missing",
        "rate_limited",
    }
