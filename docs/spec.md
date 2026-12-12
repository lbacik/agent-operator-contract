# Operator contract, major version 1

**Status:** final for `v1.0.0`; clarified in `v1.0.2`, `v1.2.1` and `v1.2.2`; minor version 1.1 in `v1.1.0`, 1.2 in `v1.2.0`, 1.3 in `v1.3.0` and 1.4 in `v1.4.0` (§5.2). The latest patch is `v1.4.2`. The tag `v1.0.0` carries the baseline together with the JSON Schemas, fixtures, conformance suite, shared library and `agentfleet` (adoption step 1 in [the adoption plan](./adoption-plan.md)). From `v1.0.0` on, the [JSON Schemas](../src/agent_operator_contract/schemas/) are normative for document shape and this prose is normative for semantics; where they would disagree on shape, the schema wins and the disagreement is a defect to fix in a patch release.

**Provenance.** Agreed with the owner in [What versioned operator contract and adoption plan should all four repositories implement?](https://github.com/lbacik/coding-agent/issues/192), building on [What common operator capabilities define an Agent Forge-compatible agent?](https://github.com/lbacik/coding-agent/issues/190#issuecomment-6680989084) (the capability surface) and [Where should the shared agent interface live, and what should it own?](https://github.com/lbacik/coding-agent/issues/191#issuecomment-6681592096) (the repository allocation). Source facts were read at simple-coding-agent `38aaee1`, coding-agent `9a13c34`, agent-forge `04d6eff` and agent-dashboard `b1e5ff4`.

The key words MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119. Terms in **bold capitals** are defined in [`CONTEXT.md`](../CONTEXT.md).

## Contents

1. [Roles](#1-roles)
2. [Deployment and discovery](#2-deployment-and-discovery)
3. [Invocation](#3-invocation)
4. [Reply envelope, errors and exit codes](#4-reply-envelope-errors-and-exit-codes)
5. [Versions and Operator Capabilities](#5-versions-and-operator-capabilities)
6. [Operations](#6-operations)
7. [Shared types](#7-shared-types)
8. [Operator Command semantics](#8-operator-command-semantics)
9. [Observation semantics](#9-observation-semantics)
10. [Contract Events](#10-contract-events)
11. [Attempt Archives, sealing and export](#11-attempt-archives-sealing-and-export)
12. [Stopped instances: Offline Read and Probe](#12-stopped-instances-offline-read-and-probe)
13. [Security and redaction](#13-security-and-redaction)
14. [Failure, restart and race scenarios](#14-failure-restart-and-race-scenarios)
15. [Conformance](#15-conformance)
16. [Backend mapping notes (informative)](#16-backend-mapping-notes-informative)

## 1. Roles

- **Producer:** an engine image that serves the contract through its in-container `agentctl`. Today: simple-coding-agent and coding-agent.
- **Consumer:** anything that calls a producer: `agentfleet`, agent-forge's skills (through `agentfleet`), agent-dashboard (through the shared library's client part).
- **Deployment adapter:** per-backend Forge templates that build, configure and start a producer. They are not part of the contract except for the discovery obligations in §2.

The contract normalizes only the in-container CLI: its argv, its stdout and its exit code. Everything behind it (IPC, sockets, databases, file layouts, stdout logging of the main process) is private to each producer.

## 2. Deployment and discovery

### 2.1 Discovery labels

A deployment MUST set these Docker labels on the managed service's container, through the deployment (for example Compose `labels:`), not as an image `LABEL`. Images are shared with one-off services (coding-agent runs `agent`, `validate` and `worker` from one image), and only the managed service is a **Managed Instance**.

| Label | Value | Use |
| --- | --- | --- |
| `io.github.lbacik.agent-operator.contract` | contract major, e.g. `1` | Presence makes the container a **Fleet** member. Consumers choose the protocol from it. It is a hint, not proof: compatibility is decided at runtime (§5). |
| `io.github.lbacik.agent-operator.instance` | instance name, `^[a-z0-9][a-z0-9-]{0,62}$` | Unique on the host. The address in `agentfleet <op> <instance>`. |
| `io.github.lbacik.agent-operator.exec-user` | OS user name | The user for `docker exec` and Offline Read. MUST NOT be `root`. |
| `io.github.lbacik.agent-operator.backend` | backend name, e.g. `coding-agent` | Display and deployment-adapter selection only. |

Consumers MUST ignore Compose one-off containers (`com.docker.compose.oneoff=True`) even when labelled. If two containers on a host carry the same instance name, consumers MUST refuse to address that name and report the duplicate.

Contract images MUST NOT carry the legacy `io.github.lbacik.simple-coding-agent.role` label, so a consumer that has not adopted the contract does not mistake a contract instance for a legacy one.

### 2.2 Image obligations

- The contract CLI MUST be executable at **`/usr/local/bin/agentctl`** by the exec user, also when the root filesystem is read-only.
- It MUST run without a TTY and without network access for Offline Read operations.
- Durable state MUST live on one or more Docker volumes declared by the image or deployment. Offline Read and the Probe (§12) mount all of them read-only.
- No restart policy is imposed. coding-agent keeps `restart: "no"`.
- No published port, no HTTP endpoint and no shared secret token are part of the contract.

### 2.3 Readiness

"Container running" is not readiness. A Managed Instance is **ready** when `status` answers with `instance.state` other than `starting`. A producer MUST start serving the contract right after it has parsed its configuration and acquired its volume lock, before its remaining startup checks, and MUST report the check in progress as `instance.startup_check`.

## 3. Invocation

### 3.1 Online

```text
docker exec --user <exec-user> <container> /usr/local/bin/agentctl --contract 1 <operation> [arguments]
```

No `-t`. stdin is not used. `--contract <major>` MUST be the first argument; it states the major the consumer speaks.

### 3.2 Offline

```text
docker run --rm --network none --user <exec-user> \
  --mount type=volume,src=<volume>,dst=<path>,readonly   # once per volume of the container
  --entrypoint /usr/local/bin/agentctl <image-id> --contract 1 --offline <operation> [arguments]
```

The image ID and the volume mounts are taken from `docker inspect` of the stopped container. See §12.1.

### 3.3 Time bounds

| Operation class | Producer budget | Consumer default timeout |
| --- | --- | --- |
| `identity`, `status`, `command` | answer within 3 s, also while a mutation waits on the engine's lock | 10 s |
| mutations | commit or reject within 10 s | 15 s |
| `attempts list`, `attempts show` | answer within 5 s | 15 s |
| `attempts export` | start streaming within 5 s | no total bound; 30 s without progress |
| `queue list` | answer within 20 s; when the budget runs out, answer with what was read so far and `complete: false` (§7.7) | 30 s |

A Probe (§3.4) has the `queue list` budgets. Its consumer timeout bounds the whole `docker run` call, container start included.

These consumer timeouts are defaults that a consumer MAY let the operator override per call (for example a flag or an environment variable); an override bounds one Docker call, not the whole command.

A consumer timeout is an ambiguous outcome for a mutation (§8.4).

### 3.4 Probe

Since 1.3, a stopped instance's `queue list` is read through a **Probe**:

```text
docker run --rm --user <exec-user> \
  --network <network>                                   # once per network of the stopped container
  -e <NAME>                                             # once per variable of the container's environment
  --mount type=volume,src=<volume>,dst=<path>,readonly  # once per volume, as for Offline Read
  --entrypoint /usr/local/bin/agentctl <image-id> \
  --contract 1 --probe queue list [--limit N] -- <original command arguments>
```

- Every value comes from `docker inspect` of the stopped container: the image ID, the exec user, its networks (`NetworkSettings.Networks`), its environment (`Config.Env`), its volumes and its command arguments (`Config.Cmd`). The mounts are exactly those of an Offline Read (§3.2).
- The original entrypoint is deliberately not used, because it would start the engine. `agentctl` receives the original command arguments after `--`, so the producer can read the configuration they carry.
- Environment values reach Docker only through the `docker run` process environment: the consumer sets each variable in that process's own environment and passes `-e <NAME>` without a value. A value never appears in argv (§13). A consumer MAY leave out a variable its own Docker CLI reads, such as `PATH`, `HOME`, a `DOCKER_*` name or a dynamic-loader name (`LD_*`, `DYLD_*`), so the Probe does not redirect the CLI; the Probe then runs with the image's value of that variable.
- A Probe needs Docker Engine 25 or later, which accepts several `--network` flags on `docker run`. On an older engine Docker fails with exit 125, which is already a Transport Failure (§4).

The argv grammar gains two tokens for it. `--probe` takes the place of `--offline`, right after `--contract <major>`; the two exclude each other. Under `--probe`, the first `--` that stands where an option would ends the contract argv: everything after it belongs to the producer, is passed as its original command arguments and is not validated by the contract. A flag's value of `--` stays that value. Without `--probe`, `--` is never a separator: it is `usage` unless it is a flag's value, as in 1.2. `--probe` together with `--offline` is `usage`. The Probe's obligations are in §12.2.

## 4. Reply envelope, errors and exit codes

Every operation except a successful `attempts export` writes **exactly one JSON document** followed by a newline to stdout, also for usage errors. stderr is free-form diagnostic text and MUST NOT be parsed.

```json
{"contract": "1.0", "ok": true, "result": {}}
```

```json
{"contract": "1.0", "ok": false,
 "error": {"code": "repository_mismatch", "message": "expected acme/widgets, this instance targets acme/gadgets",
           "retryable": false, "request_id": "req-3f1c9a2b7d10", "details": {}}}
```

- `contract` is the producer's `major.minor`.
- `error.code` is the machine-readable cause. `message` is for humans and MUST NOT be parsed.
- `retryable: true` means the same request (same request ID, same payload) may be sent again.
- `request_id` is present when the failed call was a mutation that carried one.
- `details` is an object of code-specific fields; consumers MUST ignore unknown keys. `contract_mismatch` MUST carry `details.supported` and `unavailable` MUST carry `details.reason`; the other codes carry `details` where this text names a key.
- `unavailable` (since 1.3) is answered only by `queue list`. A producer that cannot read the tracker MUST answer it instead of a zero Queue Count. `details.reason` is a non-empty string from an open set: this version defines `tracker_unreachable` (the tracker did not answer), `credentials_missing` (the producer has no credentials to read it) and `rate_limited` (the tracker refused the read for its rate limit). An engine MAY add a reason named `native.<name>`. A consumer MUST render a reason it does not know as unknown.

| Exit | `error.code` | Meaning | `retryable` |
| --- | --- | --- | --- |
| 0 | — | Read succeeded, or mutation committed (§8). | — |
| 1 | `rejected` | Valid operation refused in the current state. Nothing stored. | false |
| 1 | `repository_mismatch` | `--expect-repo` differs from the Target Repository. Nothing stored. | false |
| 1 | `payload_mismatch` | Request ID already used with a different payload. | false |
| 1 | `invalid_argument` | Well-formed argv, invalid value (e.g. `--after 0`, bad request ID). | false |
| 2 | `usage` | Malformed argv. | false |
| 3 | `unsupported` | Operation or capability not advertised. No request ID consumed, nothing stored. | false |
| 4 | `contract_mismatch` | Consumer's `--contract` major is not the producer's. `details.supported: [<major>]`. Nothing executed. | false |
| 5 | `not_found` | Unknown request ID, Attempt or archive path. | false |
| 6 | `agent_unreachable` | The CLI could not reach the engine process. For a mutation the outcome is **ambiguous**. | true |
| 7 | `internal` | The engine answered but could not serve the request. For a mutation, ambiguous unless `details.stored: false`. | true |
| 8 | `unavailable` | The tracker could not be read (`queue list`, §7.7). `details.reason` says why. | true |

Exit codes 125, 126 and 127 belong to Docker (daemon error, not executable, not found) and are transport failures for the consumer; for a mutation they are ambiguous. A consumer MUST decide on `error.code`, using the exit code only as a coarse class and as a fallback when stdout is not a valid envelope. A consumer MAY resend an idempotent read after a Transport Failure (a `client.exec_failed` or `client.docker_unavailable` with no producer envelope); producer envelopes, including `retryable: true` ones, are relayed, never retried by this rule. A consumer's own `client.*` envelopes carry the contract version the client speaks (see `client-envelope.schema.json`), so their `contract` can differ from the producer's.

### 4.1 Check order

A producer evaluates a call in this order and stops at the first failure: `--contract` major → argv grammar (`usage`) → capability (`unsupported`) → argument values (`invalid_argument`) → `--expect-repo` (`repository_mismatch`) → idempotency (`payload_mismatch` or replay) → state (`rejected`) → commit.

`queue list` is a read, so its order is shorter: `--contract` major → argv grammar (`usage`) → capability, or `--offline` (`unsupported`) → the `--limit` value (`invalid_argument`) → the tracker read (`unavailable`).

A Probe (§3.4) is evaluated in this order: `--contract` major → argv grammar (`usage`, including `--probe` with `--offline` and `--` without `--probe`) → mode (`unsupported` with `details.mode: "probe"` for any operation other than `queue list`) → capability (`unsupported`) → the `--limit` value (`invalid_argument`) → state (`rejected` with `details.reason: "instance_running"`) → the tracker read (`unavailable`).

## 5. Versions and Operator Capabilities

- The contract version is `major.minor`. A minor adds optional capabilities, optional fields or new error `details`; it never removes or retypes a field, never changes a meaning, and never makes an optional field required. A major is breaking.
- One exception is stated by name: 1.4 makes `identity.repository` nullable, in Offline Read mode only, for an **Unstarted Instance** (§7.1, §12.1). Under 1.3 no valid `identity` document existed for an Unstarted Instance, because its volume holds no Target Repository and the field was a required `owner/name`, so a 1.3 consumer loses nothing it could read before. A producer that answers `repository: null` reports `identity.contract.minor: 4` or later.
- A minor MAY add an error code that only the operations of a capability added in the same minor return. A consumer of an older minor classifies an unknown code as malformed, but it never calls those operations, because it does not know the capability.
- A producer serves exactly one major. A consumer MUST send `--contract <major>` on every call; a producer MUST reply `contract_mismatch` (exit 4) without executing anything when it differs.
- Consumers MUST ignore unknown fields and unknown enum values in optional fields (rendering them as "unknown"), and MUST NOT infer compatibility from the backend name, the image tag or the library version.
- `agentfleet` and the client library support majors N and N−1. With major 1 there is no N−1: the legacy `agentctl` protocol of simple-coding-agent is **not** a contract version and `agentfleet` does not speak it.

### 5.1 Operator Capabilities in major 1

The mandatory core is never listed; it is implied by the major. `identity.capabilities` lists the optional capabilities the producer supports.

| Capability | Operation | Notes |
| --- | --- | --- |
| *(core)* | `identity`, `status`, `stop`, `resume`, `command`, `attempts list`, `attempts show`, `attempts export`, Offline Read | Mandatory. |
| `stop-after` | `stop --after N` | |
| `next-issue` | `next issue N` | |
| `operator-handoff` | `handoff now` | |
| `recovery-retry` | `recovery retry <attempt>` | |
| `recovery-release` | `recovery release <attempt> --saved-at <location>` | |
| `errors-reset` | `errors reset` | |
| `pool` | — (declaration only) | Declaration only. The producer coordinates its Claims with other Managed Instances of the same Backend on its Target Repository. |
| `queue` | `queue list [--limit N]` | Since 1.3. Reads the instance's **Queue Count** and the tracker items behind it (§7.7). Online, or through a Probe of a stopped instance (§3.4, §12.2); never offline. |

A consumer SHOULD hide or refuse an operation whose capability is not advertised, before submitting it. A producer MUST still answer `unsupported` (exit 3) if one arrives.

### 5.2 Minor versions

| Minor | Tag | Changes |
| --- | --- | --- |
| 1.0 | `v1.0.0` | The major-1 baseline. |
| 1.1 | `v1.1.0` | `Budget.by_origin` (§7.2); the standard optional figures `context_threshold`, `subagents_running` and `subagents_ended` and normative definitions of the context figures (§9.2); the coding-agent mapping of the context figures (§16). |
| 1.2 | `v1.2.0` | The optional `ManifestEntry` fields `at`, `call_id`, `tool`, `origin` and `conversation` that link Tool Invocations and model outputs (§7.6); the consumer rule for pairing and ordering them (§11.1); both backends' mappings (§16). |
| 1.3 | `v1.3.0` | The optional `queue` capability and its read `queue list` with the `QueueList` result (§5.1, §6.1, §7.7); the error code `unavailable` (§4); the Probe, which reads a stopped instance's `queue list` with `--probe` and the `--` separator (§3.4, §12.2); Conformance Harness protocol 1.2 with `set-tracker` (§15.1). |
| 1.4 | `v1.4.0` | `identity.repository` is `null` in an Offline Read of an Unstarted Instance, the one retyped field §5 names (§7.1); the normative Offline Read answers for an Unstarted Instance (§12.1); Conformance Harness protocol 1.3 with `setup`'s optional `started` (§15.1). |

**Provenance of 1.1.** Agreed with the owner in [What changes in the operator contract carry the new token figures, and in which version?](https://github.com/lbacik/coding-agent/issues/560#issuecomment-7040351162). Every change adds an optional field or figure, so a 1.0 consumer reads a 1.1 producer unchanged and a 1.1 consumer reads a 1.0 producer with the new fields absent; the only removal is the backend-specific `native.context_estimate_tokens`. The §9.2 definitions match what simple-coding-agent already reports (its `context_window` is the model's window), and `context_threshold` stays optional for it.

coding-agent's figure meanings move with its 1.1 producer, through its backend mapping (§16), not through a §9.2 definition. Under 1.0 its `context_window` was the configured Context-Window Handoff threshold and its `context_used` the input plus output of the main conversation's last settled response. Under 1.1 `context_window` is the Model Context Window, the threshold the engine compares with is the new `context_threshold`, `context_used` is the size of the main conversation's next request, and `native.context_estimate_tokens` is removed. A consumer can tell the two apart by `identity.contract.minor`, but is not required to.

**Provenance of 1.2.** Agreed with the owner in [Operator contract 1.2: link tool-call artifacts in the manifest](https://github.com/lbacik/agent-operator-contract/issues/47). Before 1.2 the contract named the `tool_call`, `tool_result` and `model_output` kinds but not how they relate, so a consumer could pair a call with its result only by reverse-engineering each backend's file names or event text, which §11.1 forbids. Every change adds an optional field: a 1.1 consumer ignores the new fields (§5) and reads a 1.2 producer unchanged, and a 1.2 consumer reads a 1.0 or 1.1 producer with the fields absent and shows its artifacts unpaired. Standardising the `transcript` record shape and new Contract Events for tool calls are out of scope: the manifest is the verified source, and a consumer merges it with `events.jsonl` by time.

**Provenance of 1.3.** Agreed with the owner in [Define Queue Count for running and stopped Workers](https://github.com/lbacik/agent-orchestrator/issues/3#issuecomment-7340247532) and settled in [Operator contract 1.3: queue capability and Probe mode](https://github.com/lbacik/agent-operator-contract/issues/57); the Probe is recorded in [ADR 0008](./adr/0008-stopped-instances-are-probed-for-their-queue-with-their-network-and-environment.md). An orchestrator that keeps only a few Managed Instances running needs each instance's Queue Count, also of a stopped one, to decide which to start next, and only the engine can compute it. Every change is optional or new: a 1.2 consumer never calls `queue list`, because it does not know the `queue` capability, so it never meets `unavailable` or a Probe reply; a 1.3 consumer reads a 1.2 producer unchanged and finds `queue` not advertised, online and in an Offline Read of `identity`, so it neither sends `queue list` nor probes. A producer that predates the Probe answers `--probe` with `usage`, which carries no meaning beyond that.

**Provenance of 1.4.** Settled in [Offline Read must carry the container command so a never-started instance names its Target Repository](https://github.com/lbacik/agent-operator-contract/issues/74) and recorded in [ADR 0009](./adr/0009-an-unstarted-instance-is-read-offline-without-a-target-repository.md). Up to 1.3, `identity.repository` was a required `owner/name`, and §12.1 required the Offline Read to serve from the volume alone ([ADR 0004](./adr/0004-stopped-instances-are-read-offline-from-their-volume.md)). The volume of an Unstarted Instance holds no Target Repository, so no producer could answer validly, and a consumer lost the whole `identity`, including the `queue` capability that gates a Probe, and the offline `status`: an orchestrator never started a Managed Instance whose engine had never run. The issue's proposal to pass the container's command arguments to the Offline Read was rejected (ADR 0009). The one retyped field is the exception §5 states: a 1.3 consumer never received a valid document for an Unstarted Instance, so it loses nothing; it still reads every other 1.4 document unchanged. A 1.4 consumer reads a 1.3 producer unchanged, since `null` is only ever an addition.

**Clarified in 1.2.1.** Agreed with the owner in [State the token-bucket relationship normatively](https://github.com/lbacik/agent-operator-contract/issues/50). Before 1.2.1 §7.2 never said whether `input_tokens` includes the cache buckets, and producers read the gap both ways: one backend reported cache-inclusive input while the contract's own 1.1 fixture used disjoint values, so consumers derived different cache-hit ratios from the same spend. The clarification states the disjoint reading normatively (§7.2), defines `budget.raw_tokens` as the four token buckets summed, and defines `cache_hit_rate` from the `main` cell (§9.2). It changes no shape and no minor: `identity.contract` stays `1.2`, and a producer whose provider input is cache-inclusive subtracts the cache buckets through its backend mapping (§16).

**Corrected in 1.2.2.** Agreed with the owner in [Drop the deployment-adapter "refuse a second instance" rule from the `pool` capability](https://github.com/lbacik/agent-operator-contract/issues/53). Before 1.2.2 the `pool` row of §5.1 said that without `pool` "a deployment adapter MUST refuse a second instance for the same Target Repository on the host". The correction drops that deployment-adapter rule and defines what `pool` declares: the producer coordinates its Claims with other Managed Instances of the same Backend on its Target Repository. No producer or consumer obligation changes: `identity.contract` stays `1.2`, and the minor table above is unchanged. See [ADR 0007](./adr/0007-the-contract-does-not-limit-managed-instances-per-target-repository.md).

**Corrected in 1.4.1.** The producer suite checks that `stop --after 2` reports `remaining: 1` and `counted: 1` after the first counted Attempt finalizes and after restart (§8.3). Conformance Harness protocol 1.4 adds the optional `during-export` hold point so the suite can grow an unsealed archive within a single export (§15.1). `identity.contract` remains `1.4`. [Stop countdown correction](https://github.com/lbacik/agent-operator-contract/pull/78) · [Torn export scenario](https://github.com/lbacik/agent-operator-contract/pull/79)

**Corrected in 1.4.2.** The `stop-after-claim-sigterm` scenario keeps the real SIGTERM and fresh restart, but accepts `paused` after startup when the old process already finalized the Attempt; when `recovering` is observed it lets recovery settle with a bounded wait. Both paths check durable Intake closed, no new Claim, the same Attempt `last_finished`, and the original `stop` `completed` (§14). `identity.contract` remains `1.4`.

## 6. Operations

Every operation is `agentctl --contract 1 [--offline | --probe] <operation>`. Operations not available offline answer `unsupported` with `--offline`; under `--probe` (§3.4) every operation other than `queue list` answers `unsupported`.

### 6.1 Reads

| Operation | Offline | Result |
| --- | --- | --- |
| `identity` | yes | [`Identity`](#71-identity) |
| `status` | yes | [`StatusSnapshot`](#72-statussnapshot) |
| `command <request-id>` | yes | `{"command": CommandRecord}`; unknown ID → `not_found` |
| `attempts list [--limit N] [--before <cursor>]` | yes | `{"attempts": [AttemptSummary], "next_cursor": string\|null}`, newest first. `N` defaults to 20, maximum 100. The cursor is opaque. |
| `attempts show <attempt-id>` | yes | `{"attempt": AttemptSummary, "manifest": [ManifestEntry]}` |
| `attempts export <attempt-id> [--path <path>]...` | yes | A tar stream (§11.3). |
| `queue list [--limit N]` | no | [`QueueList`](#77-queuelist), capability `queue`. `N` defaults to 100, minimum 1, maximum 100. A stopped instance is read through a Probe (§3.4). |

### 6.2 Mutations

Every mutation requires:

- `--request-id <id>` matching `^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`, generated by the consumer **before** submission;
- `--expect-repo <owner/name>`, compared case-insensitively with the Target Repository.

| Operation | Capability | Effect |
| --- | --- | --- |
| `stop` | core | Close Intake (drain). |
| `stop --after N` | `stop-after` | Close Intake after N more Attempts with a Terminal Outcome, `1 ≤ N ≤ 999`. |
| `resume` | core | Reopen Intake; supersede a pending stop or stop plan. |
| `next issue N` | `next-issue` | One-shot priority for issue N among eligible issues. |
| `handoff now` | `operator-handoff` | Operator Handoff of the active Attempt. |
| `recovery retry <attempt-id>` | `recovery-retry` | Retry safe finalization from retained evidence. |
| `recovery release <attempt-id> --saved-at <location>` | `recovery-release` | Record where work was secured, release the issue, finalize. |
| `errors reset` | `errors-reset` | Reset the durable infrastructure-error guard. |

A successful mutation (exit 0) returns `{"command": CommandRecord, "replayed": bool}`. `replayed: true` means the request ID already existed with an identical payload and nothing new happened.

## 7. Shared types

Timestamps are RFC 3339 UTC strings with a `Z` suffix. All objects MAY gain fields in a minor version.

### 7.1 Identity

```json
{
  "backend": "coding-agent",
  "agent_version": "0.9.0",
  "contract": {"major": 1, "minor": 1},
  "repository": "acme/widgets",
  "mode": "online",
  "process_started_at": "2026-11-06T08:00:00Z",
  "capabilities": ["next-issue", "stop-after"]
}
```

`mode` is `online` or `offline`. `process_started_at` is `null` offline. `capabilities` is sorted.

`repository` is always present. It is the Target Repository, written `owner/name`, or, since 1.4, `null`:

- `null` is allowed only with `mode: "offline"`, and only for an **Unstarted Instance**: a Managed Instance whose state volume holds no Target Repository recorded by its engine (§12.1). Online, `repository` is never `null`. Offline, once the volume records a Target Repository, `repository` names it.
- A producer MUST NOT derive `repository` offline from image defaults or from anything else its engine did not record on the volume.
- A consumer MUST NOT treat `null` as a repository, for example as `--expect-repo`, and MUST NOT treat it as an error. A consumer that does not know the Target Repository does not compare Probe items with it (§7.7).

### 7.2 StatusSnapshot

```text
generated_at          timestamp           when this document was produced
identity              Identity
instance              { state, startup_check: string|null, last_halt: Halt|null, observed_at }
intake                { state: "open"|"closed", pending_stop: CommandRef|null,
                        stop_plan: { request_id, remaining: int, counted: int }|null,
                        priority: { request_id, issue: int }|null, observed_at }
current_attempt       CurrentAttempt|null       null when no Attempt is active
last_finished         AttemptSummary|null
recent_commands       [CommandRecord]           at most 20, newest last
recent_events         [ContractEvent]           at most 50, newest last, process-local
truncated             bool
```

`instance.state` is one of:

| State | Meaning |
| --- | --- |
| `starting` | Startup checks running; `startup_check` names the current one. |
| `recovering` | Finishing recorded effects of earlier Attempts, or holding a Retained Attempt for an operator decision. |
| `idle` | Intake open, no active Attempt. |
| `active` | Intake open, an Attempt is active. |
| `draining` | Intake closed, an Attempt is still active. |
| `paused` | Intake closed, no active Attempt. |
| `stopped` | Offline only: the process is not running. |

A Retained Attempt is the `current_attempt`, and its AttemptSummary (`attempts list`, `attempts show`) has `attention_required: true` and `sealed: false`.

`Halt` is `{ "reason": string, "detail": string, "at": timestamp }` with a non-empty `reason`, recorded durably by the engine before it exits and reported on the next start and offline.

`CurrentAttempt`:

```text
attempt_id            string            native, opaque
issue                 { number, title|null }
native_phase          string            engine-native phase name, displayed as-is
started_at            timestamp
last_activity_at      timestamp|null
observed_at           timestamp
budget                Budget
figures               { <name>: Figure }   optional figures, §9.2
```

`Budget`:

```text
raw_tokens            Figure (tokens)   the Attempt's input, cache-read, cache-write and output tokens summed
effective_tokens      Figure (tokens)   engine's effective accounting
enforced_tokens       "raw"|"effective"|"none"
limits                [ { name, used: Figure, limit: Figure } ]
by_origin             { <origin>: Cell }   optional, since 1.1
```

`limits[].name` is one of `raw_tokens`, `effective_tokens`, `cost_usd`, `wall_clock_seconds`, `tool_calls`, `turns`, or `native.<name>`. Only ceilings the engine enforces are listed. A named limit fixes the unit of its `used` and `limit` figures: `tokens` for `raw_tokens` and `effective_tokens`, `usd` for `cost_usd`, `seconds` for `wall_clock_seconds`, `count` for `tool_calls` and `turns`; `native.<name>` limits choose their own.

`by_origin` breaks the Attempt's spend down by **Usage Origin**. It is optional; absence means "not reported by this backend", never zero. Origin names are an open set: this version defines `main` (the main conversation), `subagent` (Sub-agent conversations) and `handoff` (Context-Window Handoff turns). A name is a non-empty string, and a consumer MUST render a name it does not know as unknown. A `Cell` holds six required Figures:

```text
input_tokens          Figure (tokens)   input neither read from nor written to the prompt cache
cache_read_tokens     Figure (tokens)   input read from the prompt cache
cache_write_tokens    Figure (tokens)   input written to the prompt cache
output_tokens         Figure (tokens)
effective_tokens      Figure (tokens)   the engine's effective accounting, as budget.effective_tokens
cost_usd              Figure (usd)
```

The four token buckets of a `Cell` are disjoint and together count every token the origin's requests and responses used: `input_tokens` is input neither read from nor written to the prompt cache, and `input_tokens` + `cache_read_tokens` + `cache_write_tokens` is the origin's whole input. A producer whose provider reports cache-inclusive input (for example LangChain `usage_metadata`, OpenAI or Gemini) MUST subtract the cache buckets before reporting: the reported `input_tokens` is the provider input minus `cache_read_tokens` minus `cache_write_tokens`. A `cache_read_tokens` larger than `input_tokens` is valid.

- The origins sum to the Attempt's totals: summed over all origins, `effective_tokens` equals `budget.effective_tokens`, `cost_usd` equals the `cost_usd` figure (§9.2) when that is reported, and each token bucket equals the Attempt's total of that bucket. `budget.raw_tokens` is the Attempt's `input_tokens`, `cache_read_tokens`, `cache_write_tokens` and `output_tokens` totals summed, whether or not `by_origin` is reported. The sums hold where every figure involved has a value; an `unavailable` figure is never counted as zero.
- A worst-case charge (for example for a response that reported no usage) makes that origin's figures `estimated`, with a `reason` saying they are an upper bound.
- Spend the engine did not record is never reported as zero: such a cell has its figures `unavailable`, with a `reason` such as "not recorded".
- The breakdown is per Attempt only; the contract has no per-step, per-Sub-agent or per-response spend.

### 7.3 Figure

```json
{"value": 1834221, "unit": "tokens", "basis": "measured"}
{"value": null, "unit": "ratio", "basis": "not_applicable", "reason": "backend has no prompt cache metric"}
```

- `unit`: `tokens`, `usd`, `seconds`, `count` or `ratio` (0 to 1).
- `basis`: `measured`, `estimated`, `configured`, `assumed`, `unavailable` or `not_applicable`. With `unavailable` and `not_applicable`, `value` MUST be `null`; with any other basis it MUST NOT be `null`.
- `reason`: optional human text.

### 7.4 AttemptSummary

```text
attempt_id            string
issue                 { number, title|null }
started_at            timestamp
finished_at           timestamp|null
lifecycle_state       string            native (e.g. "finished", "released")
outcome               { native: string, reason: string|null, label: string }|null
delivery              { pull_request: { number, url }|null }|null
attention_required    bool              work retained or a human decision pending
sealed                bool
sealed_at             timestamp|null
```

`delivery` is `null` when nothing was delivered; `delivery.pull_request` is `null` when the delivery has no pull request (a minor may add other delivery kinds). There is no shared outcome enum. `outcome.label` is a backend-supplied display text. Consumers use `outcome`, `delivery` and `attention_required` for display and alerting only, never to drive behavior.

### 7.5 CommandRecord

```text
request_id            string
sequence              int               per-volume, strictly increasing in commit order
kind                  "stop"|"stop_after"|"resume"|"next_issue"|"handoff"
                      |"recovery_retry"|"recovery_release"|"errors_reset"
arguments             object            kind-specific, see below
repository            string
acknowledgement       "accepted"|"completed"|"superseded"|"not_fulfilled"
detail                string            human-readable effect or reason, single line
created_at            timestamp
updated_at            timestamp
```

`arguments` is the command's idempotency payload. Its required keys depend on `kind`:

| `kind` | `arguments` |
| --- | --- |
| `stop`, `resume`, `handoff`, `errors_reset` | `{}` |
| `stop_after` | `{"after": int}`, `1 ≤ after ≤ 999` |
| `next_issue` | `{"issue": int}`, `issue ≥ 1` |
| `recovery_retry` | `{"attempt_id": string}` |
| `recovery_release` | `{"attempt_id": string, "saved_at": string}` |

`CommandRef` is `{ "request_id", "sequence" }`.

### 7.6 ManifestEntry

```text
path                  relative POSIX path, no ".." segment, no leading "/"
kind                  "events"|"transcript"|"tool_call"|"tool_result"|"model_output"
                      |"command_output"|"record"|"other"
media_type            e.g. "application/x-ndjson", "application/json", "text/plain"
size                  int, bytes
sha256                lowercase hex
at                    timestamp         optional, since 1.2: when the engine wrote the artifact
call_id               string            optional, since 1.2: opaque, non-empty; the same on a
                                        Tool Invocation's call and result
tool                  string            optional, since 1.2: non-empty, the tool's name as the
                                        engine calls it
origin                string            optional, since 1.2: a Usage Origin name (§7.2)
conversation          string            optional, since 1.2: opaque, non-empty label grouping the
                                        artifacts of one model conversation (e.g. a Sub-agent's)
```

The optional fields link the artifacts of a **Tool Invocation** and the model outputs around it:

- `at`, `origin` and `conversation` MAY appear on `tool_call`, `tool_result` and `model_output` entries. `call_id` and `tool` MAY appear only on `tool_call` and `tool_result` entries.
- A `tool_call` and a `tool_result` with the same `call_id` are the call and the result of one Tool Invocation. At most one `tool_call` and at most one `tool_result` in an Attempt's manifest carry a given `call_id`.
- In a Sealed archive, a `tool_result` with a `call_id` MUST have a `tool_call` with the same `call_id`. A Sealed archive MAY hold a call without a result (an interrupted call); an unsealed archive MAY also hold a call whose result is not written yet. The rule applies to the whole manifest: an export with `--path` (§11.3) lists only the named files and may name a result without its call.
- `origin` names are the open set of §7.2: a consumer MUST render a name it does not know as unknown. `conversation` labels are opaque and compared only for equality within one Attempt; this version defines none.
- A backend that records tool calls SHOULD archive each Tool Invocation as a `tool_call` and a `tool_result` entry carrying `at`, `call_id` and `tool`.

JSON Schema cannot express the two rules across entries (one `call_id` per kind, and a Sealed result's call). The [schemas](../src/agent_operator_contract/schemas/) check each entry; `agent_operator_contract.documents` checks both.

### 7.7 QueueList

Since 1.3, the result of `queue list` (capability `queue`):

```text
items                 [QueueItem]       at most N (--limit, default 100)
count                 Figure (count)    the Queue Count, basis "measured"
complete              bool              false when the producer did not see the whole tracker
observed_at           timestamp         when the tracker was read
```

`QueueItem`:

```text
repository            string            owner/name, the Target Repository
kind                  "issue"|"pull_request"
number                int               ≥ 1, the item's number in the tracker
lane                  string            non-empty, backend-native and opaque
```

```json
{"items": [{"repository": "acme/widgets", "kind": "issue", "number": 42, "lane": "sweep"},
           {"repository": "acme/widgets", "kind": "pull_request", "number": 51, "lane": "relay"}],
 "count": {"value": 2, "unit": "count", "basis": "measured"},
 "complete": true,
 "observed_at": "2026-11-06T09:12:03Z"}
```

- `count` is the instance's **Queue Count**: the number of tracker items on which it would now open a new Claim under its own eligibility rules, across every way its engine reaches a Claim. Its unit is `count` and its basis `measured`; its value is a whole number.
- `count` counts each item's own eligibility only. It ignores Intake, `next issue` and everything else that blocks every Claim of the instance: a Retained Attempt, the infrastructure-error guard and a Halt. It excludes the items held by the active Attempt or by a Retained Attempt.
- `--limit N` caps only `items`, never `count`. `items` holds items that `count` counts, so it is never longer than `count`; a consumer sees a truncated list as fewer `items` than `count`.
- `complete: false` means only that the producer did not see the whole tracker: the tracker's pagination was cut, or the read ran out of its 20 s budget (§3.3). `count` is then a lower bound: it counts what was seen, and `items` holds what was seen, still at most N. `complete: true` means the producer read the whole tracker.
- `items` SHOULD be in the order in which the engine would open Claims. The order is not a promise about the next Claim.
- `repository` MUST equal the Target Repository, compared case-insensitively.
- `lane` names the way the engine reaches a Claim on the item (for example coding-agent's `sweep`, `pickup`, `relay` or `resume`). It is backend-native and opaque, for display only like `native_phase`, and carries no `native.` prefix. Consumers MUST NOT drive behavior from it.
- A tracker that cannot be read is `unavailable` (§4), never a zero `count`. An unknown Queue Count is never zero.
- `queue list` has no side effects: it takes no engine lock, writes nothing, opens no Claim and does not serialize with the Claim boundary, so a Claim may open or close while it reads. It is the only read allowed tracker network I/O. The §9.1 rule for `identity`, `status` and `command` is unchanged.
- `queue list` is not available offline: with `--offline` it answers `unsupported` (§6). A stopped instance's `queue list` is read through a Probe (§3.4, §12.2), which answers with the same `QueueList`.

JSON Schema cannot express that `items` is never longer than `count`. The [`queue-list` schema](../src/agent_operator_contract/schemas/queue-list.schema.json) checks the shape; `agent_operator_contract.documents` also checks the length, and a consumer that knows the Target Repository compares each `repository` with it.

## 8. Operator Command semantics

### 8.1 Guarantees

- **Durable request ID.** A committed command is stored on the state volume for the volume's lifetime and is never deleted, so a retried ID can never execute twice.
- **Idempotency.** The canonical payload is `kind` plus `arguments`; `--expect-repo` is not part of it. The same ID with the same payload returns the stored record (`replayed: true`). The same ID with a different payload is `payload_mismatch`.
- **Order.** Commands are committed in `sequence` order.
- **Success means committed.** Exit 0 means the command is durably recorded. Its effect may still be pending (`accepted`).
- **Wrong-instance guard.** `--expect-repo` is required on every mutation, including recovery and error reset.
- **Every command reaches a final acknowledgement** (`completed`, `superseded` or `not_fulfilled`). No restart leaves a command `accepted` forever.

### 8.2 Acknowledgement transitions

```text
commit ──► accepted ──► completed
   │           ├──────► superseded
   │           └──────► not_fulfilled
   └──► completed | not_fulfilled      (effect decided at commit time)
```

Supersession: a newer `stop`, `stop --after` or `resume` supersedes a pending one of the others; a newer `stop --after` supersedes the previous plan; a newer `next issue` supersedes the previous priority.

### 8.3 Per-command semantics

- **`stop`** serializes with the Claim boundary. Committed before it: no Claim opens and the command is `completed` immediately. Committed after it: `accepted`; the active Attempt ends normally and the command becomes `completed` only when that Attempt reaches its engine's final lifecycle state (the archive need not be Sealed yet). Recording an outcome is not enough. Stop never interrupts model work and is never an alias of SIGTERM or `docker stop`.
- **Intake is durable.** It persists across process and container restarts. A fresh volume starts with Intake open. A drain interrupted by a restart still holds after startup. Commands committed during `starting` or `recovering` apply at the first Claim boundary, so a stop issued during startup prevents the first Claim.
- **`resume`** only reopens closed Intake and supersedes a pending stop or stop plan. It never starts a process and never resumes interrupted work. Starting a stopped container is a deployment action, not a command.
- **`stop --after N`** counts fully finalized Attempts that have a Terminal Outcome, the active one first. A Claim released before confirmation does not count. The counter is durable. The command is `completed` when Intake closes.
- **`next issue N`** is a one-shot priority among already eligible issues. Eligibility is checked at commit (`rejected` if the issue is plainly ineligible) and again at the Claim boundary. It never bypasses selection labels, assignees, blockers or delivery guards and never reopens Intake. Ineligible at Claim: `not_fulfilled`, and normal selection proceeds.
- **`handoff now`** is `completed` only when publication, issue release and cleanup have finished durably; otherwise `not_fulfilled`, and the partial work is kept, as a Retained Attempt or in the finalized Attempt.
- **Recovery family.** `recovery retry` and `recovery release` act only on a Retained Attempt. On an active Attempt both answer `rejected` and store nothing. On a finalized Attempt, `recovery release` answers `rejected` and `recovery retry` is a no-op `completed` that changes nothing. An unknown Attempt ID is `not_found` for both. No Claim opens while a Retained Attempt exists.
- **`recovery retry`** retries safe finalization from retained evidence only. It never reruns the model or recomputes a recorded verdict.
- **`recovery release`** records `--saved-at`, releases the issue and finalizes. No automatic requeue.
- **`errors reset`** resets the durable infrastructure-error guard of a live process. It answers `rejected` while the guard is clear.

### 8.4 Ambiguous outcomes

`agent_unreachable`, `internal` (unless `details.stored: false`), a consumer timeout and Docker exit codes 125–127 leave a mutation's outcome unknown. The consumer MUST retry with the **same request ID and payload**; `agentfleet` does so within one invocation, then prints the request ID so the operator can use `command <request-id>`. A consumer MUST NOT generate a new request ID for an ambiguous retry.

## 9. Observation semantics

### 9.1 Rules

- **Unknown is never zero.** A value the engine does not know is `unavailable`; a concept the backend lacks is `not_applicable`. Internal zero defaults MUST NOT surface as `measured` zeros.
- **Required figures** (`budget.raw_tokens`, `budget.effective_tokens`, every listed `limits[]` entry) are always present with an explicit basis. **Optional figures** may be absent; absence means "not reported by this backend", never zero.
- **Clocks.** `generated_at` (document produced), `identity.process_started_at` (process start) and each section's `observed_at` (when that section's data was last read) are distinct. A consumer judges freshness per section. There is no `sequence` counter: it measured serving, not progress.
- **Bounds.** A Status Snapshot is at most 256 KiB. Over the bound the producer drops the oldest `recent_events` first, then optional figures, then the oldest `recent_commands`, and sets `truncated: true`.
- **Responsiveness.** `identity`, `status` and `command` MUST answer within their budget while a mutation waits on the engine's lock, and MUST NOT perform network, git or provider I/O. A producer serves prepared state.

### 9.2 Optional figures

| Name | Unit | Notes |
| --- | --- | --- |
| `cost_usd` | usd | Basis `estimated` when computed from configured prices. |
| `cache_hit_rate` | ratio | Main conversation only: `cache_read_tokens / (input_tokens + cache_read_tokens + cache_write_tokens)` of the `main` cell. |
| `context_used`, `context_peak`, `context_window` | tokens | Defined below. |
| `context_threshold` | tokens | Since 1.1. Basis `configured`. Defined below. |
| `turns` | count | Model turns; tool calls are not turns. |
| `tool_calls` | count | |
| `continuations` | count | Engine-native context continuations. |
| `review_seats_running` | count | Engine-native review participants; not generic sub-agents. |
| `subagents_running` | count | Since 1.1. Sub-agents of the Attempt running now. |
| `subagents_ended` | count | Since 1.1. Sub-agents of the Attempt that have ended. |
| `elapsed_seconds` | seconds | |
| `native.<name>` | any | Backend-specific; consumers may ignore. |

The context figures are defined as follows (normative since 1.1):

- **`context_window`:** the largest request the model accepts; a request and its response share it.
- **`context_threshold`:** the main conversation's context size at which the engine stops growing it (for example by a handoff, a compaction or ending the step); the value compared with `context_used`.
- **`context_used`:** the main conversation's context size. Where `context_threshold` is reported, `context_used` MUST be exactly the value the engine compares with it.
- **`context_peak`:** the largest `context_used` over the Attempt.

The Figure Basis enum is unchanged; 1.1 adds no basis value.

## 10. Contract Events

A Contract Event is `{ "at", "level", "event", "attempt_id"?, "phase"?, "text" }` with `level` in `debug|info|warning|error` and `text` at most 300 characters, redacted.

| Event | When | Extra fields |
| --- | --- | --- |
| `process_started` | Process start, before startup checks | `agent_version` |
| `startup_check` | Each startup check begins or ends | `check`, `result: started\|ok\|skipped\|failed` |
| `ready` | First state other than `starting` | |
| `halted` | Engine decides to exit (recorded before exit) | `reason` (non-empty, as in `Halt`) |
| `claim_opened` | A Claim opens | `attempt_id`, `issue` |
| `phase_changed` | Native phase changes | `attempt_id`, `phase` |
| `outcome_recorded` | Engine records the Attempt's outcome | `attempt_id`, `outcome`, `reason` (string or `null`) |
| `attempt_finished` | Attempt reaches its final lifecycle state with an outcome | `attempt_id` |
| `attempt_released` | Attempt ends without a Terminal Outcome | `attempt_id` |
| `sealed` | Attempt Archive becomes Sealed | `attempt_id` |
| `command_accepted` | A command is committed | `request_id`, `kind`, `acknowledgement` |
| `command_resolved` | A command reaches a final acknowledgement | `request_id`, `acknowledgement` |

Native events MUST use the `native.` prefix; consumers MAY ignore them. `status.recent_events` holds the newest 50 events of the current process. Each Attempt Archive holds that Attempt's events in `events.jsonl`. The main process's container stdout is not part of the contract.

## 11. Attempt Archives, sealing and export

### 11.1 Contents

- `events.jsonl` (kind `events`) is required in every Attempt Archive.
- Every other artifact is backend-defined and described by its `kind` and `media_type`. Consumers render by `kind` and `media_type`, never by backend-specific file names.
- Consumers pair a `tool_call` with its `tool_result` only by `call_id`, and order artifacts by `at`, ties broken by `path` (§7.6). They MUST NOT pair by file name or by the text of an event. When the fields are absent, as from a 1.0 or 1.1 producer, the consumer shows the artifacts unpaired.
- The manifest MUST NOT include private engine state: databases, credentials, checkpoints, configuration containing secrets, raw unredacted transcripts.
- An Attempt is listed as soon as its Claim opens.

### 11.2 Sealed

An archive is **Sealed** when its evidence set is complete and immutable: the Attempt reached its final lifecycle state and every artifact and metadata backfill the engine will ever write for it is written. After sealing, the manifest and every file are immutable; `sealed_at` is set once.

- Consumers MUST cache only Sealed archives, keyed by (instance, backend, repository, attempt ID) and verified by `sha256`.
- An unsealed archive (`sealed: false`) MAY be read, including the active Attempt's, but is a moving snapshot.
- Recording an outcome is not sealing. A consumer MUST NOT treat the presence of an outcome as finality.

### 11.3 Export

`attempts export` is the only operation whose successful stdout is not a JSON envelope.

- The stream is an uncompressed POSIX tar (pax). Its first member is `manifest.json`: `{"contract": "1.0", "attempt": AttemptSummary, "files": [ManifestEntry]}`, where `contract` is the producer's `major.minor`. The files follow under their manifest paths.
- With `--path`, only the named files are exported, and `files` lists only those. An unknown path is `not_found` before streaming starts.
- An error detected before streaming starts produces the JSON envelope and a non-zero exit. A non-zero exit after streaming started means the consumer MUST discard the output.
- A file whose content does not match its manifest `sha256` (possible only for an unsealed archive) MUST be treated by the consumer as a torn read and fetched again.

## 12. Stopped instances: Offline Read and Probe

A stopped Managed Instance remains observable without starting its engine, which would resume work. An Offline Read serves the read-only part of the contract from its volume with no network; a Probe reads only its Queue Count, with its network and environment.

### 12.1 Offline Read

- The consumer MUST check `docker inspect` that the container is not running, then runs the image with every volume of the container mounted read-only and with no network (§3.2).
- The producer MUST serve `identity`, `status` (with `instance.state: "stopped"`, `last_halt`, `last_finished`, `recent_commands`), `command`, `attempts list`, `attempts show` and `attempts export` from the volume alone, without taking the volume lock and without writing anything.
- If the producer detects a live engine holding the volume, it MUST answer `rejected` with `details.reason: "instance_running"`.
- Mutations and `queue list` answer `unsupported` offline.
- `recent_events` offline MAY be empty; the per-Attempt `events.jsonl` remains available.

Since 1.4, an Offline Read of an **Unstarted Instance**, a Managed Instance whose state volume holds no Target Repository recorded by its engine (the engine has never run on it, or stopped before recording one), answers as follows. Everything comes from the image or is empty; the producer reports `identity.contract.minor: 4` or later.

- `identity`: `backend` and `agent_version` from the image, `mode: "offline"`, `process_started_at: null` and `repository: null` (§7.1). `capabilities` are those the producer would advertise online, leaving out any that depend on configuration it cannot read offline.
- `status`: `instance.state: "stopped"`, `startup_check: null` and `last_halt: null`; `intake.state: "open"` with `pending_stop`, `stop_plan` and `priority` all `null`; `current_attempt: null`, `last_finished: null`, `recent_commands: []`, `recent_events: []` and `truncated: false`. Its `identity` is the one above.
- `attempts list`: `{"attempts": [], "next_cursor": null}`.
- `command <request-id>`, `attempts show` and `attempts export`: `not_found`.

Once the engine has started and recorded its Target Repository, the instance is no longer an Unstarted Instance: online, and offline after it stops, `repository` names it.

### 12.2 Probe

Since 1.3, a stopped instance's `queue list` is read through a Probe (§3.4), in a throwaway container of the same image with the container's network, environment and command arguments.

- **Consumer.** The consumer MUST check with `docker inspect`, right before it runs the Probe, that the container is not running, and MUST NOT probe a container that is running or whose state it cannot read. It first reads `identity` through an Offline Read (§12.1) and probes only when `identity.capabilities` lists `queue`. A producer that predates `--probe` answers `usage`, which carries no meaning beyond that. An Unstarted Instance is probed like any other stopped instance: its `identity.repository` is `null` (§7.1), so the consumer does not compare the Probe's items with it (§7.7).
- **Producer.** In Probe mode the producer MUST take no volume lock, write nothing, open no Claim and need no model credentials. It answers only `queue list`, with the same `QueueList` it would answer online from the same volume and tracker (§7.7); every other operation answers `unsupported` with `details.mode: "probe"`. A tracker it cannot read is `unavailable`, never a zero `count`. If it detects a live engine holding the volume, it MUST answer `rejected` with `details.reason: "instance_running"`.
- `identity.mode` is unchanged: it stays `online` or `offline`, and a Probe never serves `identity`.

## 13. Security and redaction

- Producers own redaction. No reply, Contract Event, manifest or exported file may contain credentials, tokens, private keys or secret configuration values.
- The exec user MUST NOT be root. The contract requires no published port and no network listener; private IPC MUST be accessible only to the exec user (for example a 0700 directory with a 0600 socket).
- Offline Read runs with `--network none` and read-only mounts.
- A Probe (§3.4) runs with the instance's network and environment, including its tracker credentials. Its volumes are mounted read-only and it writes nothing. Its reply is redacted like every other reply. Offline Read stays `--network none`; a consumer never widens it.
- The consumer passes the Probe's environment values only through the `docker run` process environment (`-e <NAME>` without a value), never in argv.
- `--saved-at` is stored and echoed; operators pass a location, never a credential.
- Consumers MUST NOT pass secrets through argv.

## 14. Failure, restart and race scenarios

Each row is a conformance scenario (§15).

| Scenario | Required behavior |
| --- | --- |
| Mutation commits, the process dies before replying | Consumer sees `agent_unreachable` or a transport error, retries with the same ID after restart, gets the stored record with `replayed: true`; one effect only. |
| Same request ID, different payload | `payload_mismatch`, nothing stored. |
| `stop` before the Claim boundary, then a crash | After restart Intake is still closed, no Claim opens, the command is `completed`. |
| `stop` after the Claim boundary, then SIGTERM | The Attempt is interrupted; the old process may finalize it before exiting, or recovery at the next start settles any remaining recorded effects; either way the Attempt reaches its final lifecycle state, Intake stays closed with no new Claim, and the stop becomes `completed`. |
| `stop` during `starting` | The first Claim never opens. |
| `resume` while a stop is `accepted` | The stop becomes `superseded`; Intake stays open. |
| `next issue N` committed, restart before Claim | The priority still applies; eligibility is re-checked at Claim; ineligible → `not_fulfilled`. |
| `stop --after N` in progress, restart | The counter survives and continues. |
| `handoff now` in progress, crash | `not_fulfilled`, partial work retained. |
| Unadvertised capability invoked | `unsupported`, exit 3, the request ID is not consumed and may be reused for a supported operation. |
| `--contract 2` against a major-1 producer | `contract_mismatch`, exit 4, nothing executed. |
| Wrong `--expect-repo` on any mutation | `repository_mismatch`, nothing stored. |
| Status during a long-held engine lock | Answers within 3 s with the last prepared state and older `observed_at`. |
| Outcome recorded, finalization still writing | `sealed: false`; consumers do not cache; `sealed` event follows. |
| Export of an unsealed archive while a file grows | The torn read is detected by a size or `sha256` mismatch. |
| Halt (process exit by engine decision) | `halted` event recorded; Offline Read and the next start report `last_halt`. |
| Offline Read while the container is running | Consumer refuses; producer answers `rejected` / `instance_running` if reached. |
| Finalization fails at its boundary | The Attempt becomes a Retained Attempt in `current_attempt`; `instance.state` is `recovering`; no Claim opens until `recovery retry` or `recovery release`; neither changes the recorded verdict. |
| Publication effect pending at restart | Recovery finishes it before new Claims; `instance.state` is `recovering` meanwhile; no command changes a recorded verdict. |
| `queue list` while an Attempt holds a Claim or Intake is closed | The item held by the Attempt is not counted or listed; closing Intake leaves `count` unchanged. |
| Tracker unreadable during `queue list` | `unavailable` (exit 8, retryable) with `details.reason`; never a zero `count`. |
| Tracker read cut short | `complete: false`; `count` is a lower bound and `items` holds what was seen. |
| Probe of a stopped instance | `queue list` through a Probe answers the same `items` and Queue Count as online before the stop. |
| Probe of any operation other than `queue list` | `unsupported` with `details.mode: "probe"`, exit 3, nothing executed. |
| Probe while the container is running | Consumer refuses; producer answers `rejected` / `instance_running` if reached. |
| Probe of a stopped instance, then its state volume | The state volume is unchanged: the Probe took no lock and wrote nothing. |
| Offline Read of an Unstarted Instance | `identity` answers `repository: null` with `mode: "offline"`; `status`, `attempts list`, `command`, `attempts show` and `attempts export` give the answers of §12.1. |
| Probe of an Unstarted Instance | `queue list` through a Probe answers as for any stopped instance; the state volume is unchanged. |
| Unstarted Instance, then its first start | Online `identity` names the configured Target Repository. |

## 15. Conformance

A producer or consumer is compatible when it passes the conformance suite of the tag it pins, whether or not it uses the shared library.

- **Producer suite.** Black-box scenarios run against a producer container, shipped as `python -m agent_operator_contract.producer_suite --harness <harness>`. Each engine supplies a **Conformance Harness** that drives its own fakes (provider, GitHub) and its own container through the control API in §15.1: make an issue eligible, hold an Attempt at a named point, finish an Attempt with a given native outcome, crash the process, stop the container, make the tracker unreadable, and the rest. The suite covers every row of §14, every operation in §6 including `unsupported` for each unadvertised capability, Offline Read and the Probe, and validates every reply against the JSON Schemas. Each scenario has a stable identifier and reports `PASS`, `FAIL` or `NOT RUN` with a reason; a scenario that needs an unadvertised capability or an `unsupported` harness verb does not run. `--capabilities` selects the capabilities requested at `setup`. `--expect-fail <id>` lists a known failure: it does not fail the run while it fails, and fails the run once it passes. `--require-all` makes a scenario that does not run fail the run. The Unstarted Instance scenarios run last, on a second instance that `setup` creates with `started: false` after the first is torn down; a harness that answers `unsupported` to it makes them not run.
- **Consumer suite.** Recorded fixtures `{argv, exit_code, stdout, stderr}` (see [`fixtures/agentctl/`](../src/agent_operator_contract/fixtures/agentctl/), shipped as package data so consumers load them from the installed package) and a fake `agentctl` that replays them. A consumer passes when it classifies every fixture correctly: success, replay, rejection, `unsupported`, contract mismatch, not found, ambiguous outcome, malformed stdout. The expected classification of each fixture is recorded in the `index.json` next to them.
- **Coverage gates.** This repository's CI keeps both suites complete: every `error.code` and every exit code of §4 appears in at least one fixture; every `instance.state` has a Status Snapshot fixture; every row of §14 and every operation of §6 maps to a producer scenario; and the producer suite passes against the stub producer in this repository with every capability advertised, `--require-all` and no expected failures.
- Engines and consumers run both from the same pinned tag in their own CI, without copying fixtures.

### 15.1 Conformance harness protocol

Each engine supplies a **Conformance Harness**: an executable that runs on the host, outside the production image, and steers one Managed Instance through the failure and race scenarios of §14. The harness drives the engine's own fakes (provider, GitHub) and its own container; the suite never touches them directly. The harness is language-neutral and imports no code from this repository.

#### Invocation

```text
<harness> <verb> '<request-json>'
```

- `<verb>` is one of the sixteen verbs below.
- `<request-json>` is an object `{"verb": "<verb>", "params": {...}}`: the verb repeated from argv plus the verb's parameters. The argv verb and the document verb MUST agree; a mismatch is a usage error.
- Every invocation writes exactly one JSON document followed by a newline to stdout, also for usage errors. stderr is free-form diagnostics and MUST NOT be parsed.
- Exit codes mirror the contract's classes: `0` for `ok:true`, `1` for `failed`, `2` for `usage`, `3` for `unsupported`.

```json
{"harness": "1.4", "verb": "hold", "ok": true,
 "result": {"point": "before-claim", "attempt_id": null}}
```

```json
{"harness": "1.4", "verb": "hold", "ok": false,
 "error": {"code": "unsupported", "message": "this engine cannot pause after the outcome is recorded",
           "details": {"what": "hold-point", "name": "after-outcome"}}}
```

- `harness` is the harness protocol's `major.minor`, currently `1.4`. Version 1.2 adds the verb `set-tracker` and the `unsupported` value `tracker-state`; version 1.3 adds `setup`'s optional parameter `started` and the `unsupported` value `parameter`; version 1.4 adds the `hold` point `during-export`. A minor adds verbs, hold points, or optional parameters; it never removes or retypes a field, never changes a meaning, and never makes an optional parameter required.
- `verb` echoes the invoked verb. It is absent only when the invocation named no verb; a `usage` reply to an unknown verb echoes it as given.
- The request and reply shapes below are described in prose; [`harness-request.schema.json`](../src/agent_operator_contract/schemas/harness-request.schema.json) and [`harness-reply.schema.json`](../src/agent_operator_contract/schemas/harness-reply.schema.json) are their normative machine-readable form. The examples under [`fixtures/harness/`](../src/agent_operator_contract/fixtures/harness/) and the negatives under [`fixtures/negative/`](../src/agent_operator_contract/fixtures/negative/) (`harness-request-*`, `harness-reply-*`) are checked against both the schemas and the shared library in CI, like the other documents.
- Requests are strict and replies are lenient: a harness MUST reject unknown parameters with `usage`, so suite typos fail loudly, while the suite MUST ignore unknown `result` and `details` keys, so a minor can add fields.

#### Errors

| Exit | `error.code` | Meaning |
| --- | --- | --- |
| 1 | `failed` | The harness could not perform the action: no current instance, no active Attempt, the engine already stopped. |
| 2 | `usage` | Malformed invocation: no verb, an unknown verb, an argv/document verb mismatch, unparsable JSON, parameters that fail the request schema. Nothing was steered. |
| 3 | `unsupported` | The engine cannot do this. |

An `unsupported` reply MUST name what is not supported in `details`: `details.what` is one of `verb`, `hold-point`, `crash-point`, `native-outcome`, `capability`, `tracker-state` or `parameter` (an optional parameter the harness cannot honour), and `details.name` is the unsupported value, or the parameter's name for `parameter`. A harness MAY list what it does support under further `details` keys. A scenario that depends on an `unsupported` answer is reported as not run, never as passed. `failed` and `usage` fail the scenario: they mean the harness or the suite is broken, not that the engine lacks a feature.

#### Verbs

The harness manages one current instance: `setup` fails with `failed` while one exists, so the suite calls `teardown` before the next `setup`. `teardown` removes the container and its fresh state volume; `{removed: false}` means there was nothing to remove.

| Verb | `params` | Successful `result` |
| --- | --- | --- |
| `setup` | `{repository, capabilities?, config?, started?}` | `{container, image, volumes: [{name, path}], exec_user, repository, capabilities}` |
| `teardown` | `{}` | `{removed}` |
| `set-issue` | `{issue, eligible, title?}` | `{issue, eligible}` |
| `hold` | `{point, phase?, scope?}` | `{point, attempt_id}` |
| `release` | `{}` | `{released}` |
| `finish-attempt` | `{native_outcome, reason?}` (`reason` may be `null`) | `{attempt_id, native_outcome}` |
| `hold-lock` | `{duration_ms}` | `{held_ms}` |
| `crash` | `{point}` | `{point}` |
| `terminate` | `{}` | `{signal: "SIGTERM"}` |
| `stop-container` | `{}` | `{running: false}` |
| `start-container` | `{}` | `{running: true}` |
| `halt` | `{reason, detail?}` | `{reason}` |
| `grow-archive` | `{attempt_id?, append_bytes}` (`attempt_id` may be `null`) | `{path, appended_bytes}` |
| `defer-publication` | `{}` | `{armed: true}` |
| `fail-finalization` | `{}` | `{armed: true}` |
| `set-tracker` | `{state, reason?}` | `{state}` |

- **`setup`** creates a fresh state volume and, unless `started` is `false`, starts the instance from the engine's image with its fakes: no active Attempt, Intake open. It reports the six discovery facts: the container (name or ID), the image ID (as used for Offline Read), every volume as `{name, path}` with the in-container mount path, the exec user (never `root`), the Target Repository, and the advertised Operator Capabilities. `capabilities` asks the harness to enable that subset when the engine can toggle capabilities; an engine-fixed set is reported as-is. A request the harness cannot honour answers `unsupported` with `details.what: "capability"`. `config` carries opaque engine knobs; only `native.*` keys are allowed. `started` (since 1.3) defaults to `true`. With `started: false` the harness creates the container and its fresh state volume without ever starting the engine, an **Unstarted Instance** (§12.1), and reports the same discovery facts; `repository` is the one the instance is configured with. A harness that cannot honour it answers `unsupported` with `details.what: "parameter"` and `details.name: "started"`, and the scenarios that depend on it do not run. `start-container` then starts the engine for the first time.
- **`set-issue`** marks the fake issue `issue` (an integer `>= 1`) eligible or ineligible for selection. `title` is display text. An eligible issue that no active or Retained Attempt holds is counted and listed by `queue list` (§7.7).
- **`hold`** pauses the next or the active Attempt at `point`. `scope` selects which: `next` holds the next Attempt even when one is active, `active` requires one (else `failed`); the default holds the active Attempt when one exists, else the next. The reply's `attempt_id` is the held Attempt, or null when the hold is armed for an Attempt that does not exist yet. At `during-export` the hold pauses the selected Attempt's next `attempts export` mid-stream (after `manifest.json`) instead of pausing Attempt progress.

  | `point` | Meaning |
  | --- | --- |
  | `before-claim` | The next Claim boundary does not open while held. |
  | `after-claim` | The Attempt opens, then pauses immediately after the Claim. |
  | `native-phase` | Pauses when the active Attempt enters the native phase `phase` (required; allowed only at this point). |
  | `after-outcome` | Pauses after the outcome is recorded but before finalization completes; the archive stays unsealed. |
  | `during-export` | Pauses the next `attempts export` after its manifest is determined but before file entries are read, until `release` (since harness 1.4). The producer signals the snapshot with a single `export-manifest-ready` line on stderr. |

- **`release`** clears the hold; a paused Attempt or a paused export resumes. `{released: false}` means nothing was held.

  Claim timing is an obligation on the suite, not on the harness. The suite expects a new Claim only after `set-issue` marks an issue eligible and a `release` follows; it never assumes that a Claim opens between two other verbs or on a bare `status` read. When it checks that no Claim opens while a Retained Attempt exists, it likewise calls `release` first, so the engine has its chance to claim. The suite never relies on `set-issue` opening a Claim before the next verb, so a scenario may arm a `hold` or a `halt` right after it. A harness may still let its engine claim earlier on its own schedule, for example on a `status` read, as the stub producer in this repository does.
- **`finish-attempt`** drives the active Attempt to completion through the engine's normal finalization with the given native outcome, recording `reason` alongside it when given. An outcome the engine has no notion of answers `unsupported` with `details.what: "native-outcome"`. No active Attempt is `failed`.
- **`hold-lock`** blocks while holding the engine's lock for `duration_ms` (1 to 60000). The suite calls `status` concurrently; the producer MUST still answer within its 3 s budget (§3.3). The reply carries the actual `held_ms`.
- **`crash`** kills the engine process with SIGKILL.

  | `point` | Meaning |
  | --- | --- |
  | `now` | Crash at once. |
  | `between-commit-and-reply` | One-shot: the next committed mutation stays durable, then the process dies before replying. |
  | `before-claim`, `after-claim` | One-shot: die when the engine next reaches that point. |
  | `during-finalization` | One-shot: die in the middle of finalization. |

  Every point but `now` arms a one-shot crash that fires once; a `teardown` discards an armed crash that never fired. The reply carries the `point` once the crash is armed (for `now`, after killing).
- **`terminate`** sends the engine process SIGTERM: an interruption, from which the engine recovers on the next start.
- **`stop-container`** and **`start-container`** stop and start the instance container.
- **`halt`** arranges an engine Halt with the given `reason` (`detail` is optional human text). The engine records the halted event and `last_halt` and exits by decision (§14).
- **`grow-archive`** appends `append_bytes` to one file of the unsealed archive: the active Attempt's, or the named `attempt_id`'s when given. The reply names the grown `path` and the `appended_bytes`. The suite first exports the archive and expects it to validate, then holds `during-export`, starts a second export, waits for its `export-manifest-ready` stderr line (which proves the manifest snapshot is taken), runs `grow-archive` while the export is paused, releases, and expects the torn read of §14: streamed file bytes that no longer match the manifest entry by size or `sha256`. The growth lands after the manifest snapshot and before that file is streamed in the same export, so the mismatch holds even for an exporter that builds the unsealed manifest on demand. While `during-export` is held the producer MUST determine the manifest, write a single `export-manifest-ready` line to stderr (flushed), then pause before reading file entries until `release`; `manifest.json` is streamed first once the export resumes. `grow-archive` MUST be servable while the export is paused. A harness that cannot pause an export answers `unsupported` with `details.what: "hold-point"` and `details.name: "during-export"`, and the scenario does not run.
- **`defer-publication`** arms a one-shot: the next finishing Attempt leaves its publication effect pending across the restart. Recovery finishes it before new Claims open; `instance.state` is `recovering` meanwhile, and no command changes a recorded verdict (§14). An engine whose publication is always synchronous answers `unsupported` with `details.what: "verb"`.
- **`fail-finalization`** arms a one-shot: the next finishing Attempt fails at its finalization boundary (publication, issue release or cleanup) after its verdict is recorded and becomes a Retained Attempt (§14). It remains the `current_attempt` with `instance.state: "recovering"`; no Claim opens until an operator decides with `recovery retry` or `recovery release`. Neither command changes its recorded verdict. An engine that cannot fail its finalization answers `unsupported` with `details.what: "verb"`.
- **`set-tracker`** (since 1.2) sets how the instance's fake tracker answers `queue list` (§7.7) until the next `set-tracker` or `teardown`. `state` is `ok`, `unavailable` or `partial`. `reason` is required with `unavailable` and forbidden otherwise; it is the `details.reason` (§4) that the following `queue list` calls answer with. `unavailable` makes the following `queue list` calls fail with `unavailable`; `partial` makes them answer `complete: false` with what the producer saw; `ok` restores whole reads. A fresh instance starts at `ok`. A state the engine cannot simulate answers `unsupported` with `details.what: "tracker-state"` and `details.name` naming the state; an engine with no such verb answers `details.what: "verb"`.

## 16. Backend mapping notes (informative)

These notes record how each engine's native concepts map onto the contract. Each engine's adoption decides the details.

### simple-coding-agent

- Intake `running` → `open`; `stopping` → `closed` with an active Attempt (`draining`); `stopped` → `closed` (`paused`).
- `attempt_id`: the checkpoint `started_at` value. Native phases: `claimed`, `setup`, `model_running`, `pushing`, `publishing`.
- Native outcomes: `complete`, `incomplete`, `infrastructure_error`, `no_changes`, `handoff`.
- Sealing happens only after the whole finalization commit, including the `pull_request` backfill into `attempt.json`, not when `outcome` is first written.
- Token budget is cache-inclusive: `enforced_tokens: "raw"`. Telemetry v1's `sdk_assumed` basis becomes `assumed`. Anthropic API usage is already disjoint, so no conversion is needed: its `input_tokens` excludes cache reads and writes as §7.2 requires.
- Advertises `stop-after`, `next-issue`, `operator-handoff`, `recovery-retry`, `recovery-release`, `errors-reset` and, where configured, `pool` (when a Worker id is set).
- Its tracker-visible Claim is the assignee plus its `claimed-by:*` Claim marker.
- Attempt Archive: the manifest kind follows the file name suffix: `<n>_tool_call.json` is `tool_call`, `<n>_tool_result.json` is `tool_result` and `<n>_model_response.txt` is `model_output` (read at `6d93e92`); one tool call can be archived as a single `<n>_tool_result.json`. Under 1.1 the only link from the timeline to these files is the text of a `native.tool_call` event, capped at 300 characters, which a consumer MAY ignore (§10). Its 1.2 producer fills `at`, `call_id`, `tool`, `origin` and `conversation` on these entries, including those of Sub-agent conversations, and archives a `tool_call` for every `tool_result` that carries a `call_id`, as the Sealed rule of §7.6 requires.
- Without `--contract`, `agentctl` keeps the legacy grammar until adoption step 5.

### coding-agent

- `attempt_id`: `#<issue>/<n>`. Lifecycle states: `open`, `claim-confirmed`, `outcome-recorded`, `finished`, `released`. Native phases: the Attempt graph nodes (`claim` … `terminal_writes`).
- Terminal Outcomes: `delivered`, `failed`, `failed-limit`, `abandoned`, each with its native reason. The Run Ledger stays the sole lifecycle authority; contract DTOs are projections of it.
- Budget: `enforced_tokens: "effective"` (cache reads excluded); limits from the configured ceilings (`effective_tokens`, `cost_usd`, `wall_clock_seconds`, `tool_calls`). There is no turn limit. Its provider input is cache-inclusive, so its producer reports `input_tokens` as the provider input minus `cache_read_tokens` minus `cache_write_tokens`. `raw_tokens` is unaffected, because it is the same total either way.
- `cost_usd` has basis `estimated` (configured prices).
- `context_window`: `configured`, the Pinned Model's Model Context Window, from the pin's `context-window-tokens`.
- `context_threshold`: `configured`, tokens, for the current agent Step Execution: the step's Soft Usable Threshold when one is configured, otherwise the step's Hard Usable Threshold, otherwise the Pinned Model's default Usable Threshold. A Usable Threshold is the configured Context Threshold less the safety margin and the request overhead; the configured values before that subtraction stay in the pinned Effective Configuration.
- `native.context_hard_usable_threshold_tokens` (tokens, `configured`) holds the Hard Usable Threshold, reported only when the step configures both a soft and a hard threshold. The runtime checks the hard threshold first, so a request above both thresholds records a hard crossing.
- `native.handoff_threshold_tokens` is removed in 1.2.1.
- `context_used`: `estimated`, tokens, the size of the next main request from the same Step Execution, exactly the value the guard compares with `context_threshold`. Its `reason` is "anchored on provider-reported input" when the value is the last provider-reported input of the conversation plus a local estimate of what was appended since, and "local estimate, no measured response yet" when the conversation has no measured response yet. On a fresh or inherited entry it reads `unavailable` until the receiving step computes its own request. During operation and finalisation phases the `context_used`/`context_threshold` pair is omitted. Sub-agent conversations are excluded, since each has its own Conversation Context and guard; a Sub-agent result added to the main conversation counts as part of the main request. Each Step Execution starts a new conversation, so the value restarts with it.
- `context_peak`: `estimated`, tokens, the largest `context_used` over the Attempt, kept across Step Executions. It includes guard values measured for requests that were refused. Historical readings that lack the underlying evidence read `unavailable`.
- `native.context_estimate_tokens` is removed in 1.1.
- `continuations` is not reported (absent): Conversation Inheritance starts a new Step Execution within the same Attempt, and round pickup starts a new Attempt, and neither one is a continuation.
- `subagents_running` and `subagents_ended`: the Attempt's Sub-agents. Per-Sub-agent detail stays in the Run Ledger and the Attempt export.
- `budget.by_origin`: `main` and `subagent` cells only, with no `handoff` cell. Spend by an AI-assisted Handoff Step Execution counts as `main`. Per-bucket costs, response counts and per-step spend stay in the Run Ledger and the export. `cache_hit_rate` is derived from the `main` cell.
- An Attempt that started before the engine produced 1.1 figures and is still the `current_attempt`: its `by_origin` cells read `unavailable` with the reason "not recorded", while the `budget` totals read as before. `context_peak` is computed only from requests recorded since the upgrade, never mixed with the 1.0 measure, and `context_peak` and `subagents_ended` carry the reason "covers only requests recorded since upgrade" while earlier requests lack records. Archived Attempts carry no figures in the contract (`AttemptSummary`), so they are unaffected.
- coding-agent produces this mapping from the release that closes its producer issue for this note; earlier releases report the mapping in this note's `v1.2.0` text.
- `turns`: `count`, `measured`, the main conversation's model responses over all of the Attempt's Step Executions, AI-assisted Handoff Step Executions included, since their spend counts as `main`. Sub-agent responses are excluded. A request that got no response is not a turn: a failed request, each failed attempt that a provider retry repeats, a per-request timeout, or a hold still open after a crash. A response that arrived without usage, or with partial usage, is a turn, as is a response cut short by the context window. Basis is `estimated`, with a reason saying the count may include requests that got no response, only for an Attempt recorded before the engine began counting such requests separately, and only when such requests may be included. Where the Attempt has no per-origin spend, `turns` reads `unavailable` with the reason "not recorded", matching the `by_origin` cells. `turns` is never `0` as a stand-in for unknown, and never appears in `limits[]`.
- No coding-agent figure is `not_applicable`.
- coding-agent reports `turns` from the release that closes lbacik/coding-agent#633; earlier releases report it as `not_applicable`.
- Attempt Archive: under 1.1 it has no `tool_call`, `tool_result` or `model_output` artifacts; tool calls are inline in `transcript.jsonl`, whose record shape is backend-defined (read at `855dca3`). Its 1.2 producer archives each Tool Invocation from the transcript as a `tool_call` and a `tool_result` artifact with `at`, `call_id`, `tool`, `origin` and `conversation`, so a consumer needs no transcript parsing to show one call.
- Advertises `stop-after`, `next-issue` and `pool`. Online, a Worker whose Workflow Input is a pull request does not advertise `next-issue`; under Offline Read (§12.1) `identity` advertises it whatever the Workflow Input. Its Claim Comment, which keeps Claims exclusive across its Workers whatever the Workflow, even on one login, is how it meets the §5.1 `pool` definition. `handoff now`, recovery commands and `errors reset` answer `unsupported`.
- coding-agent advertises `pool` from the release that closes lbacik/coding-agent#787; earlier releases do not advertise it.
- Its tracker-visible Claim is the assignee plus the Claim Comment.
- There is no legacy grammar: without `--contract`, `agentctl` answers `usage`.

Both Backends skip an issue that has any assignee, so Managed Instances of the two Backends can share a Target Repository with the tracker-visible Claim as their only coordination. On one shared GitHub login the assignee alone does not settle a race between them, because assigning the same login twice is idempotent. Choosing a safe pairing (separate logins or disjoint selection labels) is the operator's and the deployment's responsibility.
