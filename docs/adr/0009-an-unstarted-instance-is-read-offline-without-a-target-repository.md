---
status: accepted
---

# An Unstarted Instance is read offline without a Target Repository

Since 1.4, an Offline Read of an Unstarted Instance answers `identity` with `repository: null`. An Unstarted Instance is a Managed Instance whose state volume holds no Target Repository recorded by its engine: the engine has never run on it, or stopped before recording one. Everything else the Offline Read serves comes from the image or is empty: `backend`, `agent_version` and `capabilities` from the image, and a `stopped` Status Snapshot with no Halt, no Attempts and no commands. Online, and offline once the volume records one, `repository` always names the Target Repository. Decided in [Offline Read must carry the container command so a never-started instance names its Target Repository](https://github.com/lbacik/agent-operator-contract/issues/74).

## Why

Up to 1.3, `identity.repository` was a required `owner/name`. §12.1 also required the Offline Read to serve from the volume alone (ADR 0004), and the volume of an Unstarted Instance holds nothing. No producer could meet both: coding-agent answered `repository: ""`, which the schema rejects, and simple-coding-agent answered `internal`. Either way the consumer lost the whole document, including the fields it could have known: the `queue` capability that gates a Probe (ADR 0008), and the offline `status` an orchestrator reads before it starts an instance. An orchestrator therefore never started a Worker that had never run.

An Unstarted Instance's Target Repository is not needed before its first start. Mutations, which carry `--expect-repo`, never run offline, and once the instance runs, `identity` is read online. Before the first start the repository serves only a defensive check of Probe items, which §7.7 already makes conditional on the consumer knowing the Target Repository.

## Considered options

- **Pass the container's command arguments to the Offline Read** (`--offline <op> -- <Config.Cmd>`), as the Probe does. Rejected: it helps only an engine that reads its Target Repository from a file named in its arguments (coding-agent), not one that reads it from its environment (simple-coding-agent's `TARGET_REPO`), and an Offline Read must not receive the environment, which carries secrets. It also changes the argv grammar: in 1.3 a `--` without `--probe` is `usage`, so a consumer sending it to an older producer would lose every Offline Read.
- **A deployment label naming the Target Repository.** Rejected: a second source of truth beside the engine's own configuration, which drifts from it.
- **Let the Probe serve `identity`.** Rejected: it widens the only mode that carries tracker credentials and network to read one name, and a consumer decides whether to probe from the very `identity` it could not read.

## Consequences

- `repository` becomes nullable in one mode. §5 says a minor never retypes a field; 1.4 states the exception and its reason: under 1.3 no valid document existed for an Unstarted Instance, so a 1.3 consumer loses nothing it could read before.
- A producer MUST NOT derive the repository offline from image defaults or anything else the engine did not record on the volume.
- A consumer never treats `null` as a repository and does not compare Probe items with it. An orchestrator keys Demand for such an instance without relying on the repository's spelling from `identity`.
- The Conformance Harness can create an instance without starting it (`setup` with `started: false`, harness protocol 1.3), so the producer suite covers the Offline Read of an Unstarted Instance.
