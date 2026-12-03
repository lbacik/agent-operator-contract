---
status: accepted
---

# Stopped instances are probed for their queue with their own network and environment

A stopped Managed Instance's Queue Count is read through a **Probe**: `agentctl --contract 1 --probe queue list`, run in a throwaway container of the same image, with the stopped container's exec user, environment, networks and original command arguments and every state volume mounted read-only. The producer takes no volume lock, writes nothing, opens no Claim, needs no model credentials and answers only `queue list`. Offline Read (ADR 0004) is unchanged and stays networkless. Agreed in [Define Queue Count for running and stopped Workers](https://github.com/lbacik/agent-orchestrator/issues/3#issuecomment-7340247532) and settled in [Operator contract 1.3: queue capability and Probe mode](https://github.com/lbacik/agent-operator-contract/issues/57).

## Why

An orchestrator that keeps only a few Managed Instances running must decide which stopped one to start next, and that needs each one's Queue Count. A Queue Count is not on the state volume: it is the tracker as the engine sees it now, read under the engine's own eligibility rules and filtered by the Claims recorded on its volume. Only the engine can compute it, and it needs the tracker's network and credentials to do so.

## Considered options

- **Start the instance to read its queue.** Starting resumes work: the engine opens a Claim on the first eligible issue, which is the decision the orchestrator was trying to make.
- **Widen Offline Read to allow the network.** Offline Read's guarantees (no network, no secrets, `--network none` in §13) are what make it safe to run against any stopped container at any time. Mixing the queue read into it would remove those guarantees from every read.
- **Count the queue in the orchestrator.** It would duplicate each backend's eligibility rules and every lane that leads to a Claim, outside the engine, and drift from them; the contract normalizes only the in-container CLI.

## Consequences

- The consumer builds the Probe from `docker inspect` of the stopped container. Environment values reach `docker run` only through its process environment (`-e NAME`), never as values in argv (§13).
- A Probe carries the instance's tracker credentials and network. It is a separate mode with a narrow surface: every operation other than `queue list` answers `unsupported`, and `queue list` answers `unsupported` under `--offline`.
- A producer that does not know `--probe` answers `usage`. A consumer therefore learns whether a stopped instance advertises `queue` from an Offline Read of `identity` first, and probes only when it does; `identity.mode` stays `online` or `offline`.
- On a running container the producer answers `rejected` with `details.reason: "instance_running"`, as Offline Read does.
- Each engine must compute its Queue Count without its volume lock and from a read-only mount, as it already reads Attempts offline.
