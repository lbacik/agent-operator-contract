# Stub producer (test-only, never published)

A minimal engine that proves the producer suite, the harness protocol and the
shared part of the library are implementable before any real engine adopts
them. It is built as a Docker image in CI and never published.

- [`agentctl`](agentctl): the contract CLI at `/usr/local/bin/agentctl`. It
  uses the shared part of the library (`agent_operator_contract.shared`) to
  parse argv and render replies. It serves `identity`, `status`, the
  `command` read, `attempts list` / `attempts show` and the optional
  `queue list` (capability `queue`: the eligible issues of its fake tracker
  that no active or Retained Attempt holds, in its Claim order, lane
  `select`, without locking or writing anything, also through a Probe of
  the stopped container with `--probe`) plus the core
  mutations `stop` and `resume` (a minimal `stop --after` plan and a one-shot
  `next issue` priority) with
  durable Intake, Claims and Attempts on its state volume. The engine opens a
  Claim for an eligible issue behind a Claim boundary, runs recovery at start,
  records Halts durably, and honors harness holds (notably `before-claim`)
  and one-shot crashes armed by the harness; anything else well-formed
  answers `internal`. Mutations commit while holding the engine lock file;
  `status` never waits on it and instead serves the last prepared snapshot
  while the lock is held. Snapshots are bounded to 256 KiB with oldest-first
  truncation (events, then figures, then commands).
  It speaks the library's contract version (`shared.CONTRACT_VERSION`, 1.4)
  in replies, `identity` and export manifests. It has no telemetry, so its
  budget figures are `unavailable`, with one `main` cell in
  `budget.by_origin` and the 1.1 figures `context_threshold`,
  `subagents_running` and `subagents_ended`, so the suite validates the 1.1
  shape. It records no tool calls, so its manifests carry none of the 1.2
  link fields (`at`, `call_id`, `tool`, `origin`, `conversation`).
- [`harness`](harness): the Conformance Harness executable. It implements the
  protocol verbs by steering a stub container over the Docker CLI: `setup`,
  `teardown`, `set-issue` (eligible/ineligible), `hold`/`release` at named
  points, `finish-attempt` with a native outcome, `crash` at every crash
  point, `terminate` (SIGTERM), `stop-container`/`start-container`, `halt`
  with a reason, `grow-archive`, `hold-lock` (holds the engine lock file
  for the requested duration), `defer-publication`
  (leaves a publication effect pending at restart) and `fail-finalization`
  (the next finishing Attempt becomes a Retained Attempt that only
  `recovery retry` or `recovery release` clears) and, since harness protocol
  1.2, `set-tracker` in all three states: `unavailable` makes `queue list`
  answer `unavailable` with the given reason, `partial` makes it see the
  first half of the eligible issues (rounded up) and answer `complete: false`, and `ok`
  restores whole reads. Since harness protocol 1.3, `setup` with
  `started: false` creates an Unstarted Instance: `docker create` instead of
  `docker run`, so the container never starts. Since harness protocol 1.4,
  `hold` at `during-export` pauses the next `attempts export` after its
  manifest is determined (signalled with `export-manifest-ready` on stderr)
  so a concurrent `grow-archive` tears the same export even
  for an on-demand manifest. State mutations run
  inside the container over `docker exec`, so the stub engine honors holds,
  crashes, Halts, deferred publication and Retained Attempts across
  restarts.
- [`Dockerfile`](Dockerfile): the test-only image with a non-root `agent`
  user and the shared library on `PYTHONPATH`.

Build and run the suite (needs Docker):

```text
docker build -f stub-producer/Dockerfile -t stub-producer:ci .
STUB_PRODUCER_IMAGE=stub-producer:ci \
  uv run python -m agent_operator_contract.producer_suite \
    --harness ./stub-producer/harness \
    --capabilities stop-after,next-issue,operator-handoff,recovery-retry,recovery-release,errors-reset,pool,queue \
    --require-all
```

CI runs exactly this (every scenario must pass, no expected failures) and a
second, core-only run with `--capabilities ""` that exercises `unsupported`
for every optional operation.

`setup` writes the instance configuration (Target Repository and Operator
Capabilities) to `agent-operator-contract.config.json` on the volume: an
Offline Read runs the image with `docker run` and no environment, so the stub
reads its configuration from the volume, as a real engine would. With
`started: false`, a throwaway container of the image writes only the
capabilities, which stand for what a real engine's image declares; the stub
engine records its Target Repository on the first `start-container` (every
start fills it in when it is missing). Until then an Offline Read answers
`identity` with `repository: null` and the empty answers of spec section
12.1; the stub never falls back to a default repository offline. A Probe
(`--probe`) carries the container's environment instead, and the stub
requires it: without `CONTRACT_REPOSITORY`, which stands for a real engine's
tracker credentials, the Probe answers `unavailable` with
`credentials_missing`. Under `--probe` it serves only `queue list`, from its
read-only volume and without the lock, and answers `rejected` with
`instance_running` while the engine lock is held. The image
creates `/data` owned by `agent`, so the fresh named volume Docker mounts
there is writable by the exec user.

`STUB_PRODUCER_IMAGE` selects the image the harness starts;
`STUB_HARNESS_STATE` selects where the harness tracks its instance;
`DOCKER` selects the Docker executable.
