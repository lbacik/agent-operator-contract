---
status: accepted
---

# The contract does not limit Managed Instances per Target Repository

The contract sets no limit on how many Managed Instances share a Target Repository, and it places no obligation on deployment adapters about it. Whether a deployment may run a second Managed Instance on a Target Repository is the deployment's decision. The `pool` Operator Capability stays declaration-only: a producer that advertises it coordinates its Claims with other Managed Instances of the same Backend on its Target Repository, and a deployment may use that declaration as one input to its decision. Decided in [lbacik/agent-operator-contract#53](https://github.com/lbacik/agent-operator-contract/issues/53) and released as a correction in the next 1.2 patch release.

## Why

Up to `v1.2.0`, the `pool` row of §5.1 said that without `pool` "a deployment adapter MUST refuse a second instance for the same Target Repository on the host". §1 already placed deployment adapters outside the contract except for the discovery obligations of §2, and the working deployments contradicted the rule twice:

- agent-forge runs Managed Instances of different Backends on one Target Repository (agent-forge ADR 0003, "one Instance per backend without label checks"). They stay apart because both Backends skip an issue that has any assignee, so the Claim visible in the tracker is their only coordination.
- agent-forge runs several coding-agent Workers, each its own Managed Instance, on one Target Repository without `pool` (agent-forge ADR 0005). coding-agent's Claim Comment keeps their Claims exclusive.

The contract normalizes how a consumer talks to one Managed Instance. Whether two of them can safely share a Target Repository depends on each engine's selection and Claim rules and on the GitHub identities they act as, none of which the contract models.

## Considered options

- **Keep the rule.** Rejected: it forbids deployments that already run correctly, and it binds a party §1 puts outside the contract.
- **Allow different Backends, keep refusing the same Backend without `pool`.** Rejected: coding-agent Workers are Managed Instances of one Backend that coordinate correctly without `pool`, so the rule would need an exception on day one.
- **Require producers to treat an assigned issue as ineligible and to assign themselves when a Claim opens**, so that any two Backends could share a Target Repository by contract. Rejected: it would bring tracker selection policy into the contract, and it still would not settle a race between two Backends acting as one shared GitHub login, where assigning the same login twice is idempotent.

## Consequences

- No producer or consumer obligation changes, so the contract stays at minor 1.2 and the change ships as a patch release.
- §16 describes informatively how each Backend makes its Claim visible in the tracker, and that the assignee alone does not settle a race between Backends on one shared login. Choosing a safe pairing is the operator's and the deployment's responsibility.
- coding-agent meets the `pool` definition through its Claim Comment, but does not advertise it yet.
