# Negative examples

Bare documents (not fixtures) that must be rejected: by the JSON Schema in `schemas/` whose name they start with (`envelope-`, `identity-`, `fixture-`, `harness-request-`, `harness-reply-`, `client-envelope-`, `ls-`, `status-`, `figure-`, `attempt-summary-`, `attempts-list-`, `attempts-show-`, `manifest-entry-`, `export-manifest-`, `contract-event-`, `command-`, `queue-list-`), and by the matching validator in `agent_operator_contract.documents`. Tests require both sides to agree on every file here, except the library-only examples below.

## Library-only examples

Three examples break a rule JSON Schema cannot express. They are valid against their schema and rejected only by `agent_operator_contract.documents`; `documents.LIBRARY_ONLY_NEGATIVES` names them, and tests require the schema to accept them and the library to reject them.

Two break a rule across the entries of one manifest (spec section 7.6, since 1.2), checked by `documents.validate_attempts_show` against `schemas/attempts-show.schema.json`:

- `attempts-show-duplicate-call-id`: two `tool_result` entries carry the same `call_id`.
- `attempts-show-sealed-result-without-call`: a Sealed archive holds a `tool_result` whose `call_id` no `tool_call` carries.

One breaks a rule between two fields of a queue list (spec section 7.7, since 1.3), checked by `documents.validate_queue_list` against `schemas/queue-list.schema.json`:

- `queue-list-more-items-than-count`: `items` is longer than the Queue Count.

A consumer that validates with the JSON Schemas alone must check these three rules itself.
