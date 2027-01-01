# Durability

Durability in Fitz depends on domain behavior, storage configuration, and commit semantics.

## Domain Expectations

| Domain | Durable behavior |
| --- | --- |
| Notice | none; live fanout only |
| Stream | committed history survives according to write mode |
| KV | committed current state survives according to write mode |
| Queue | backlog survives restart; a crash can lose the latest writes |
| RPC | none; workers and pending calls are live only |
| Lease | none; ownership is live only |
| Schedule | definitions and pending fire claims survive restart; a crash can lose the latest writes |

## Practical Expectations

- In-memory storage does not provide crash survivability.
- Local and blob/object-backed storage depend on backend characteristics and selected write policy.
- Interpret acknowledgment timing in the context of the domain and operation.
- Stream and KV durability apply to committed data only; open sessions or transactions do not recover.
- Notice, RPC, and Lease are deliberately ephemeral.

## Queue and Schedule Writes

Queue and Schedule answer a request once its change is in the local log. Storage
syncs the log in the background, normally within a fraction of a second, and in
cloud mode also uploads it. There is no fixed limit on how long that takes.

- An orderly shutdown keeps every accepted write.
- A crash can lose the writes that were not synced yet. It does not leave a
  message or a definition stored in part.
- In cloud mode, a replacement broker without the old cache has only the writes
  that were uploaded.
- Queue: a lost enqueue is gone, so producers must be able to regenerate it. A
  lost ACK can cause redelivery. A lost ID reservation can let an ID be reused.
- Schedule: a lost CREATE or CANCEL has to be sent again. A lost claim or
  acknowledgement can repeat an occurrence or skip it.

## Read This With

- [transaction-durability-contract.md](transaction-durability-contract.md)
- [development/storage-invariants.md](../development/storage-invariants.md)
- [development/recovery-internals.md](../development/recovery-internals.md)
