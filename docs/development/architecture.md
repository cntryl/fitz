# Fitz Architecture
## Table of Contents
1. [Overview](#overview)
2. [System Architecture](#system-architecture)
3. [Layer Responsibilities](#layer-responsibilities)
4. [Wire Protocol Implementation](#wire-protocol-implementation)
5. [Domain Implementation](#domain-implementation)
6. [Authentication & TLS](#authentication--tls)
7. [Boot & Initialization](#boot--initialization)
8. [Testing & Validation](#testing--validation)
9. [Error Handling](error-handling.md)
## Overview
Fitz is a layered broker with asynchronous transport edges and synchronous
session, runtime, protocol, and domain code.

For the strict internal contract that defines what each domain is allowed to do, what it must not do, and how domains compose safely, see [domain-boundaries-spec.md](domain-boundaries-spec.md).

`RouteFamily` and `realm` are orthogonal identifiers. `RouteFamily` is the broker-internal routing and isolation key for session assignment, delivery partitioning, and storage partitioning. `realm` is the opaque application-visible namespace label used in Fitz routes, permissions, and admin/API payloads. `realm` and `RouteFamily` are separate axes and must never be inferred, aliased, substituted, or used as fallback values for each other.

The async/sync boundary keeps transport I/O in `crates/fitz-server/src/api/`. Core routing,
protocol, session, and domain behavior stays synchronous.
## Cargo Workspace

| Crate | Ownership |
| --- | --- |
| `fitz-core` | Synchronous actor infrastructure, routing, mailboxes, session IDs, framing, and the exact message manifest |
| `fitz-storage` | Shared Midge adapters, keyspaces, and write-policy conversion |
| `fitz-{kv,queue,schedule,stream}` | Durable-domain codecs, family state, projections, and stored formats |
| `fitz-{notice,lease,rpc}` | Ephemeral-domain codecs, family state, and projections |
| `fitz` in `crates/fitz-server` | Composition, authorization, transport, combined admin queries, portable snapshots, and both binaries |
| `fitz-e2e` | Broker integration suites and mixed and transport benchmarks |

The server picks a domain envelope builder through the exact manifest in
`crates/fitz-core/src/protocol/manifest.rs`. KV and Stream capture and restore
typed data through their family actors. The server encodes and validates the
portable snapshot envelope.

## System Architecture
### Layered Design
```
Layer 1: TRANSPORT (Async)
├─ WebSocket (tokio-tungstenite)
├─ TCP (length-prefixed frames)
└─ HTTP (upgrade path to WebSocket)
Layer 2: SESSION (Sync but Transport-Driven)
├─ JWT authentication (CONNECT handshake)
├─ Frame parsing
├─ Permission enforcement
└─ Route disambiguation
Layer 3: Runtime (synchronous, deterministic)
├─ Router (message delivery, subscription matching)
├─ Family actor pools (fixed affinity, bounded normal/control lanes)
├─ Ingress (session management)
└─ Mux (frame multiplexing across channels)
Layer 4: Domains (synchronous business logic)
├─ KV (transactions, isolation, durability)
├─ Queue (FIFO, leasing, visibility)
├─ Notice (live fanout, wildcard matching)
├─ Stream (durable append-only logs, commit-time sequencing, ephemeral append sessions)
├─ RPC (request/response, correlation)
├─ Lease (in-memory coordination)
└─ Schedule (delayed/recurring tasks)
Layer 5: STORAGE (Persistent Backend)
└─ Midge LSM (key-value durability)
```
### Critical Invariant: Async ↔ Sync Boundary
**Transport and runtime ingress are async edge code.** For each connection:
1. Async task reads frames
2. Parses frame bytes
3. Calls `RuntimeIngress`, whose owned session registry, authenticator, cleanup coordinator, and domain dispatcher isolate async edge orchestration such as auth setup, cleanup retries, and bounded mailbox-backpressure waits
4. Dispatches into synchronous runtime/domain handlers
5. Encodes response
6. Writes frame back
**The domain handler NEVER blocks on async.** It returns immediately with a typed response.
```
Async WebSocket Reader
    ↓ (frame bytes)
Sync Message Header Parser
    ↓ (route, message type)
RuntimeIngress (async edge coordination)
    ↓ (bounded dispatch into sync core)
Sync Router (DashMap lookup)
    ↓ (domain sink)
Sync Domain Handler (business logic)
    ↓ (domain response)
Sync Message Encoder
    ↓ (response bytes)
Async WebSocket Writer
```
This design keeps async scheduling at the API edge while preserving synchronous runtime and domain execution.

### Exact Protocol Manifest And Dispatch

`crates/fitz-core/src/protocol/manifest.rs` is the single message contract. Every manifest entry
declares the message ID, domain, direction, required route scheme, authorization
policy, and decoder/adapter. Authentication-route extraction, authorization,
dispatch, and unsupported/reserved-ID rejection all consult this manifest;
range membership is not a substitute for an entry.

The dispatch adapter is the boundary between wire values and synchronous domain
commands. Protocol owns wire codecs and error encoding, domains own commands,
responses, and state, and dispatch owns the conversion plus outbound frame
routing. A protocol message must not bypass the manifest to select a domain.

### Family Isolation And Failure Mode

Stream and RPC work is family-affine. The owning worker is selected by
`(family_id - 1) % shard_count`, with bounded normal and control lanes and fair
ready-family scheduling. A full lane is explicit edge backpressure; it is not an
unbounded async queue. Managed domain actors fail closed: a panic marks
readiness unhealthy, stops new data-plane work, begins drain, and does not
silently restart the failed actor.

KV commits wait for storage on the owning shard, except those that need a cloud
acknowledgement (`CloudStrict`). Each of these runs on a short-lived thread, at
most 16 at a time for each family. The family keeps the write lock and the
answer. Requests that start on the same resource wait until the commit has
ended, because storage can show it before the provider confirms it. When the
family stops or fails, it waits for the commits that run and answers them. DROP
and snapshot restore still wait on the shard.

Stream actors prepare
commits and finalize their results on that shard. A shared pool of synchronous
storage workers executes Stream transactions. Each family reserves a completion
slot before submitting work. The shard drains these slots before either mailbox
lane, even under sustained control traffic. A worker panic fails the affected
family closed. A stopped family discards late completions. Stopping the domain
waits for the storage jobs that have started. Ticks without compaction work
finish on the shard.

### Metrics Boundaries

Raw Prometheus is served by the dedicated unauthenticated
`FITZ_METRICS_BIND_ADDR:FITZ_METRICS_PORT` listener. The authenticated main
listener returns `404` for `/metrics`. Admin consumers use structured JSON at
`/api/v1/{family}/metrics`; broker-global samples are available only at
`/api/v1/all/metrics` with wildcard authority.
Prometheus rendering reads Stream counters and watermark observations from
in-process metrics. Startup seeds a bounded sample of persisted watermarks.
Committed work advances the counters and supplies current watermark observations.
A scrape performs no storage scan or domain actor dispatch.

Structured metrics and topology use capped Stream catalog samples for resource
evidence. These paths read the storage catalog independently of the Stream
actor. Topology can request live counts in one bounded call per sampled family.
A Stream record search uses the selected family and scope. It reports a
continuation when it reaches the catalog, record, or response budget, including
pages with zero matches. The admin UI reads one inventory level at a time.
Stream and KV inventories page within that level. Legacy Stream collections
seek group boundaries or read resource metadata only in the requested area.
Exact resource timelines use point reads. Legacy watermark rollups still count
every committed resource in their requested scope. They read the count and
watermark from the same storage snapshot per family, outside the family actor.
MCP Stream inventory with an explicit route family pages committed metadata
directly. Mixed-domain inventory can include a partial Stream sample.

### Critical Invariant: Ephemeral Sessions
> **Fitz sessions are ephemeral. The broker never restores session state after disconnect. Clients are responsible for rebuilding all state including subscriptions, transactions, workers, leases, and stream resume position.**

This is a hard Fitz rule:
- Session state exists only for the lifetime of the active connection.
- Disconnect immediately destroys session-owned state.
- Reconnect always creates a new session identity.
- Internal `SessionCloseRequest` payloads request transport shutdown through the
  registered session inbox. A bounded, coalescing control signal remains usable
  when outbound data is saturated. TCP and WebSocket tasks stop and invoke the
  existing session finalizer; removing an inbox alone is not transport closure.
  This signal does not stop or reverse application side effects.
- The registered session inbox also reports how long the session's frame loop
  has spent processing inbound frames. Domains that wait on the session's next
  frame, such as the RPC cancellation grace, use it so time the loop could not
  read frames is not charged to the session.
- Client work admitted from a canonical session inbox through routing or a domain
  mailbox retains a shared disconnect flag until its last envelope
  reference drains, including deferred replies. Routing disconnect cleanup marks
  that flag before attempting control-lane delivery, so an admitted request stays
  invalid even if later cleanup traffic evicts its ID from a domain's bounded
  recent-cleanup history. The flag registry retains only weak references and
  removes an entry when the last work reference drops; it stores no permanent
  closed-session history. Family keys remain separate, and older live sessions
  are not rejected merely because newer sessions disconnected.
- Independent disconnect cleanup dispatches retain their concurrency permits in
  the synchronous jobs, so canceling an async close waiter does not release
  capacity while its blocking cleanup is still running.
- Recovery is client-driven, explicit, and deterministic.

## Layer Responsibilities
### Layer 1: Transport
**Files:** `crates/fitz-server/src/api/handlers/tcp_listener.rs`, `crates/fitz-server/src/api/handlers/tcp_session.rs`, `crates/fitz-server/src/api/handlers/websocket.rs`, `crates/fitz-server/src/api/handlers/http_listener.rs`
**Responsibility:** Socket I/O and framing.
**Behavior:**
- Accept connections (WebSocket/HTTP: port 4090; TCP: port 4091 when enabled)
- Read frames with configurable max size
- Write frames back to client
- Handle connection lifecycle (close, timeout, error)
- Per-connection async task (long-lived)
**Constraints:**
- Do NOT parse domain payloads
- Do NOT call domain logic
- Do NOT hold locks across frame boundaries
- Pass raw frame bytes + metadata (connection ID, frame size) downstream
**Frame Format:**
- **TCP:** `[u32 BE length][payload bytes]`
- **WebSocket:** Each binary message is a complete frame
### Layer 2: Session
**Files:** `crates/fitz-server/src/session/session.rs`, `crates/fitz-server/src/session/permissions.rs`, `crates/fitz-server/src/api/runtime_ingress.rs`, `crates/fitz-server/src/api/session.rs`
**Responsibility:** Connection authentication, permission enforcement, frame routing.
**Behavior:**
- Receive raw frame from transport
- **First frame MUST be CONNECT** with JWT payload
- Validate JWT signature and claims (must validate signature; do NOT trust client parsing)
- Extract JWT identity context (`tid` by default, or configured claim such as Auth0 `org_id`) and resolve it through the broker's route-family map
- Extract route-shaped permissions from the configured custom claim, top-level `permissions`, configured role claim array, `scp`, or `scope`
- Treat `realm` as an opaque route component authorized by permission patterns. Treat RouteFamily as a separate broker-internal routing key, never as a realm fallback or synonym.
- Establish session with extracted claims
- Assign a diagnostic session ID exposed in HELLO
- For each subsequent frame:
  - Parse the fixed message header (type, flags, correlation, length)
  - Extract route scheme (kv, notice, rpc, etc.)
  - Check route-shaped permissions against the frame's authorization route and access level
  - If permission check fails: return domain error with code ERR_UNAUTHORIZED
  - Route to appropriate domain via Router
- Return response bytes to transport
**Session Lifecycle:**
On successful CONNECT:
- Create session with extracted JWT claims
- Track subscriptions, transactions, worker registrations per session
- Treat all tracked state as ephemeral process-local state
- Ready to accept domain requests
On disconnect (graceful or abrupt):
- Immediately clean up:
    - All active subscriptions → drop
    - All live Stream subscriptions → drop
  - All active KV transactions → rollback
  - All active Stream sessions → abort
  - All held Leases → release
  - All RPC worker registrations → unregister
  - Queued notifications → discard
- Session ID becomes invalid (no recovery on reconnect)
On reconnect with new CONNECT:
- Create new session (new session ID)
- Old session ID is discarded
- Client MUST explicitly rebuild any needed state
### Session Recovery Model
**Rules:**
- Sessions are destroyed on disconnect.
- No server-side session recovery exists.
- No subscription persistence exists.
- No transaction persistence exists.
- No worker registration persistence exists.
- No lease ownership persistence exists beyond normal lease expiry or explicit reacquire.
- Disconnect cleanup may create cleanup retry tickets; cleanup retry tickets complete cleanup dispatch only and never restore sessions, ownership, subscriptions, transactions, workers, leases, or inflight state.

**Client requirements:**
- Clients **MUST** re-authenticate after reconnect.
- Clients **MUST** re-subscribe after reconnect.
- Clients **MUST** reopen transactions if needed.
- Clients **MUST** re-register RPC workers after reconnect.
- Clients **MUST** reacquire leases after reconnect when the workflow still requires ownership.
- Clients **SHOULD** track stream offsets locally and resume from the last known offset.
- Clients **MUST NOT** expect Stream subscribe state to resume historical delivery; replay requires an explicit read from a client-managed offset.
- Clients **SHOULD** implement reconnect backoff.
- Clients **MAY** cache subscription and worker registration configuration for
  rebuilding state after reconnect.

**Reconnect sequence guidance:**
```text
CONNECT
AUTH
SUBSCRIBE (all)
REGISTER (workers)
RESUME (streams)
READY
```

**Constraints:**
- Do NOT implement domain business logic
- Do NOT block on external async operations
- Minimal parsing: enough to route, nothing more
- MUST validate JWT signature (use external JWT library; do NOT implement JWT validation manually)
- MUST reject expired JWTs (check `exp` claim)
### Layer 3: Runtime
**Files:** `crates/fitz-core/src/runtime/router.rs`, `crates/fitz-core/src/runtime/actor.rs`, `crates/fitz-core/src/runtime/family_actor_pool.rs`, `crates/fitz-core/src/runtime/routing.rs`, `crates/fitz-core/src/runtime/subscriptions.rs`
**Responsibility:** Message routing, subscription indexing, actor scheduling.
**Components:**
#### Router
Current routing uses exact-address dispatch plus domain-owned subscription indexes. The bullets below are conceptual only; for Notice, the authoritative live state is the broker-local in-memory index owned directly by each `NoticeFamilyState`, which is cleared on disconnect or broker restart.
- **Subscriptions:** `{realm} → {area} → {resource} → [subscribers]`
- **Pattern matching:** `NoticeFamilyState` matches wildcard subscriptions from its in-memory index
- **Fanout:** Single publish reaches all currently connected matching subscriptions
- **Ordering:** Publish order is preserved per subscriber within the running broker process
#### Actor Mailbox
Each provisioned RouteFamily has an owning synchronous actor mailbox on a fixed
shard. The transport/router edge only enqueues work:
- Receives incoming messages
- Normal lane capacity is 16,384 messages.
- A separate bounded control lane prevents control work from being hidden behind
  normal-lane pressure.
- Shard affinity is permanently `(family_id - 1) % shard_count`, where shard
  count is `available_parallelism` capped by the provisioned family count.
- Shards drain ready families round-robin so one noisy family cannot monopolize
  a worker.
- A worker ends when its pool stops or the last family has failed. Requests that
  still wait in its mailboxes are then dropped, and none of them was started.
  What ran before is the beginning of each lane, without a gap. A caller that
  waits for the reply hears `ActorStopped` at once. KV, Lease and Schedule
  accept a request when they enqueue it. If a family fails, `GuardedRequest`
  in `fitz-core` sends the domain's BACKEND error when an unanswered request
  is dropped. A waiting ACQUIRE or RESERVE keeps the same guard until its
  final answer. Each request can have only one final answer, and the guard
  stays silent after the session ends. An unacknowledged Notice PUBLISH
  has no reply.
#### Broker domain composition
See [runtime and storage boundaries](runtime-storage-boundaries.md) for delivery error contracts, optional mailbox priority, KV write policy, and Queue recovery ownership.
`BrokerDomains` is crate-private boot composition over the seven concrete domain endpoints. Boot extracts cloneable synchronous `MaintenanceJob` values for Queue, RPC, Lease, Schedule, and Stream before the API starts their edge-owned timers. Readiness consumes per-domain family-health snapshots and fails only when a domain has no usable family. Metrics and admin queries use narrow `Runtime::*` facades; concrete endpoints are not public integration surfaces.
There is no active `runtime::Scheduler` API. The legacy scheduler module is
test-only; every production domain runs on family-owned workers.
#### Ingress
API-edge session management:
- Maintains per-connection session state
- Tracks active transactions (KV), stream sessions, subscriptions
- Cleans up resources on disconnect
- May perform bounded async waits at the `src/api` edge for authentication, cleanup retry dispatch, or transient domain mailbox backpressure
**Constraints:**
- The shared runtime, wire framing, server session layer, and all domain crates remain synchronous
- Async ingress code stays under `src/api`
- TCP and WebSocket use a common decoder loop after transport framing. It
  finishes CONNECT, authentication, HELLO and inbox binding first. Each session
  has one writer and offers ordinary requests in receive order through retries.
  Separate turns let workers report RPC results while requests await admission.
  An UNREGISTER also waits for the results sent before it, because it fails the
  calls without one. When a TCP client stops sending, the frames that arrived
  before have up to one second to finish.
- Queue, Stream, RPC and acknowledged Notice return a receipt on mailbox
  admission. The API observes each receipt independently. Family semaphores
  give waiting sessions turns in FIFO order. A cancelled waiter leaves the
  delivery credit with the actor. Independent responses can arrive in any
  order. Only a terminal response entering the outbound queue frees a request
  slot, including for parked work and multipart replies.
- A refusal before admission can return retryable BUSY. An accepted timeout
  shares the actor's terminal reply claim and leaves the outcome indeterminate.
  Queued frames retain their arrival times for KV idle expiry. RPC cleanup
  grace accounts for transport stalls, excluding storage waits that leave the
  decoder free. See [resource limits](../operations/resource-limits.md#connection-multiplexing)
  and the [single-connection measurements](connection-multiplexing.md).
- Frames that finish RPC work (RESPONSE 303 and a worker's cleanup
  acknowledgment, 304 kind 3) are not refused by the waiting limit, because they
  have no reply that could tell the worker. They wait up to 5 seconds. If the
  domain still cannot take one, the broker closes the worker's session, and the
  session cleanup answers the callers of its running calls with 6050.
- The Queue client reply budget starts before the dispatch retry loop, so
  transport queueing cannot reset it. Cancellation retains an active handoff
  until the actor finishes. Post-handoff failures keep their terminal or
  indeterminate classification.
  Synchronous maintenance also runs serially on blocking workers.
- Use parking_lot or DashMap for concurrency
- Bound transport waiting; respond when the domain operation completes
### Layer 4: Domains
**Files:** `crates/fitz-kv/src/domain/`, `crates/fitz-queue/src/domain/`, `crates/fitz-notice/src/domain/`, etc.
**Responsibility:** Domain-specific business logic.

Use [domain-boundaries-spec.md](domain-boundaries-spec.md) as the authoritative boundary contract when deciding whether behavior belongs in a domain at all. This architecture guide explains where domains live in the system; the boundary specification explains what each domain is allowed to own.

**Pattern (Synchronous Family State):**
```rust
pub(crate) struct XFamilyState { /* ordinary mutable state */ }
pub(crate) enum XCommand {
    Operation1 { fields... },
    Operation2 { fields... },
}
pub(crate) enum XOutcome {
    Ok { result_fields... },
    Error(String),
}
impl XFamilyState {
    pub(crate) fn handle(&mut self, command: XCommand) -> XOutcome {
        match command {
            XCommand::Operation1 { ... } => { /* sync logic */ },
            XCommand::Operation2 { ... } => { /* sync logic */ },
        }
    }
}
```
**Per-domain files:**
- `crates/fitz-{domain}/src/domain/sink/` - crate-private endpoint, commands, family state, outcomes, and admin port
- `crates/fitz-{domain}/src/{domain}_codec*` - message encode/decode
- `crates/fitz-{domain}/src/domain/store*` - the sole durable-storage adapter when the domain is durable
**Constraints:**
- NEVER call `.await`
- NEVER use tokio types (tokio::spawn, tokio::sync, etc.)
- NEVER perform blocking I/O (use storage API synchronously)
- Return typed `DomainResponse` immediately
### Layer 5: Storage

Domain stores open synchronous Midge transactions through `FitzStorageEngine`.
Each transaction selects one route family's column family. Related reads,
including fallback scans for missing Stream counters, use the same snapshot.

- Use `get` for an exact key and `count_scan` with a one-row limit for an
  existence check that needs no decoding.
- Use `try_fold_scan` for reductions over borrowed keys and values. A callback
  can stop early. Propagate scan errors before publishing the result.
- Use `scan` when a response retains owned `Bytes` or needs a lazy iterator.
  The [shared scan helpers](../../crates/fitz-storage/src/storage/domain_scan.rs)
  seek past unrelated domains and preserve unknown rows for validation.

Schedule neither reads nor writes a due index. Startup deletes due rows left by
older brokers, and only under Schedule's own namespace. When Stream
resource metadata is missing, the fallback scan uses the original payload
and discriminator sizes. Expired fragments still establish the next offset
even after the underlying blobs have expired.

**Key-value schema for each domain:**
- **KV:** `{realm}/{area}/{resource}/{key}` → `{value}`
- **Stream:** D4 stores committed history as 64-offset-bucketed resource,
  area, realm, and family-global fragments plus durable counters,
  watermarks, metadata, discriminators, sparse locators, and checksum-verified
  single-copy blobs for payloads above 16 KiB. Fragments are append-only
  except for compaction and DROP. The first DROP advances the family marker
  to D5 and adds per-scope `DropCutoff` rows, a `DropRevision` counter, and a
  `DropReclamation` progress row. DROP range-deletes scoped rows and records
  a cutoff; reads hide global records below it. Background reclamation then
  rewrites affected global fragments in place, replacing payloads with empty
  expired placeholders that keep offsets and identities, and deletes their
  blobs and discriminators. Absolute per-record expirations
  remain authoritative across compaction. The public
  `promotion-frontier` selection name remains stable, but D3 data is not read
  or migrated in place.
- **Queue:** `{realm}/{area}/{resource}/msg:{message_id}` → `{body}`
- **Schedule:** persisted definitions, next-fire state, and pending fire claims for durable timing intent

Lease has no Layer 5 persistent storage schema. Lease ownership, waiters, TTL state, and fencing tokens are live broker coordination state only.
## Wire Protocol Implementation
### Payload encoding (domain message bodies)
**Location:** `crates/fitz-core/src/protocol/payload_codec.rs`
Sequential typed fields: fixed-order scalars and length-prefixed strings/bytes. Used by domain codecs to encode request/response bodies. The fixed frame header is in `crates/fitz-core/src/protocol/wire2/header.rs`.
**Implementation pattern:**
```rust
pub struct PayloadDecoder<'a> {
    payload: &'a [u8],
    offset: usize,
}
impl PayloadDecoder {
    pub fn new(payload: &[u8]) -> Self { /* ... */ }
    
    pub fn get_u8(&mut self) -> Result<u8> { /* ... */ }
    pub fn get_u16(&mut self) -> Result<u16> { /* ... */ }
    pub fn get_u32(&mut self) -> Result<u32> { /* ... */ }
    pub fn get_u64(&mut self) -> Result<u64> { /* ... */ }
    pub fn get_string(&mut self) -> Result<String> { /* ... */ }
    pub fn get_bytes(&mut self) -> Result<Vec<u8>> { /* ... */ }
    pub fn is_complete(&self) -> bool { /* ... */ }
}
pub struct PayloadEncoder {
    buf: Vec<u8>,
}
impl PayloadEncoder {
    pub fn new() -> Self { /* ... */ }
    
    pub fn put_u8(&mut self, val: u8) { /* ... */ }
    pub fn put_u16(&mut self, val: u16) { /* ... */ }
    pub fn put_u32(&mut self, val: u32) { /* ... */ }
    pub fn put_u64(&mut self, val: u64) { /* ... */ }
    pub fn put_string(&mut self, s: &str) { /* ... */ }
    pub fn put_bytes(&mut self, b: &[u8]) { /* ... */ }
    pub fn finish(&mut self) -> Vec<u8> { /* ... */ }
}
```
**Rules:**
- All integers are big-endian
- Strings and bytes are `[u32 len][data]`
- Consume all bytes in request; error if trailing data
- Encode response deterministically
### Frame Format Handling
**TCP (Length-Prefixed):**
```rust
pub async fn create_session(
    stream: TcpStream,
    ingress: Arc<dyn Ingress>,
    ingress_config: IngressConfig,
) {
    let mut buf_reader = BufReader::new(&stream);
    
    loop {
        // Read u32 BE length
        let mut len_bytes = [0u8; 4];
        buf_reader.read_exact(&mut len_bytes)?;
        let len = u32::from_be_bytes(len_bytes) as usize;
        
        // Validate length
        if len > ingress_config.max_frame_size {
            stream.close()?;
            return;
        }
        
        // Read payload
        let mut payload = vec![0u8; len];
        buf_reader.read_exact(&mut payload)?;
        
        // Process frame
        ingress.on_frame(session_id, &payload)?;
    }
}
```
**WebSocket (Binary Messages):**
```rust
pub async fn handle_websocket(
    socket: WebSocketStream,
    ingress: Arc<dyn Ingress>,
    ingress_config: IngressConfig,
) {
    while let Some(msg) = socket.next().await {
        match msg {
            Message::Binary(payload) => {
                // Validate size
                if payload.len() > ingress_config.max_frame_size {
                    socket.close()?;
                    return;
                }
                
                // Process frame
                ingress.on_frame(session_id, &payload)?;
            }
            _ => {}
        }
    }
}
```
## Domain Implementation
### Codec Pattern (All Domains)
Every domain has two core functions:
```rust
/// Parse message bytes → typed message
pub fn parse_request(
    ctx: &FrameContext,
    payload: &[u8],
) -> Result<DomainMessage, String> {
    let mut dec = PayloadDecoder::new(payload);
    
    match ctx.msg_type {
        MSG_TYPE_OP1 => parse_operation1(&mut dec),
        MSG_TYPE_OP2 => parse_operation2(&mut dec),
        _ => Err(format!("Unknown message type: {}", ctx.msg_type)),
    }
}
/// Encode response → message bytes
pub fn encode_response(response: &DomainResponse) -> Vec<u8> {
    let mut enc = PayloadEncoder::new();
    
    match response {
        DomainResponse::Ok { fields... } => {
            // Encode success
        }
        DomainResponse::Error(e) => {
            // Encode error
        }
    }
    
    enc.finish()
}
```
### KV Domain Example
**File:** `crates/fitz-kv/src/domain/mod.rs`
```rust
pub enum KvMessage {
    Begin { resource: String, mode: TxMode },
    Get { tx_id: u64, key: Vec<u8> },
    Put { tx_id: u64, key: Vec<u8>, value: Vec<u8> },
    Commit { tx_id: u64 },
    Rollback { tx_id: u64 },
}
pub enum KvResponse {
    BeginOk { tx_id: u64 },
    GetOk { found: bool, value: Vec<u8> },
    Ok,
    Error(String),
}
pub struct KvActor {
    transactions: HashMap<u64, KvTransaction>,
    store: Arc<Storage>,
}
impl KvActor {
    pub fn handle(&mut self, msg: KvMessage) -> KvResponse {
        match msg {
            KvMessage::Begin { resource, mode } => {
                let tx_id = self.next_tx_id();
                let tx = KvTransaction::new(resource, mode);
                self.transactions.insert(tx_id, tx);
                KvResponse::BeginOk { tx_id }
            }
            KvMessage::Get { tx_id, key } => {
                let tx = self.transactions.get(&tx_id)?;
                let value = self.store.get(tx, &key)?;
                KvResponse::GetOk {
                    found: value.is_some(),
                    value: value.unwrap_or_default(),
                }
            }
            // ... other operations
        }
    }
}
```
**Codec** (`crates/fitz-kv/src/kv_codec/`):
```rust
pub fn parse_request(ctx: &FrameContext, payload: &[u8]) -> Result<KvMessage, String> {
    let mut dec = PayloadDecoder::new(payload);
    
    match ctx.msg_type {
        100 => {
            // BEGIN
            let resource = dec.get_string()?;
            let mode_u8 = dec.get_u8()?;
            let mode = TxMode::from_u8(mode_u8)?;
            Ok(KvMessage::Begin { resource, mode })
        }
        103 => {
            // GET
            let tx_id = dec.get_u64()?;
            let key = dec.get_bytes()?;
            Ok(KvMessage::Get { tx_id, key })
        }
        // ... other operations
        _ => Err(format!("Unknown KV message type: {}", ctx.msg_type)),
    }
}
pub fn encode_response(response: &KvResponse) -> Vec<u8> {
    let mut enc = PayloadEncoder::new();
    
    match response {
        KvResponse::BeginOk { tx_id } => {
            enc.put_u64(*tx_id);
        }
        KvResponse::GetOk { found, value } => {
            enc.put_u8(*found as u8);
            enc.put_bytes(value);
        }
        KvResponse::Ok => {
            // Empty payload
        }
        KvResponse::Error(e) => {
            enc.put_string(e);
        }
    }
    
    enc.finish()
}
```
### Notice Domain (Live Fanout)
**Current files:** `crates/fitz-notice/src/domain/sink.rs`, `crates/fitz-notice/src/domain/mod.rs`

Current Notice behavior is intentionally ephemeral:
- `NoticeDomain` keeps subscription indexes entirely in memory for the current broker process
- Subscriptions are session-scoped and are removed on disconnect cleanup
- Broker restart clears all Notice subscriptions; clients must re-subscribe
- Admin views describe only current in-memory subscriptions and route counters
- Wildcard subscriptions are capped per session to keep matcher cost bounded

### Domain Actor, Data, And Admin Contracts

See [Domain actor, data, and admin contracts](domain-actor-contracts.md) for
per-domain ownership, persistence, cleanup, isolation, and admin boundaries.

**Historical sketch (outdated shape, not the current implementation):**
```rust
pub struct NoticeActor {
    subscriptions: Vec<Subscription>, // Pattern → Subscribers
}
pub enum NoticeMessage {
    Publish { route: String, payload: Vec<u8> },
    Subscribe { pattern: String, subscriber_route: String },
    Unsubscribe { pattern: String, subscriber_route: String },
}
pub enum NoticeResponse {
    Ok { subscription_id: u64 },
    Error(String),
}
impl NoticeActor {
    pub fn handle(&mut self, msg: NoticeMessage) -> NoticeResponse {
        match msg {
            NoticeMessage::Publish { route, payload } => {
                // Match route against all subscription patterns
                for sub in &self.subscriptions {
                    if self.matches_pattern(&route, &sub.pattern) {
                        // Queue notification to subscriber
                        self.queue_notify(&sub.subscriber_route, &route, &payload);
                    }
                }
                NoticeResponse::Ok { subscription_id: 0 }
            }
            NoticeMessage::Subscribe { pattern, subscriber_route } => {
                // Validate pattern (no invalid wildcards)
                let sub_id = self.next_sub_id();
                self.subscriptions.push(Subscription {
                    pattern,
                    subscriber_route,
                    id: sub_id,
                });
                NoticeResponse::Ok { subscription_id: sub_id }
            }
            // ...
        }
    }
}
```
### Pattern Matching
KV, Queue, Notice, Stream, and Lease subscriptions, RPC worker registrations,
and Schedule live notification registrations use the shared whole-segment
wildcard matcher. The expected scheme, non-empty segments, whole-segment
`*`/`**` syntax, and structured-domain matchable depth are validated before
state mutation. Each domain permits 1,024 total registrations per session,
including exact and wildcard registrations, with a separate 128-wildcard cap.
Duplicate original registration strings are resolved before either limit.
Matching and overlap handling stay isolated by `RouteFamily`, and notifications
carry the exact concrete route. Lease uses
this matcher only for read-only `SUBSCRIBE`/`UNSUBSCRIBE`/`LIST` observation;
`ACQUIRE`/`EXTEND`/`RELEASE` remain exact three-segment operations.

```rust
/// Match a route against a pattern.
/// `*` = one segment, `**` = zero or more segments
pub fn matches_pattern(route: &str, pattern: &str) -> bool {
    let route_parts: Vec<&str> = route.split('/').collect();
    let pattern_parts: Vec<&str> = pattern.split('/').collect();
    
    match_parts(&route_parts, &pattern_parts)
}
fn match_parts(route: &[&str], pattern: &[&str]) -> bool {
    if pattern.is_empty() {
        return route.is_empty();
    }
    
    if pattern[0] == "**" {
        // Matches zero or more segments
        if match_parts(route, &pattern[1..]) {
            return true;
        }
        if !route.is_empty() {
            return match_parts(&route[1..], pattern);
        }
        false
    } else if pattern[0] == "*" {
        // Matches exactly one segment
        if route.is_empty() {
            return false;
        }
        match_parts(&route[1..], &pattern[1..])
    } else {
        // Exact match
        if route.is_empty() || route[0] != pattern[0] {
            return false;
        }
        match_parts(&route[1..], &pattern[1..])
    }
}
```
### Domain snapshots

Committed KV and readable Stream snapshot behavior, limitations, and restore
semantics are specified in [domain-snapshots.md](domain-snapshots.md).

## Authentication & TLS
### JWT Validation (Layer 2: Session)
Brokers MUST validate JWT in CONNECT handshake:
1. **Signature Validation:** Use external JWT library (e.g., `jsonwebtoken` in Rust)
   - Extract public key from configured issuer
   - Validate signature using `HS256`, `RS256`, or configured algorithm
   - Reject if signature invalid
2. **Expiration Check:** Check `exp` claim against current time
   - Reject if expired
3. **Claim Extraction:** Extract required claims:
   - `sub`: Subject identity
   - configured route-family identity claim (`tid` by default, `org_id` for Auth0 Organizations)
   - one supported permission source: configured custom permissions claim, top-level `permissions`, configured role claim array, `scp`, or `scope`
   - server-side route family from `FITZ_ROUTE_FAMILY_MAP`; the resolved family must be provisioned by `FITZ_ROUTE_FAMILIES`
4. **Permission Enforcement:** For each request, verify:
   - Request route matches a compiled permission pattern
   - A registration pattern's complete concrete-route match set is contained by one compiled permission pattern
   - Requested access is granted by the matching permission access fragment
If any check fails:
- Reject with domain error code `*001` (ERR_UNAUTHORIZED)
- Log rejection for audit
- Continue accepting subsequent requests from same session
### TLS And Browser Perimeter
Brokers deployed with runtime auth or protected admin on non-loopback binds must be protected by TLS at the network edge:
1. **WebSocket browser traffic:**
   - Clients use the public `wss://` scheme through the TLS-terminating load balancer
   - Set `FITZ_ASSUME_EXTERNAL_TLS=true` in TLS-terminated deployments. Fitz fails startup when runtime auth or protected admin is enabled on a non-loopback bind without this explicit assertion
   - Configure exact public `FITZ_WS_ALLOWED_ORIGINS` for browser WebSocket clients; Fitz defaults only to loopback local-development origins
   - HTTP headers, request bodies, WebSocket frames, and total HTTP connection lifetimes are bounded at ingress so unauthenticated clients cannot retain unlimited parser or connection resources
   - Repo-owned local Compose examples set `FITZ_ASSUME_LOCAL_LOOPBACK_EDGE=true` because Fitz binds inside a container while Docker publishes only to host loopback. The assertion requires loopback browser origins, does not enable HSTS, and is valid only for local loopback publishing
2. **TCP traffic:**
   - Use a TLS-capable load balancer, sidecar, or private trusted network for raw TCP
   - Disable raw TCP with `FITZ_TCP_ENABLED=false` when only browser traffic is needed
3. **Certificate Management:**
   - Managed by the external TLS terminator in current deployments
   - Native listener TLS and in-process certificate rotation are future enhancements
4. **Cipher Suites:**
   - Use strong modern cipher suites (TLS 1.2+)
   - Disable weak ciphers (RC4, DES, NULL)
### Session Identification
Brokers SHOULD NOT expose session IDs to clients in standard responses. Session IDs are internal implementation detail. However, for debugging and logs:
- Generate unique session ID per connection
- Track in logs for audit trail
- Use for internal state management (transactions, subscriptions)
- Discard on disconnect
## Boot & Initialization
### Boot Flow
**File:** `crates/fitz-server/src/boot/mod.rs`
```rust
pub async fn boot(config: BootConfig) -> Result<()> {
    // 1. Register SIGINT/SIGTERM before any blocking startup work
    let mut shutdown = ShutdownCoordinator::start()?;

    // 2. Initialize observability and validate configuration
    observability::init_observability()?;
    config.validate()?;

    // 3. Initialize runtime before storage so standby orchestration health can answer.
    //    Runtime drain and fatal actor failure feed the same coordinator.
    let (router, ingress, ingress_config, runtime) = runtime::init(&config)?;
    shutdown.monitor_runtime(runtime.clone());

    // 4. Start HTTP early for /targetz; WebSocket upgrades stay gated
    let http = handlers::spawn_http_listener(
        &config,
        ingress.clone(),
        ingress_config.clone(),
        runtime.clone(),
    ).await?;
    
    // 5. Acquire the Midge writer lease. Expected contention retries forever
    //    with capped backoff, while shutdown cancels the retry cleanly.
    let store = match storage::init_with_shutdown(&config, shutdown.receiver()).await? {
        StorageInitOutcome::Ready(store) => store,
        StorageInitOutcome::ShutdownRequested => return shutdown_startup().await,
    };
    runtime.mark_storage_ready();
    
    // 6. Register domains
    let domains = domains::setup(&router, &store)?;
    runtime.attach_domains(domains);
    runtime.mark_domains_ready();
    
    // 7. Start TCP after domains exist; both TCP and WebSocket require
    //    runtime.is_ready_for_traffic() before accepting work.
    if config.tcp_enabled {
        tokio::spawn(handlers::spawn_tcp_listener(
            &config,
            ingress.clone(),
            ingress_config.clone(),
        ));
    }
    
    // 8. Mark startup complete so /readyz and /healthz can pass
    runtime.mark_startup_complete();
    
    // 9. Every trigger enters explicit cleanup. SIGTERM and admin drain use
    //    graceful drain; Ctrl-C and fatal failures skip the drain delay.
    let signal = shutdown.wait().await?;
    shutdown_broker(signal, context).await?;
    
    Ok(())
}
```

`/targetz` is intentionally reachable after the HTTP listener starts and before
Midge storage is ready. It is only for a separate orchestration path that does
not route customer traffic to the waiting process. A customer-facing ALB target
group must use `/healthz`. `/readyz`, WebSocket upgrades, and TCP sessions still
require strict data-plane readiness, including active Midge writer-lease ownership.

Writer-lease contention is an expected hot-standby state. Fitz retries it
indefinitely with exponential backoff capped at five seconds plus jitter.
`/livez` and `/targetz` remain available while `/startupz`, `/healthz`, and
`/readyz` remain unavailable. Other storage-open and provisioning failures fail
startup immediately.

The shutdown coordinator is registered before lease acquisition. A standby
that receives Ctrl-C, SIGTERM, an authenticated runtime drain request, or a
fatal shutdown request stops retrying, marks standby health unavailable, closes
its early listeners, and exits without applying the active-broker drain delay.
Once startup completes, SIGTERM and authenticated runtime drain apply
`FITZ_DRAIN_GRACE_SECS` before closing ephemeral sessions. Ctrl-C and fatal
actor or active writer-lease-health failures skip that delay. Both paths join
listeners, stop domains, and explicitly shut Midge down before returning.
Startup rollback after storage acquisition uses the same explicit cleanup path.

Cancellation is cooperative between storage-open attempts and during retry
backoff, but Midge open and recovery are synchronous and are not themselves
cooperatively cancellable. Fitz therefore joins an in-flight attempt and shuts
down any Engine it returns. Session cleanup, domain joins, and backend/provider
latency can extend process termination; the operations guidance treats 90
seconds as a baseline, not an architectural upper bound.

After activation, the shutdown coordinator also monitors Midge writer-lease
renewal health. When Midge reports the lease unhealthy, Fitz withdraws
orchestration health and strict readiness and requests fatal termination without
attempting in-process lease reacquisition. Midge independently enforces the
monotonic lease-valid-until deadline during provider renewal and fails closed on
malformed cloud lease expiration. Fitz configures that deadline through
`FITZ_STORAGE_LEASE_TTL_SECS`; Midge renews at one third of the TTL.

When `FITZ_STORAGE_WRITER_GENERATION` enables Midge's writer handoff,
Fitz observes Midge's state channel and reconciles it with
`Engine::writer_state()`. `Draining` withdraws storage readiness, `Serving`
restores it if a replacement attempt is deferred, and `Retired` after a drain
transition triggers immediate broker shutdown. A `Retired` state without an
observed drain transition remains a fatal writer-lease failure. Midge owns the
transaction drain deadline; Fitz does not add its application session-drain
grace to a writer handoff.
### Configuration
**Type:** `BootConfig`
```rust
pub struct BootConfig {
    pub http_port: u16,              // WebSocket listener (default: 4090)
    pub tcp_port: u16,               // TCP listener (default: 4091)
    pub tcp_enabled: bool,           // TCP listener enabled (default: true)
    pub bind_addr: String,           // Listen address (default: "0.0.0.0")
    pub storage_path: String,        // Midge LSM path (default: "./.fitz")
    pub max_connections: usize,      // Connection limit (default: 10000)
    pub max_frame_size: usize,       // Max frame bytes (default: 1MB)
    pub channel_capacity: usize,     // Queue depth (default: 1000)
}
impl BootConfig {
    pub fn new() -> Self { /* ... */ }
    
    pub fn with_http_port(mut self, port: u16) -> Self { self.http_port = port; self }
    pub fn with_tcp_port(mut self, port: u16) -> Self { self.tcp_port = port; self }
    pub fn with_tcp_enabled(mut self, enabled: bool) -> Self { self.tcp_enabled = enabled; self }
    pub fn with_storage_path(mut self, path: String) -> Self { self.storage_path = path; self }
}
```
## Testing & Validation
### Unit Tests (Per Domain)
Each domain should have comprehensive unit tests for:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn should_parse_operation_from_message() {
        // Arrange
        let mut enc = PayloadEncoder::new();
        enc.put_u64(123);
        enc.put_string("test");
        let bytes = enc.finish();
        // Act
        let ctx = FrameContext { msg_type: 100, /* ... */ };
        let result = parse_request(&ctx, &bytes);
        // Assert
        assert!(result.is_ok());
    }
    #[test]
    fn should_encode_response() {
        // Arrange
        let response = DomainResponse::Ok { /* ... */ };
        // Act
        let bytes = encode_response(&response);
        // Assert
        assert!(!bytes.is_empty());
    }
}
```
### Integration Tests
**File:** `tests/*.rs`
```rust
#[tokio::test]
async fn should_commit_kv_transaction_with_explicit_persistence() {
    // Arrange
    let broker = start_broker(Default::default()).await;
    let client = connect_client(&broker).await;
    // Act
    client.send_connect_frame().await;
    let tx_id = client.send_begin_frame("resource", TxMode::ReadWrite).await;
    client.send_put_frame(tx_id, "key", "value").await;
    client.send_commit_frame(tx_id, CommitPersistence::Sync).await;
    // Assert
    // Verify transaction committed and value persisted
}
```
### Test Checklist
- [ ] All domain operations parse correctly
- [ ] All domain operations encode correctly
- [ ] Error responses encode correctly
- [ ] Multi-segment operations work (transactions, streams, etc.)
- [ ] Isolation works (realm/area partitioning)
- [ ] Permissions enforced (JWT claims)
- [ ] Backpressure handled (queue limits)
- [ ] Disconnect destroys session state immediately
- [ ] Clients can rebuild required state deterministically after reconnect
## Error Handling
See [error-handling.md](error-handling.md) for transport closure rules,
domain response errors, and retry/idempotency guidance.
## References
- Protocol specification: [client-spec.md](../clients/client-spec.md)
- Transport implementation: `crates/fitz-server/src/api/`
- Domain implementations: `crates/fitz-<domain>/src/domain/`
- Routing: `crates/fitz-core/src/runtime/router.rs`
- Codecs: `crates/fitz-<domain>/src/<domain>_codec*`
- Boot: `crates/fitz-server/src/boot/mod.rs`
- Tests: `tests/`

Derived Schedule parse and Stream actor retention is described in
[Derived cache retention](derived-cache-retention.md).
