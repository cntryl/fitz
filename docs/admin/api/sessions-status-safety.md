## Sessions & Status

Admin API routes are mounted under `/api/v1`; `/admin/...` paths are browser
routes, not API routes. Raw Prometheus is served separately on the configured
`FITZ_METRICS_BIND_ADDR:FITZ_METRICS_PORT` listener.

### List Active Sessions
```
GET /api/v1/sessions
```
Active-session snapshots expose broker-local session identity, resolved
`route_family`, and the identity claim/value used for route-family resolution.
They do not expose or synthesize a session realm; realm remains part of Fitz
routes and resource identities.

**Response**:
```json
{
  "sessions": [
    {
      "session_id": "12345",
      "route_family": 2,
      "subject": "auth0|user123",
      "identity_claim": "org_id",
      "identity_value": "org_xyz",
      "connected_at": "2026-01-31T10:00:00Z",
      "idle_seconds": 45,
      "messages_received": 1847,
      "messages_sent": 1845,
      "transport": "websocket",
      "remote_addr": "192.168.1.100:54321"
    }
  ]
}
```

There is no session detail or session-close endpoint in the current router.
Operator tooling should not call `/admin/sessions/{id}/close` or
`/api/v1/admin/sessions/{id}/close`; those paths are not implemented.

## Implemented Surface

### Health Probes
- `GET /livez` - Liveness probe.
- `GET /targetz` - Scheduling/orchestration health for a non-serving standby; not a customer load-balancer admission gate.
- `GET /healthz` - Deployment-safe health gate.
- `GET /readyz` - Readiness probe.
- `GET /startupz` - Startup probe.
- `GET /health` - Legacy health alias.

### Session And Feature Routes
- `POST /api/v1/session` - Admin login.
- `GET /api/v1/session` - Current admin session.
- `DELETE /api/v1/session` - Admin logout.
- `GET /api/v1/features` - Admin feature metadata.

### Runtime And Observability Routes
- `GET /api/v1/{family}/activity` - Six five-minute groups of operation counts for one authorized numeric Route Family. See [Route Family activity](overview-probes-metrics.md#route-family-activity).
- `GET /api/v1/{family}/metrics` - Structured metrics for one authorized family.
- `GET /api/v1/all/metrics` - Broker-wide structured metrics; wildcard authority required.
- `POST /api/v1/runtime/drain` - Begin the planned runtime drain and continue automatically through session, listener, domain, and storage shutdown after the configured grace. Every live session receives a `GOAWAY` control message (code 0054 `DRAINING`, the remaining grace in milliseconds, and the configured close reason) the moment the drain begins.
- `GET /api/v1/stats` - Global broker and domain statistics.
- `GET /api/v1/{family}/stats` - Family-scoped broker and domain statistics. Some values are counted for the whole broker only; `unavailable_fields` lists their JSON pointers, and their zeros mean unknown. A count that is taken from a bounded page of rows, such as `/domains/rpc/workers_registered`, is listed too when the family has more rows than the page holds; its value is then only a lower bound. `GET /api/v1/{family}/{scheme}/stats` lists them relative to its own object.
- `GET /api/v1/topology` - Messaging topology. A total since the broker started marks a lane as under pressure only while it grew within the same recent window that troubleshooting judges; the totals are still shown as counters. Each such increase is also a counter of its lane with a key that starts with `recent_`. The console lists the lanes under pressure in its "Whole broker" section. Schedule and Stream latency is counted for the whole domain, not for one resource. Requests over 100 ms count as pressure when there are three of them in the window, or a quarter of at least five requests. It lists a bounded page of resources. Its lane counters are the counts that the route families published; values that only the page tells, such as `streams_active` and the Notice subscriptions, and values that a failed family leaves unknown, are listed in `unavailable_fields` when they are incomplete.
- `GET /api/v1/{family}/topology` - Family-scoped messaging topology. `broker`, the lanes and their states come from the family's own numbers. Values counted for the whole broker only are listed in `unavailable_fields` as JSON pointers, such as `/lanes/1/counters/2/value`, and their zeros mean unknown. The MCP tool `get_topology` with a `route_family` does the same.
- `GET /api/v1/troubleshooting` - Global troubleshooting guidance.
- `GET /api/v1/{family}/troubleshooting` - Family-scoped troubleshooting guidance.
- `GET /api/v1/search` - [Search resource names by route prefix](#admin-search).
- `GET /api/v1/sessions` - Active sessions.
- `GET /api/v1/{family}/sessions` - Active sessions for one authorized family.

Family-scoped troubleshooting (and the `diagnostics` block of family-scoped
stats and topology) analyzes only state that carries the requested route
family. Broker-wide counters, latency histograms, and router saturation are not
attributable to a family and are excluded, so a family with no hotspots reports
`healthy` with reduced confidence rather than the full confidence of the global
check.

### Admin Search
`GET /api/v1/search?q={path}` searches names from their start and
case-sensitively. Complete segments of `realm/area/resource/operation` match
exactly and the last one matches by prefix:

| `q` | Returns |
| --- | ------- |
| `pro` | realms starting with `pro` |
| `prod/ord` | areas of `prod` starting with `ord` |
| `prod/orders/order-001` | resources of `prod/orders` starting with `order-001` |
| `prod/rpc/billing/ref` | operations of that resource starting with `ref` (Schedule, RPC and Notice) |

A route as the pages display it, such as `kv://prod/orders`, is accepted: the
scheme, in any case, selects the domain, and it is an error if it contradicts `domain`.

`realm` and `area` go before the path in `q`; `resource` and `operation` are
exact filters on what it finds. `route_family` and the caller's grant are
applied first, then the path, then `limit`, so one family cannot push another
out of a filtered search.

Each domain returns its own page, ordered by name and then route family.
`domains[]` gives a `next_cursor` when a domain may hold more, to send back with
`domain`, the other parameters unchanged. A page can be empty and still have a
cursor. `unavailable` says why part of a domain was not searched, or that recent
changes may be missing: Queue and RPC rows are requested from their
families, which get one second together to answer. Only
`truncated: false` with no results means that nothing matches.

Stream, KV and Queue names include stored resources. A Queue that has no
messages can still be listed while storage holds rows of it. Wildcard
subscriptions and registrations name no resource; a wildcard operation of a
resource, and for Notice the whole rest of a pattern such as `a/b`, matches by
its own text.

Sessions match the start of their id, subject or identity value with the whole
of `q`, slashes included, so `team/al` and `spiffe://td/svc` find identities. A
scheme that names no domain is plain text. At most 10000 sessions are
examined.

Ids are not names. `GET /api/v1/search?id={id}` looks one up exactly: a session
id, a KV `tx_id`, the `message_id` of an in-flight or dead-lettered Queue
message, the `correlation_id` of a pending RPC call, or the `owner_id` of a
held lease or the id of the session that holds it. It takes `route_family`, `domain` and `limit` only besides `id`.
It reads no storage: ready and delayed Queue messages, messages of Queues that
are not loaded and Stream records are not found. It examines at most 10000 rows
of a kind in a route family, and says in `unavailable` when it left some out.

The Admin UI uses the same search for the filter box of the domain pages, with
the page's domain, route family, realm and area.

### Domain Routes
Domain routes are always family-scoped: `/api/v1/{family}/{scheme}/...`.
`{family}` is a provisioned route-family number, or the literal `all` for a
wildcard admin session reading across families. `{scheme}` is one of `kv`,
`queue`, `notice`, `stream`, `rpc`, `lease`, or `schedule`. A bare
`/api/v1/{scheme}/...` path is not a route: the family segment is required and
the handler answers 404.

- `GET /api/v1/{family}/{scheme}/stats` - Domain statistics.
- `GET /api/v1/{family}/{scheme}/realms` - Realm collection.
- `GET /api/v1/{family}/{scheme}/realms/{realm}` - Realm detail.
- `GET /api/v1/{family}/{scheme}/realms/{realm}/areas` - Area collection.
- `GET /api/v1/{family}/{scheme}/realms/{realm}/areas/{area}` - Area detail.
- `GET /api/v1/{family}/{scheme}/realms/{realm}/areas/{area}/resources` - Resource collection.
- `GET /api/v1/{family}/{scheme}/realms/{realm}/areas/{area}/resources/{resource}` - Resource detail.
- `GET /api/v1/{family}/{scheme}/realms/{realm}/areas/{area}/resources/{resource}/events` - Resource timeline events.
- `GET /api/v1/{family}/stream/realms/{realm}/watermarks` - Stream realm watermarks.
- `GET /api/v1/{family}/stream/realms/{realm}/areas/{area}/watermarks` - Stream area watermarks.
- `GET /api/v1/{family}/stream/search` - Stream search.
- `GET /api/v1/{family}/kv/realms/{realm}/areas/{area}/resources/{resource}/transactions` - Live KV transactions.
- `GET /api/v1/{family}/kv/realms/{realm}/areas/{area}/resources/{resource}/rows` - KV rows.
- `GET /api/v1/{family}/kv/realms/{realm}/areas/{area}/resources/{resource}/value` - One KV value.
- `GET /api/v1/{family}/kv/realms/{realm}/areas/{area}/resources/{resource}/prefix` - KV prefix scan.
- `GET /api/v1/{family}/stream/realms/{realm}/areas/{area}/resources/{resource}/records` - Stream records.
- `GET /api/v1/{family}/schedule/realms/{realm}/areas/{area}/resources/{resource}/executions` - Schedule executions.
- `GET /api/v1/{family}/notice/realms/{realm}/areas/{area}/resources/{resource}/subscriptions` - Live Notice subscriptions.
- `GET /api/v1/{family}/rpc/realms/{realm}/areas/{area}/resources/{resource}/operations` - RPC operations.
- `GET /api/v1/{family}/rpc/realms/{realm}/areas/{area}/resources/{resource}/operations/{operation}` - RPC operation detail.
- `GET /api/v1/{family}/rpc/realms/{realm}/areas/{area}/resources/{resource}/operations/{operation}/workers` - RPC operation workers.
- `GET /api/v1/{family}/rpc/pending` - Live pending RPC requests.
- `GET /api/v1/{family}/schedule/missed` - Missed schedule occurrences.
- `GET /api/v1/{family}/{scheme}/realms/{realm}/areas/{area}/resources/{resource}/compare` - Resource comparison view.
- `POST /api/v1/{family}/schedule/realms/{realm}/areas/{area}/resources/{resource}/operations/{operation}/run` - Run a schedule occurrence now.
- `GET /api/v1/{family}/rpc/calls` - RPC call observations.
- `GET /api/v1/{family}/lease/search` - Lease search.
- `GET /api/v1/{family}/notice/deliveries` - Notice delivery observations.
- `GET /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/inflight` - Live queue inflight entries.
- `GET /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters` - Queue dead letters.
- `POST /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters/{message_id}/replay` - Replay a queue dead letter.
- `DELETE /api/v1/{family}/queue/realms/{realm}/areas/{area}/resources/{resource}/dead-letters/{message_id}` - Purge a queue dead letter.

#### Paging the name lists

The realm, area and resource collections of `lease`, `schedule`, `notice`, `rpc`
and `queue` accept `limit` and `cursor`. Without either, a collection holds every
row, as before.

- Rows are sorted by name, and a name is one row, also when several route
  families hold it in an `all` view.
- `limit` is at most 100 and defaults to 50 when only `cursor` is sent.
- `next_cursor` is present while another page follows. Send it as `cursor` to
  the same list. It is opaque. A damaged cursor, or one of another domain, route
  family, realm, area or level, is refused with 400.
- A cursor is a position in the name order, not an offset. A name that exists
  while a client pages through the list is returned exactly once. Names that
  appear or disappear in the meantime may or may not be returned.
- The lists are live views. Each page is read on its own, and a page reports a
  failed family as the unpaged list does.

The KV and Stream collections take no paging parameters. Page their names with
`/inventory`.

The admin UI's Lease, Schedule, Notice, RPC and Queue pages load one page of 50
names at a time, with **Next page** and **First page**. Sorting a column sorts
the names of the page shown. The search box searches all names on the server.

The current router does not implement admin commands for forcing KV rollback,
Notice subscription cancellation, RPC request cancellation, Lease release, or
Session close.

### Families that do not answer

Queue and RPC families publish their admin rows on request, and an answer waits
a bounded time for them. A family that is running but slow or stuck keeps the
rows it published earlier. A JSON answer that read them has an `unanswered`
object, by domain:

```json
{ "unanswered": { "queue": "Route families 3, 7 did not answer in time, so recent changes may be missing" } }
```

This holds for Queue and RPC lists, details, events and comparisons, for stats,
structured metrics, topology and troubleshooting guidance. Admin search says the
same in each domain's `unavailable`. An answer for one domain names that domain
only. The field is absent when every asked family answered.

A silent family is not a failed one. A failed family is not asked, is never
listed here, and stays failed until the broker restarts. MCP tools read the
cached rows without asking the families, so they do not have this field. The
Prometheus metrics listener does not have it either.

### Fault-Injection Routes
These routes rehearse fail-closed behavior in tests. They are compiled into the
broker but answer 404 unless the process starts with
`FITZ_DESTROYER_FAILPOINTS=enabled`. When enabled they require a wildcard
admin session and a same-origin request, exactly like the other mutating admin
routes. A successful call panics a live domain actor, or every domain actor at
once, which fails those actors closed and marks readiness unhealthy. Never
enable them on a broker that serves
traffic.

- `POST /destroyer/failpoints/{scheme}-actor-panic` - Panic every actor of one domain, where `{scheme}` is `kv`, `queue`, `notice`, `stream`, `rpc`, `lease`, or `schedule`.
- `POST /destroyer/failpoints/all-domain-actor-panic` - Panic every actor of every domain.
- `POST /destroyer/failpoints/stream-family-{family}-actor-panic` - Panic one Stream family actor.
- `POST /destroyer/failpoints/rpc-family-{family}-actor-panic` - Panic one RPC family actor.

## Safety

Admin read routes require an authenticated admin principal unless admin auth is
explicitly open. Mutating routes also require same-origin validation. Probe
routes are intentionally unauthenticated for deployment health checks.
