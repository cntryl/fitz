# Troubleshooting

Use this guide to map symptoms to the canonical labels used by admin diagnostics.

## Canonical Labels

- `healthy`: no active pressure detected.
- `throughput`: work is moving, but the surface is load-bearing and should be watched.
- `contention`: multiple actors are competing for the same resource or route.
- `backlog_growth`: backlog or lag is growing faster than it drains.
- `stale_handoff`: a durable handoff or scheduled action is overdue.
- `dead_letter_pressure`: retries are accumulating in dead letters.
- `worker_starvation`: work is waiting for workers, sessions, or owners.
- `data_loss_risk`: reserved for cases where the control plane can see a durability gap.

## Reading A Snapshot

- `current_stage` is the canonical diagnosis label.
- `severity` tells you how urgently an operator should look.
- `trend` tells you whether the pressure is growing, steady, shrinking, or stalled.
- `explanation_hints` are deterministic fragments that describe the diagnosis and the live-versus-durable context.
- `recommended_next_query` is the first suggested read, a bounded follow-up on the resource.

## Suggested Next Steps

Each entry of `suggested_next_queries` names one read in two ways. `endpoint` is
the path of an admin API route, with the route family in its place and names
percent-encoded; `recommended_next_query` is the first such path. `mcp_tool`
names the MCP tool and arguments that read the same data; an MCP server leaves
it out when it does not offer that tool. Nothing is suggested
for an entry without a route family or with a wildcard in its route. An RPC
route with fewer than three segments has no address either, and one deeper than
an operation has only its resource events.

## What Counts As Current

A diagnosis describes the broker now. Counters that only grow (RPC timeouts and
rejections, Schedule notify and ack failures, slow Schedule requests, router
saturation, dropped notifications) set a label only when they grew within the
last 5 minutes. The broker samples them every 30 seconds. A counter increase
with no earlier sample in that window is not reported as current. The totals
since start appear in `explanation_hints` and on the stats endpoints as
information. Schedule occurrences that start skipped are information too.

Notice routes are rated by their own changes. The size of an audience is not a
problem; dropped notifications are, and they are reported for the whole broker
because they are not counted per route.

An RPC call waits only while no worker holds it. On an RPC entry, `backlog` is
the number of waiting calls and `inflight` the number that workers hold.
Workers are matched to calls by their registration pattern, wildcards included.

A lease is a `stale_handoff` only when it is still held 5 seconds or more past
its expiry. A lease that its holder renews on time is not, whatever its TTL.

Entries are kept per route family, and each entry names its `family`.

A route family that has failed serves nothing until the broker restarts. Both
troubleshooting views, and the topology of one family, list one `critical` entry
for each failed family, ahead of every other entry, and suggest the family's
statistics. The entry's `domain` is the failed domain, or `broker` when the
family has failed in several, and its explanation names them. At most 10 failed
families are listed, and the first entry says how many more there are. A family
view lists only its own.

Notice routes of any depth have their own entry. What a route has below its
resource is its `operation`, and one with fewer than three segments has no
suggested address. When one route of a resource has at least half of the
subscribers of its routes, the resource has one `route concentration` entry
instead of one for each route.

## Durable Versus Live State

- Use `ephemeral` for live coordination state that resets on disconnect or restart.
- Use `durable` for state that survives restart and is part of the persisted record.
- Use `mixed` when a diagnosis combines both durable depth and live ownership or process state.

The current troubleshooting surfaces are intentionally conservative:

- queue dead letters are best-effort persisted failure state with live retry pressure
- schedule overdue handoff is durable ownership state with live lateness
- RPC and lease pressure are mostly live coordination state
- queue backlog and stream lag can be mixed durable/live surfaces

## Domain Matrix

| Domain | Can answer now | Later |
| --- | --- | --- |
| `kv` | Open transactions, oldest idle time, owner session, recent transition history | Conflict depth, churn trends, richer ownership analysis |
| `queue` | Backlog, inflight, delayed, dead letters, oldest age, resource events, compare | Redelivery counts, delay age buckets, dead-letter transition counts, backlog age distributions, complete/reject counters |
| `rpc` | Workers registered, pending requests, oldest pending age, route spread, resource events, compare | Timeout counts, backpressure counts, wrong-correlation counts, late-response drop counts, pending depth by route |
| `lease` | Active leases, oldest lease age, resource events, compare | Waiter depth, invalid-token counts, forced-release counts, ownership churn counts |
| `stream` | Offsets, watermarks, live append sessions, resource events, compare | Lag distributions, append-session churn, replay/read latency indicators, conflict or rejection counters |
| `notice` | Active subscriptions, route fanout, resource events, compare | Unsubscribe churn, delivery failures, route concentration, notification drop counts |
| `schedule` | Enabled state, next run, last run, overdue handoff, resource events, compare | Overdue normalization counts, persistence failure counts, claim retry counts, fire-latency breakdowns |

## How To Use It

1. Start with the label, not the raw counter.
2. Check whether the diagnosis is mostly `ephemeral`, `durable`, or `mixed`.
3. Inspect the resource events endpoint for the bounded transition history.
4. Use compare when the question is "what changed?" rather than "what is broken?"
