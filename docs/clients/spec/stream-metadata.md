# Stream GET_METADATA (606) Response

Request layout and opcode are in [notice-stream.md](notice-stream.md).

`route` is a concrete resource, an area pattern, or a realm pattern. The
`data` layout depends on the shape. Optional values use the one-byte presence
flag followed by the value.

Concrete `stream://{realm}/{area}/{resource}`:

```
[optional u64]  first_resource_offset
[optional u64]  last_resource_offset
[u64 BE]        resource_count            (last - first + 1, or 0 when empty)
[u64 BE]        max_batch_events
[u64 BE]        max_batch_bytes
[optional u64]  ttl_seconds
[u64 BE]        area_watermark            (highest visible area offset; 0 when empty)
[u64 BE]        realm_watermark           (highest visible realm offset; 0 when empty)
```

Area pattern `stream://{realm}/{area}/*`, or realm pattern `stream://{realm}/*/*`
(alias `stream://{realm}/**`):

```
[u8]      scope                           (1 = area, 2 = realm)
[u64 BE]  next_offset                     (exclusive head; 0 when the scope is empty)
```

- `next_offset` is in the same space as `area_offset` or `realm_offset` on READ
  records. It is the offset the next commit in that scope will receive. Backlog
  for a checkpoint at offset `c` is `next_offset - (c + 1)`.
- Access requires read permission covering the whole pattern.
- A valid Stream selector outside these shapes returns `2002` `INVALID_ROUTE`.
  Malformed selectors can close the connection at ingress before the broker
  dispatches `GET_METADATA`.
- Brokers before this layout answered pattern routes with success and empty
  `data`. Treat empty `data` for a pattern as "not supported".
