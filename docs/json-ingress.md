# JSON ingress and compatibility boundaries

REST and WebSocket payloads for Binance, OKX, Bybit, Bitget, and Hyperliquid use
`ccxt_core::json::JsonValue` (`sonic_rs::Value`) throughout the internal ingress
and normalization path.

```text
REST response bytes ─┐
                     ├─> checked Sonic parse -> venue parser -> typed model
WebSocket frame bytes ┘                              └─> Serde raw `info` at egress
```

HTTP native methods (`fetch_native`, `get_native`, `post_native`, `put_native`,
and `delete_native`) return an `HttpResponse` whose status, headers, and body are
separate. JSON bodies are parsed once from bounded response bytes. The legacy
HTTP methods call the native methods and convert only their final result.

`WsClient::receive` dequeues a Sonic value. `receive_legacy` is the explicit raw
Serde compatibility path. Venue routing channels also carry Sonic values; text
and binary frames are parsed directly from bytes after size and depth checks.

Serde JSON remains intentional for:

- outbound REST bodies and query/signature inputs;
- WebSocket subscription, login, and authentication messages;
- existing public raw-JSON return values;
- public model `info` fields, converted only after typed normalization.

Sonic semantics are canonical for duplicate keys, so a legacy value reflects
the already-resolved Sonic tree (the last duplicate value wins). Sonic also
canonicalizes JSON negative zero to numeric zero in its DOM. Neither behavior
causes a second parse.

The deterministic five-venue benchmark is available with:

```bash
RUSTFLAGS="-C target-cpu=native" \
  cargo bench -p ccxt-exchanges --bench sonic_ingress_five_venues
```

It separately measures Serde parsing, Sonic parsing, Sonic parsing plus typed
normalization, and Sonic parsing plus the optional Serde compatibility egress
for REST and WebSocket corpora from all five venues.
