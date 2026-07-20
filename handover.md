# Handover: Native Sonic REST + WebSocket Ingress for Five Venues

## Mission

Create a new branch that makes `sonic_rs::Value` the canonical internal JSON DOM for **all REST and WebSocket ingress** across these five venues:

1. Binance
2. OKX
3. Bybit
4. Bitget
5. Hyperliquid

The non-negotiable design is:

```text
REST bytes ────────┐
                   ├─> sonic_rs parser -> sonic_rs::Value -> venue normalization -> typed public model
WebSocket bytes ───┘                                                    └─> serde_json::Value only at explicit legacy/public boundaries
```

Keep outbound request serialization on `serde_json` initially, especially for signed/private endpoints, until byte-for-byte compatibility is proven with fixtures.

---

## Repository and branch

Repository:

```text
https://github.com/charles-achilefu/ccxt-sonic-rust
```

Use the existing Sonic WebSocket branch as the base:

```bash
cd ~/src/ccxt-sonic-rust
git fetch origin --prune
git switch agent/sonic-ws-ingress
git pull --ff-only origin agent/sonic-ws-ingress
git switch -c agent/sonic-native-ingress-five-venues
```

If the repository is not cloned yet:

```bash
mkdir -p ~/src
cd ~/src
git clone --branch agent/sonic-ws-ingress \
  https://github.com/charles-achilefu/ccxt-sonic-rust.git
cd ccxt-sonic-rust
git switch -c agent/sonic-native-ingress-five-venues
```

Do not commit directly to `main` or `agent/sonic-ws-ingress`.

---

# Mandatory GitNexus workflow

## Codex MCP setup in WSL2

GitNexus, Node, Codex, Cargo, and the repository must all run inside the same WSL2 distribution. Do not configure the MCP server only on the Windows side.

One-time setup:

```bash
# Run inside WSL2.
node --version
npm --version
codex mcp add gitnexus -- npx -y gitnexus@latest mcp
```

Equivalent Codex configuration in `~/.codex/config.toml`:

```toml
[mcp_servers.gitnexus]
command = "npx"
args = ["-y", "gitnexus@latest", "mcp"]
```

GitNexus can also configure supported editors automatically:

```bash
npx -y gitnexus@latest setup
```

## Always refresh the index

At the beginning of the work, after every substantive refactor, after rebases or merges, and before final review:

```bash
cd ~/src/ccxt-sonic-rust
npx -y gitnexus@latest analyze
npx -y gitnexus@latest status
npx -y gitnexus@latest list
```

If the repository already uses GitNexus embeddings, preserve that mode when refreshing:

```bash
npx -y gitnexus@latest analyze --embeddings
```

Use `--force` only when the index appears corrupt or does not reflect the checked-out `HEAD`:

```bash
npx -y gitnexus@latest analyze --force
```

If Codex still reports stale data after a refresh, restart the Codex/MCP session.

## Required MCP usage

Use GitNexus MCP tools as the primary architecture and blast-radius source—not raw grep alone.

Before editing:

1. Call `list_repos` and select this repository explicitly if multiple repositories are indexed.
2. Call `query` for:
   - REST response processing
   - WebSocket message ingress
   - exchange response parsing
   - raw `info` field construction
   - signed request serialization
3. Call `context` for every central symbol before changing it.
4. Call `impact` before editing each central function, method, trait, or public type.
5. Report and account for any HIGH or CRITICAL impact result.

At minimum, inspect the impact of:

```text
HttpClient::process_response_with_limit
HttpClient::fetch
HttpClient::fetch_once
HttpClient::get
HttpClient::post
WsClient::parse_ingress_json
WsClient::start_message_loop
WsClient::receive
ParseError
all five venue response-check/parser entrypoints
all five venue WebSocket event parser entrypoints
```

Before each commit and before handoff:

1. Run the GitNexus `detect_changes` MCP tool.
2. Confirm the affected symbols and execution flows match the intended scope.
3. Refresh the index again with `npx gitnexus analyze`.

Never rename shared symbols with blind search-and-replace. Use GitNexus `rename` with a dry run when a true rename is required.

---

# Architectural rules

## Canonical internal types

Use these names consistently:

```rust
ccxt_core::json::JsonValue       // sonic_rs::Value: inbound/internal
ccxt_core::json::LegacyJsonValue // serde_json::Value: public/legacy boundary
```

Do not use a bare `Value` import in a module that handles both inbound and outbound JSON. Use explicit aliases:

```rust
use ccxt_core::json::JsonValue as IngressJsonValue;
use serde_json::Value as OutboundJsonValue;
```

## Directional ownership

### Sonic-owned data

The following must use `sonic_rs::Value`:

- REST response JSON after HTTP body collection
- REST success envelopes
- REST error envelopes while inspecting venue error fields
- WebSocket text frame JSON
- WebSocket binary frame JSON
- WebSocket channel payloads between the socket reader and venue parser
- Venue-specific response/event parsers
- Internal raw-response caches used before normalization
- Field extraction and normalization logic

### Serde-JSON-owned data

Keep the following on `serde_json` in this branch:

- REST request bodies
- WebSocket subscription messages
- WebSocket authentication/login messages
- Private/signed action payloads
- Any bytes used to calculate or verify request signatures
- Existing public raw-JSON compatibility APIs
- Existing public model `info` fields where their declared type is `serde_json::Value`

## Boundary rule

Never convert a Sonic DOM to a Serde DOM before venue parsing.

Correct:

```text
bytes -> sonic_rs::Value -> parse fields -> construct domain model
                                      └-> convert only final raw `info` subvalue if required
```

Incorrect:

```text
bytes -> sonic_rs::Value -> serde_json::Value -> venue parser
```

Also forbidden:

```text
sonic_rs::Value -> JSON text/Vec<u8> -> serde_json parse
```

Use an in-memory Serde conversion at the explicit boundary instead.

## Duplicate keys

Sonic and Serde JSON can differ for duplicate object keys. For this branch:

- Sonic semantics are canonical for ingress.
- Legacy `serde_json::Value` output reflects the already-parsed Sonic result.
- Add explicit duplicate-key regression tests and document the behavior.

## Safety

Use checked parsing:

```rust
sonic_rs::from_slice(...)
```

Do not use `from_slice_unchecked` for exchange/network input.

Preserve response/frame size limits and the existing WebSocket nesting limit.

---

# Implementation plan

## 1. Cargo dependencies

The workspace should retain Sonic centrally:

```toml
# Cargo.toml
[workspace.dependencies]
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
sonic-rs = "0.5.8"
```

`ccxt-core` requires Sonic as a production dependency:

```toml
# ccxt-core/Cargo.toml
[dependencies]
serde = { workspace = true }
serde_json = { workspace = true }
sonic-rs = { workspace = true }
```

Do not add `ratatui`, `crossterm`, live capture tools, or benchmark-only network dependencies to normal production dependencies. Move them to `dev-dependencies`, an example-only crate, or a dedicated tool crate.

`ccxt-exchanges` should normally import the canonical type through `ccxt-core::json`. Add a direct Sonic dependency there only if a venue genuinely needs a Sonic API or macro that is not exposed by `ccxt-core`.

---

## 2. Add the JSON boundary module

Create `ccxt-core/src/json.rs`:

```rust
//! Canonical JSON types and explicit compatibility boundaries.

use crate::error::{Error, ParseError, Result};

/// Canonical JSON DOM for REST and WebSocket ingress and internal parsing.
pub type JsonValue = sonic_rs::Value;

/// Legacy/public JSON DOM used only at explicit compatibility boundaries.
pub type LegacyJsonValue = serde_json::Value;

/// Parse untrusted network JSON into the canonical Sonic DOM.
#[inline]
pub fn from_slice(bytes: &[u8]) -> Result<JsonValue> {
    sonic_rs::from_slice(bytes)
        .map_err(ParseError::sonic_json)
        .map_err(Error::from)
}

/// Convert the canonical Sonic DOM to the public/legacy Serde JSON DOM.
///
/// This walks and allocates a second tree. Never call it before venue
/// normalization or inside an avoidable hot-path loop.
#[inline]
pub fn to_legacy(value: &JsonValue) -> Result<LegacyJsonValue> {
    serde_json::to_value(value)
        .map_err(ParseError::from)
        .map_err(Error::from)
}

/// Convert only an optional final raw-info subdocument.
#[inline]
pub fn optional_to_legacy(value: Option<&JsonValue>) -> Result<Option<LegacyJsonValue>> {
    value.map(to_legacy).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_native_and_converts_only_at_boundary() {
        let native = from_slice(br#"{"price":"100.25","n":3,"ok":true}"#).unwrap();
        assert_eq!(native["price"].as_str(), Some("100.25"));

        let legacy = to_legacy(&native).unwrap();
        assert_eq!(legacy, serde_json::json!({
            "price": "100.25",
            "n": 3,
            "ok": true
        }));
    }
}
```

Expose it from `ccxt-core/src/lib.rs`:

```rust
pub mod json;

pub use json::{JsonValue, LegacyJsonValue};
```

Do **not** re-export Sonic as though it were Serde JSON. Keep the directional names visible.

---

## 3. Add a Sonic parse-error variant

Update `ccxt-core/src/error/parse.rs` without removing the existing Serde JSON error conversion, because outbound serialization and legacy conversion still use it.

Add:

```rust
/// Failed to deserialize inbound JSON with sonic-rs.
#[error("Failed to deserialize JSON with sonic-rs: {0}")]
SonicJson(Cow<'static, str>),
```

Add the constructor:

```rust
impl ParseError {
    pub fn sonic_json(error: sonic_rs::Error) -> Self {
        Self::SonicJson(Cow::Owned(error.to_string()))
    }
}
```

Do not erase whether an error came from inbound Sonic parsing versus outbound/legacy Serde JSON handling.

---

## 4. Refactor the HTTP response lifecycle

### Goal

The current response body is already streamed into a bounded `Vec<u8>`. Preserve that transport behavior, then parse the bytes once into `sonic_rs::Value`.

Do not use `reqwest::Response::json()`.

Do not inject synthetic `responseHeaders` into the native exchange body. Keep status and headers structurally separate.

### Add native HTTP response types

Add to `ccxt-core/src/http_client/response.rs` or a dedicated `types.rs`:

```rust
use crate::error::{Error, ParseError, Result};
use crate::json::{self, JsonValue, LegacyJsonValue};
use reqwest::{StatusCode, header::HeaderMap};

#[derive(Debug)]
pub enum HttpResponseBody {
    Json(JsonValue),
    Text(String),
    Empty,
}

impl HttpResponseBody {
    pub fn as_json(&self) -> Option<&JsonValue> {
        match self {
            Self::Json(value) => Some(value),
            Self::Text(_) | Self::Empty => None,
        }
    }

    pub fn into_json(self) -> Result<JsonValue> {
        match self {
            Self::Json(value) => Ok(value),
            Self::Text(_) => Err(Error::from(ParseError::invalid_format(
                "response_body",
                "expected JSON response but received text",
            ))),
            Self::Empty => Err(Error::from(ParseError::invalid_format(
                "response_body",
                "expected JSON response but received an empty body",
            ))),
        }
    }
}

#[derive(Debug)]
pub struct HttpResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: HttpResponseBody,
}

impl HttpResponse {
    pub fn json(&self) -> Option<&JsonValue> {
        self.body.as_json()
    }

    pub fn into_json(self) -> Result<JsonValue> {
        self.body.into_json()
    }

    /// Explicit legacy/public compatibility boundary.
    pub fn into_legacy_value(
        self,
        include_response_headers: bool,
    ) -> Result<LegacyJsonValue> {
        let mut value = match self.body {
            HttpResponseBody::Json(value) => json::to_legacy(&value)?,
            HttpResponseBody::Text(text) => LegacyJsonValue::String(text),
            // Preserve the previous empty-body fallback behavior.
            HttpResponseBody::Empty => LegacyJsonValue::String(String::new()),
        };

        if include_response_headers {
            if let LegacyJsonValue::Object(ref mut object) = value {
                object.insert(
                    "responseHeaders".to_owned(),
                    super::headers::headers_to_json(&self.headers),
                );
            }
        }

        Ok(value)
    }
}
```

If `headers_to_json` is private, change it to `pub(crate)` rather than duplicating it.

### Parse the response bytes once

Refactor `HttpClient::process_response_with_limit` into the native response implementation:

```rust
pub(crate) async fn process_response_with_limit(
    &self,
    response: reqwest::Response,
    url: &str,
) -> Result<HttpResponse> {
    let status = response.status();
    let headers = response.headers().clone();
    let max_size = self.config().max_response_size;

    if let Some(content_length) = response.content_length()
        && content_length > max_size as u64
    {
        return Err(Error::invalid_request(format!(
            "Response size {content_length} bytes exceeds limit {max_size} bytes"
        )));
    }

    let body_bytes = self
        .stream_response_with_limit(response, url, max_size)
        .await?;

    let body = if body_bytes.is_empty() {
        HttpResponseBody::Empty
    } else {
        match crate::json::from_slice(&body_bytes) {
            Ok(value) => HttpResponseBody::Json(value),
            Err(_) => HttpResponseBody::Text(
                String::from_utf8_lossy(&body_bytes).into_owned(),
            ),
        }
    };

    if !status.is_success() {
        return Err(Self::handle_http_error(status, &headers, &body));
    }

    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}
```

Retain the existing body preview and structured tracing, but do not allocate the full body string merely for successful JSON parsing.

### Error handling stays native

Refactor the handler signature:

```rust
fn handle_http_error(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
    body: &HttpResponseBody,
) -> Error
```

Read JSON fields from `body.as_json()`:

```rust
let json = body.as_json();

let exchange_code = json
    .and_then(|value| value.get("code"))
    .and_then(JsonValue::as_i64);

let exchange_msg = json
    .and_then(|value| value.get("msg"))
    .and_then(JsonValue::as_str)
    .map(str::to_owned);
```

Read `retry-after` from the real response header rather than from a synthetic JSON field:

```rust
use reqwest::header::RETRY_AFTER;

let retry_after = headers
    .get(RETRY_AFTER)
    .and_then(|value| value.to_str().ok())
    .and_then(|value| value.parse::<u64>().ok());
```

### Native and legacy request methods

Outbound request bodies remain `Option<serde_json::Value>` and continue using `serde_json::to_string`.

Make the native path authoritative:

```rust
pub async fn fetch_native(
    &self,
    url: &str,
    method: reqwest::Method,
    headers: Option<reqwest::header::HeaderMap>,
    body: Option<serde_json::Value>,
) -> Result<HttpResponse> {
    // Move the current retry, timeout, rate-limit, circuit-breaker,
    // send, and response-processing flow here without changing behavior.
}

pub async fn get_native(
    &self,
    url: &str,
    headers: Option<reqwest::header::HeaderMap>,
) -> Result<HttpResponse> {
    self.fetch_native(url, reqwest::Method::GET, headers, None)
        .await
}

pub async fn post_native(
    &self,
    url: &str,
    headers: Option<reqwest::header::HeaderMap>,
    body: Option<serde_json::Value>,
) -> Result<HttpResponse> {
    self.fetch_native(url, reqwest::Method::POST, headers, body)
        .await
}
```

Add analogous `put_native` and `delete_native` methods.

Keep the existing methods as explicit legacy wrappers if source compatibility is required:

```rust
pub async fn get(
    &self,
    url: &str,
    headers: Option<reqwest::header::HeaderMap>,
) -> Result<serde_json::Value> {
    self.get_native(url, headers)
        .await?
        .into_legacy_value(self.config().return_response_headers)
}
```

Implement `post`, `put`, `delete`, and `fetch` in the same direction. Do not make a native method call a legacy method.

Re-export native response types from `ccxt-core/src/http_client/mod.rs`.

---

## 5. Make WebSocket ingress natively Sonic

The base branch already uses Sonic to parse inbound frames, but currently asks Sonic to construct `serde_json::Value`. Change that destination to `sonic_rs::Value`.

In `ccxt-core/src/ws_client/mod.rs`:

```rust
use crate::json::{JsonValue, LegacyJsonValue};
```

Change only inbound channel types:

```rust
message_tx: tokio::sync::mpsc::Sender<JsonValue>,
message_rx: std::sync::Arc<
    tokio::sync::RwLock<tokio::sync::mpsc::Receiver<JsonValue>>,
>,
```

Keep outbound types on Serde JSON:

```rust
pub async fn subscribe(
    &self,
    channel: String,
    symbol: Option<String>,
    params: Option<std::collections::HashMap<String, LegacyJsonValue>>,
) -> Result<()>;

pub async fn send_json(&self, json: &LegacyJsonValue) -> Result<()>;
```

Change the ingress parser:

```rust
#[inline]
fn parse_ingress_json(
    payload: &[u8],
) -> std::result::Result<JsonValue, IngressJsonError> {
    Self::validate_ingress_json_depth(payload)?;
    Ok(sonic_rs::from_slice(payload)?)
}
```

Update `send_with_backpressure` to accept `JsonValue`.

Make the native receiver the default internal API:

```rust
pub async fn receive(&self) -> Option<JsonValue> {
    let mut receiver = self.message_rx.write().await;
    receiver.recv().await
}
```

Add an explicit legacy boundary rather than silently converting every message:

```rust
pub async fn receive_legacy(&self) -> Result<Option<LegacyJsonValue>> {
    let Some(value) = self.receive().await else {
        return Ok(None);
    };

    crate::json::to_legacy(&value).map(Some)
}
```

All five venue implementations must call native `receive()` and parse `JsonValue` directly.

Preserve:

- direct parsing from text-frame bytes
- direct parsing from binary-frame bytes
- ingress depth validation
- invalid-payload counter
- invalid-frame recovery
- backpressure behavior
- message/frame size limits

Do not change outbound subscription/auth serialization in this step.

---

# Five-venue migration

## General venue pattern

Inbound parser modules:

```rust
use ccxt_core::json::JsonValue;

pub fn parse_ticker(value: &JsonValue) -> Result<Ticker> {
    // Extract all normalized fields directly from Sonic.

    // Convert only the smallest required raw `info` document at final egress.
    let info = ccxt_core::json::to_legacy(value)?;

    // Construct public type.
    todo!()
}
```

Mixed ingress/outbound modules:

```rust
use ccxt_core::json::JsonValue as IngressJsonValue;
use serde_json::Value as OutboundJsonValue;
```

Never globally replace `serde_json::Value` with Sonic in signing or request-building code.

## Binance

Migrate to native Sonic:

- shared REST response/error checking
- market, ticker, order book, trades, OHLCV, balances, orders, positions, funding and other response parsers
- WebSocket market and account event parsing
- all calls from venue code to `HttpClient::{get,post,...}` should use native variants
- rate-limit extraction must use real `HeaderMap` from `HttpResponse`

Keep Serde JSON:

- request body construction
- signed request serialization
- WebSocket subscription and authentication payloads
- public/raw compatibility return values

## OKX

Migrate to native Sonic:

- `code`, `msg`, and `data` response-envelope checks
- REST parsers
- WebSocket event envelope and `data` parsing
- public and private native HTTP calls

Keep Serde JSON:

- request bodies
- signature prehash/body bytes
- login, subscribe, and unsubscribe messages

## Bybit

Migrate to native Sonic:

- `retCode`, `retMsg`, `result`, `list`, and cursor response parsing
- REST response parsers
- WebSocket topic/data event parsing

Keep Serde JSON:

- outbound request bodies
- signing inputs
- subscription/auth messages

## Bitget

Migrate to native Sonic:

- `code`, `msg`, and `data` response checks
- REST response parsers
- WebSocket `arg`/`data` event parsing

Keep Serde JSON:

- outbound request bodies
- signing inputs
- WebSocket subscription/auth payloads

## Hyperliquid

Hyperliquid is the fifth venue and must be included fully.

Migrate to native Sonic:

- `ccxt-exchanges/src/hyperliquid/parser.rs`
- inbound response handling in `rest.rs`
- inbound error inspection in `error.rs`
- inbound WebSocket frame/event parsing in `ws.rs` and `ws_exchange_impl.rs`
- all native REST responses from `/info` and `/exchange`

Keep Serde JSON without alteration until signature fixtures prove equivalence:

- `auth.rs` action payloads
- `signed_request.rs`
- request maps and action objects in `rest.rs`
- signed `/exchange` request body serialization
- WebSocket subscription/auth messages

Hyperliquid signing is especially sensitive to action/body representation. Do not migrate its outbound serialization in this branch.

---

# Public model `info` fields

Many existing domain types expose raw `info` fields as `serde_json::Value` or collections containing it. These are explicit egress boundaries.

Rules:

1. Extract all typed fields from Sonic first.
2. Convert raw data only when constructing the final public model.
3. Convert the smallest useful subdocument—not automatically the entire venue envelope.
4. Avoid duplicate conversion when several normalized fields come from the same payload.
5. If an `info` field is optional and the caller does not require it by contract, consider leaving it absent rather than converting a large DOM.
6. Do not change public `info` field types in this branch unless GitNexus impact analysis and tests show the change is intentionally safe.

Example:

```rust
pub fn parse_trade(event: &JsonValue) -> Result<Trade> {
    let data = event.get("data").unwrap_or(event);

    let id = data
        .get("id")
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_owned();

    // Extract price, amount, side, symbol, timestamp, etc. from `data` here.

    // Boundary occurs only now, and only for `data`, not the full event envelope.
    let raw_info = ccxt_core::json::to_legacy(data)?;

    // Adapt to the exact public model's info field shape.
    todo!()
}
```

---

# Tests required

## Core JSON tests

Add tests for:

- objects, arrays, strings, booleans, null
- Unicode and escaped strings
- `i64::MIN`, `i64::MAX`, and `u64::MAX`
- large exponents and small fractions
- negative zero
- invalid UTF-8
- trailing non-whitespace
- duplicate keys
- exact 127/128 WebSocket depth boundary
- Sonic-to-Serde boundary conversion

## HTTP tests

Use the existing mock server infrastructure and verify:

- successful JSON parses into `JsonValue`
- a JSON error response is inspected while still Sonic
- a text error response remains text
- empty responses are handled deliberately
- response-size limits still work
- `retry-after` is read from real headers
- legacy methods convert only at the wrapper boundary
- `return_response_headers` remains compatible for legacy callers
- no response path calls `serde_json::from_slice` before the boundary

## WebSocket tests

Verify:

- text frames produce `sonic_rs::Value`
- binary frames parse directly without `Vec -> String`
- invalid frames are counted and skipped
- valid messages after invalid frames are delivered
- the native channel carries Sonic values
- `receive_legacy` converts only after dequeue
- depth 127 succeeds and depth 128 fails

## Per-venue differential fixtures

For each of the five venues, add fixture corpora for at least:

- ticker
- order book
- trade
- OHLCV/candle
- balance/account
- order update
- common error response

For WebSocket-capable flows, include public and private event fixtures where available.

During migration, compare the normalized typed output from:

```text
old Serde fixture parser
new Sonic fixture parser
```

The typed domain outputs must match. Raw duplicate-key behavior may differ and must be tested/documented separately.

## Signing regression fixtures

For every signed/private request family, assert that this branch has not changed:

- canonical query string
- serialized body bytes
- signature prehash
- resulting signature
- required headers

Mandatory venues:

- Binance
- OKX
- Bybit
- Bitget
- Hyperliquid

These tests justify leaving outbound serialization on Serde JSON.

---

# Benchmarks

Do not use network capture inside the timed Criterion section.

Capture or curate corpora separately, then replay deterministically.

Add REST and WebSocket benchmarks that measure:

```text
serde_json bytes -> serde_json::Value
sonic-rs bytes -> sonic_rs::Value
sonic-rs bytes -> sonic_rs::Value -> typed normalization
sonic-rs bytes -> sonic_rs::Value -> serde_json boundary conversion
```

Measure separately:

- parser-only time
- parser plus venue normalization
- optional legacy conversion cost
- allocations if an allocator profiler is available
- throughput in bytes/second and messages/second

Use all five venues, not Binance only.

Recommended benchmark command on the deployment architecture:

```bash
RUSTFLAGS="-C target-cpu=native" cargo bench
```

Do not claim Sonic-native DOM gains from a benchmark that constructs `serde_json::Value`.

---

# Audit commands

Run these from the repository root throughout the migration:

```bash
# Locate inbound Serde parsing that still needs migration.
rg -n 'serde_json::from_(slice|str|reader)|\.json::<|Response::json' \
  ccxt-core ccxt-exchanges/src/{binance,okx,bybit,bitget,hyperliquid}

# Inventory all concrete Serde Value uses. Classify each as outbound,
# public boundary, test fixture, or an accidental remaining ingress use.
rg -n 'serde_json::Value|use serde_json' \
  ccxt-core ccxt-exchanges/src/{binance,okx,bybit,bitget,hyperliquid}

# Find full-DOM legacy conversion calls and verify each is at egress.
rg -n 'to_legacy\(|serde_json::to_value' ccxt-core ccxt-exchanges

# Ensure no unsafe Sonic parsing of network input.
rg -n 'from_slice_unchecked' ccxt-core ccxt-exchanges
```

Every result must be classified. A remaining `serde_json` reference is acceptable only when it is clearly:

- outbound serialization
- signing/authentication
- public/legacy conversion
- public `info` construction
- a test specifically exercising compatibility

---

# Validation commands

Run all of the following before handoff:

```bash
cargo fmt --all -- --check
cargo check --workspace --all-features
cargo check --workspace --no-default-features
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
```

Also run focused tests for every modified venue and both core clients.

If live exchange tests exist, keep them opt-in and never require credentials for the default test suite.

---

# Suggested commit sequence

Keep commits reviewable:

1. `refactor(core): add canonical sonic json boundary`
2. `refactor(http): add native sonic response lifecycle`
3. `refactor(ws): carry sonic values through ingress channels`
4. `refactor(binance): normalize rest and ws from sonic values`
5. `refactor(okx): normalize rest and ws from sonic values`
6. `refactor(bybit): normalize rest and ws from sonic values`
7. `refactor(bitget): normalize rest and ws from sonic values`
8. `refactor(hyperliquid): normalize rest and ws from sonic values`
9. `test: add five-venue differential and signing fixtures`
10. `bench: add native sonic ingress and boundary benchmarks`
11. `docs: document sonic ingress and serde egress boundaries`

Before each commit:

```bash
cargo fmt --all -- --check
cargo check --workspace --all-features
```

Then run GitNexus `detect_changes`, inspect the blast radius, commit, and refresh the GitNexus index.

---

# Definition of done

The branch is complete only when all of these are true:

- [ ] Binance REST ingress parses bytes into `sonic_rs::Value`.
- [ ] Binance WebSocket ingress parses bytes into `sonic_rs::Value`.
- [ ] OKX REST ingress parses bytes into `sonic_rs::Value`.
- [ ] OKX WebSocket ingress parses bytes into `sonic_rs::Value`.
- [ ] Bybit REST ingress parses bytes into `sonic_rs::Value`.
- [ ] Bybit WebSocket ingress parses bytes into `sonic_rs::Value`.
- [ ] Bitget REST ingress parses bytes into `sonic_rs::Value`.
- [ ] Bitget WebSocket ingress parses bytes into `sonic_rs::Value`.
- [ ] Hyperliquid REST ingress parses bytes into `sonic_rs::Value`.
- [ ] Hyperliquid WebSocket ingress parses bytes into `sonic_rs::Value`.
- [ ] Venue parsers normalize directly from Sonic values.
- [ ] No internal ingress path converts to `serde_json::Value` before normalization.
- [ ] Legacy/public conversion is explicit and centralized.
- [ ] Public `info` conversion occurs only at final model construction.
- [ ] Outbound and signed request serialization remains on Serde JSON.
- [ ] Signing fixtures are byte-for-byte unchanged for all five venues.
- [ ] HTTP status and headers are separate from the native JSON body.
- [ ] WebSocket text and binary frames parse without intermediate strings.
- [ ] All core, venue, compatibility, and differential tests pass.
- [ ] All formatting, Clippy, documentation, and workspace checks pass.
- [ ] Benchmarks cover all five venues and separate parser, normalization, and egress costs.
- [ ] GitNexus index is fresh at final `HEAD`.
- [ ] GitNexus `detect_changes` reports only the expected blast radius.

---

# Final Codex report

At completion, report:

1. Branch name and final commit SHA.
2. Files changed, grouped by core/Binance/OKX/Bybit/Bitget/Hyperliquid/tests/benchmarks/docs.
3. Exact REST and WebSocket dataflow after the refactor.
4. Every remaining production `serde_json::Value` use and why it is allowed.
5. Signed request compatibility evidence for all five venues.
6. Test and lint commands run, with results.
7. Benchmark commands and summarized results.
8. GitNexus impact and `detect_changes` summary.
9. Any intentional API break or compatibility wrapper added.
10. Any unresolved risk—do not hide partial migration or untested behavior.

The final implementation principle is:

> Parse once into Sonic, remain Sonic through the internal hot path, normalize from Sonic, and convert to Serde JSON only at an explicit public or legacy egress boundary.
