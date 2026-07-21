#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${repo_root}"

cargo test -p ccxt-core inbound_queue::tests -- --nocapture
cargo test -p ccxt-core ws_router::tests -- --nocapture
cargo test -p ccxt-core ws_client::subscription::tests -- --nocapture
cargo test -p ccxt-core numeric_price_order_crosses -- --nocapture
cargo test -p ccxt-exchanges orderbook_assembler::tests -- --nocapture
cargo test -p ccxt-exchanges ws_routing::tests -- --nocapture
cargo test -p ccxt-exchanges --test orderbook_resync_test -- --nocapture
cargo test -p ccxt-exchanges full_subscriber_is_closed_and_lag_is_counted -- --nocapture
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

echo "PASS deterministic pipeline gates"
