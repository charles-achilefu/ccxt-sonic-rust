# GitNexus impact plan

Baseline commit: `3824b7da3d09832264495f01f5d02385a09dca0c`  
Analysis branch: `agent/sonic-native-ingress-five-venues0.3` (commit-identical to the newly created
`agent/fix-routed-ws-orderbooks` branch when analysis was run).

## Critical and high-risk symbols

| Symbol | Risk | Known blast radius | Compatibility strategy | Required tests |
|---|---|---|---|---|
| `WsConfig` | CRITICAL | 97 symbols; 22 direct; 17 flows; eight modules | Preserve existing fields and struct-update construction; change the default physical backpressure policy only | config defaults, queue policies, all venue constructors, workspace check |
| `OrderBook` | CRITICAL | 28 symbols; nine direct; six modules | Preserve public normalized fields and constructors; replace only skipped internal maps with numeric keys | lexical boundaries, scale equivalence, Binance resync, venue parsers |
| `OrderBookDelta` | HIGH | 17 symbols; nine direct; three modules | Keep the Binance delta schema unchanged; implement other venue sequencing in separate assemblers | spot/futures continuity and buffered resync tests |

## Medium-risk symbols

- `WsClient::set_state`: 13 affected symbols and seven direct callers. All transitions will use the
  helper so atomic state and watch notifications cannot diverge.
- `OrderBook::reset_from_snapshot`: eight direct test/processing callers. Signature remains stable.
- `OrderBook::apply_delta`: nine direct callers. Signature and Binance semantics remain stable.

## Baseline validation

- `cargo fmt --all -- --check`: passed.
- `cargo check --workspace --all-targets`: passed.
- `cargo clippy --workspace --all-targets -- -D warnings`: passed.
- `cargo test --workspace --all-targets`: existing
  `circuit_breaker::tests::test_circuit_breaker_with_events` exceeded several minutes and the run
  was interrupted after its 60-second warning. Tests completed before that point were passing.

