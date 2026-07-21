#![allow(clippy::disallowed_methods)]

use ccxt_core::json::{self, JsonValue};
use ccxt_exchanges::{binance, bitget, bybit, hyperliquid, okx};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use std::hint::black_box;

struct VenueCorpus {
    name: &'static str,
    rest: &'static [u8],
    websocket: &'static [u8],
    normalize: fn(&JsonValue, bool),
}

fn normalize_binance(value: &JsonValue, websocket: bool) {
    if websocket {
        black_box(binance::parser::parse_ws_orderbook(
            value,
            "BTC/USDT".to_owned(),
        ))
        .unwrap();
    } else {
        black_box(binance::parser::parse_orderbook(
            value,
            "BTC/USDT".to_owned(),
        ))
        .unwrap();
    }
}

fn normalize_okx(value: &JsonValue, _websocket: bool) {
    black_box(okx::parser::parse_orderbook(value, "BTC/USDT".to_owned())).unwrap();
}

fn normalize_bybit(value: &JsonValue, _websocket: bool) {
    black_box(bybit::parser::parse_orderbook(value, "BTC/USDT".to_owned())).unwrap();
}

fn normalize_bitget(value: &JsonValue, _websocket: bool) {
    black_box(bitget::parser::parse_orderbook(
        value,
        "BTC/USDT".to_owned(),
    ))
    .unwrap();
}

fn normalize_hyperliquid(value: &JsonValue, _websocket: bool) {
    black_box(hyperliquid::parser::parse_orderbook(
        value,
        "BTC/USDT".to_owned(),
    ))
    .unwrap();
}

const CORPORA: &[VenueCorpus] = &[
    VenueCorpus {
        name: "binance",
        rest: br#"{"lastUpdateId":42,"T":1700000000000,"bids":[["50000.0","1.2"]],"asks":[["50001.0","0.8"]]}"#,
        websocket: br#"{"e":"depthUpdate","E":1700000000000,"u":42,"b":[["50000.0","1.2"]],"a":[["50001.0","0.8"]]}"#,
        normalize: normalize_binance,
    },
    VenueCorpus {
        name: "okx",
        rest: br#"{"ts":"1700000000000","bids":[["50000.0","1.2","0","1"]],"asks":[["50001.0","0.8","0","1"]]}"#,
        websocket: br#"{"ts":"1700000000000","bids":[["50000.0","1.2","0","1"]],"asks":[["50001.0","0.8","0","1"]]}"#,
        normalize: normalize_okx,
    },
    VenueCorpus {
        name: "bybit",
        rest: br#"{"ts":1700000000000,"b":[["50000.0","1.2"]],"a":[["50001.0","0.8"]]}"#,
        websocket: br#"{"ts":1700000000000,"b":[["50000.0","1.2"]],"a":[["50001.0","0.8"]]}"#,
        normalize: normalize_bybit,
    },
    VenueCorpus {
        name: "bitget",
        rest: br#"{"ts":"1700000000000","seqId":"42","bids":[["50000.0","1.2"]],"asks":[["50001.0","0.8"]]}"#,
        websocket: br#"{"ts":"1700000000000","seqId":"42","bids":[["50000.0","1.2"]],"asks":[["50001.0","0.8"]]}"#,
        normalize: normalize_bitget,
    },
    VenueCorpus {
        name: "hyperliquid",
        rest: br#"{"levels":[[{"px":"50000.0","sz":"1.2"}],[{"px":"50001.0","sz":"0.8"}]]}"#,
        websocket: br#"{"levels":[[{"px":"50000.0","sz":"1.2"}],[{"px":"50001.0","sz":"0.8"}]]}"#,
        normalize: normalize_hyperliquid,
    },
];

fn bench_ingress(c: &mut Criterion) {
    for corpus in CORPORA {
        for (transport, payload, websocket) in [
            ("rest", corpus.rest, false),
            ("websocket", corpus.websocket, true),
        ] {
            let mut group = c.benchmark_group(format!("{}_{}_ingress", corpus.name, transport));
            group.throughput(Throughput::Bytes(payload.len() as u64));

            group.bench_with_input(
                BenchmarkId::new("serde_parse", payload.len()),
                payload,
                |b, p| {
                    b.iter(|| serde_json::from_slice::<serde_json::Value>(black_box(p)).unwrap());
                },
            );

            group.bench_with_input(
                BenchmarkId::new("sonic_parse", payload.len()),
                payload,
                |b, p| {
                    b.iter(|| sonic_rs::from_slice::<JsonValue>(black_box(p)).unwrap());
                },
            );

            group.bench_with_input(
                BenchmarkId::new("sonic_parse_normalize", payload.len()),
                payload,
                |b, p| {
                    b.iter(|| {
                        let value = sonic_rs::from_slice::<JsonValue>(black_box(p)).unwrap();
                        (corpus.normalize)(&value, websocket);
                    });
                },
            );

            group.bench_with_input(
                BenchmarkId::new("sonic_parse_legacy", payload.len()),
                payload,
                |b, p| {
                    b.iter(|| {
                        let value = sonic_rs::from_slice::<JsonValue>(black_box(p)).unwrap();
                        black_box(json::to_legacy(&value)).unwrap();
                    });
                },
            );

            group.finish();
        }
    }
}

criterion_group!(benches, bench_ingress);
criterion_main!(benches);
