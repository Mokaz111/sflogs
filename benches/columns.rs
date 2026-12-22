use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use sf_codec::{
    decode_column, decode_frame, decode_timestamps, encode_column, encode_frame, encode_timestamps,
};
use sf_types::ScalarValue::*;
use std::{hint::black_box, time::Duration};

const N: i64 = 8192;

fn columns(c: &mut Criterion) {
    let mut group = c.benchmark_group("column");
    group.throughput(Throughput::Elements(N as u64));
    for (case, input) in [
        ("constant", vec![Utf8("prod".into()); N as usize]),
        (
            "sparse",
            (0..N)
                .map(|i| if i % 16 == 0 { Int64(i) } else { Missing })
                .collect(),
        ),
        ("int", (0..N).map(|i| Int64(200 + i % 300)).collect()),
        ("float", (0..N).map(|i| Float64(i as f64 / 3.)).collect()),
        ("bool", (0..N).map(|i| Bool(i % 3 == 0)).collect()),
        (
            "dictionary",
            (0..N).map(|i| Utf8(format!("app-{}", i % 10))).collect(),
        ),
        (
            "ipv4",
            (0..N)
                .map(|i| Utf8(format!("10.0.{}.{}", i / 256, i % 256)))
                .collect(),
        ),
        ("decimal", (0..N).map(|i| Utf8(i.to_string())).collect()),
        (
            "prefix",
            (0..N).map(|i| Utf8(format!("/api/v1/users/{i}"))).collect(),
        ),
        (
            "raw",
            (0..N)
                .map(|i| Utf8(format!("{i}: payment declined")))
                .collect(),
        ),
    ] {
        let (_, bytes) = encode_column(&input).unwrap();
        group.bench_function(format!("{case}/encode"), |b| {
            b.iter(|| encode_column(black_box(&input)).unwrap())
        });
        group.bench_function(format!("{case}/decode"), |b| {
            b.iter(|| decode_column(String::new(), black_box(&bytes)).unwrap())
        });
    }
    for (case, jitter) in [("regular", false), ("jitter", true)] {
        let input: Vec<_> = (0..N)
            .map(|i| i * 1000 + if jitter { i % 37 } else { 0 })
            .collect();
        let bytes = encode_timestamps(&input).unwrap();
        group.bench_function(format!("{case}/encode"), |b| {
            b.iter(|| encode_timestamps(black_box(&input)).unwrap())
        });
        group.bench_function(format!("{case}/decode"), |b| {
            b.iter(|| decode_timestamps(black_box(&bytes)).unwrap())
        });
    }
    group.finish();

    let raw = b"checkout: payment declined\n".repeat(N as usize);
    let frame = encode_frame(&raw, 1).unwrap();
    let mut group = c.benchmark_group("frame");
    group.throughput(Throughput::Bytes(raw.len() as u64));
    group.bench_function("encode", |b| {
        b.iter(|| encode_frame(black_box(&raw), 1).unwrap())
    });
    group.bench_function("decode", |b| {
        b.iter(|| decode_frame(black_box(&frame)).unwrap())
    });
}

criterion_group! {
    name = codecs;
    config = Criterion::default().sample_size(20)
        .warm_up_time(Duration::from_millis(500)).measurement_time(Duration::from_secs(1));
    targets = columns
}
criterion_main!(codecs);
