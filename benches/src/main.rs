//! Deterministic NDJSON fixtures; no clocks, files or random global state.
use base64::prelude::*;
use serde_json::{Value, json};
use std::io::{self, Write};

const CASES: [&str; 6] = ["k8s", "nginx", "errors", "traces", "bursts", "entropy"];
const START_NS: i64 = 1_797_552_000_000_000_000;

// SplitMix64: a fixed sequence on every platform, including 32-bit hosts.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
}

fn record(case: &str, i: i64, rng: &mut Random) -> Value {
    let app = ["checkout", "catalog", "gateway", "cart"][i as usize % 4];
    let host = format!("node-{}", rng.next() % 16);
    let mut time = START_NS + i * 1_000_000;
    let mut row = match case {
        "k8s" => json!({
            "_msg":"completed request", "env":"prod", "namespace":"store",
            "pod":format!("{app}-{}", rng.next()%64), "container":app,
            "image":format!("registry.example.com/store/{app}:1.12.0"),
            "level":if i%17==0 {"warn"} else {"info"}, "latency_ms":rng.next()%400,
            "zone":format!("az-{}", i%3), "restart":false,
        }),
        "nginx" => {
            let path = format!("/api/v1/products/{}/reviews", rng.next() % 512);
            let status = [200, 200, 200, 201, 404, 502][i as usize % 6];
            json!({"_msg":format!("GET {path} HTTP/1.1 {status}"), "path":path,
                "status":status, "bytes":rng.next()%16384, "latency_us":rng.next()%8000,
                "ip":format!("10.0.{}.{}", rng.next()%256, rng.next()%256)})
        }
        "errors" => {
            let stack = [
                "java.io.IOException: timeout\n\tat store.DB.get(DB.java:87)\n\tat store.Cart.load(Cart.java:34)",
                "panic: timeout\n\ngoroutine 1 [running]:\nmain.checkout()\n\t/app/main.go:42",
                "thread 'worker' panicked at src/lib.rs:21: timeout\nstack backtrace:\n  0: store::load\n  1: store::main",
            ][i as usize % 3];
            json!({"_msg":format!("{stack}\nrequest={}",rng.next()%10000),"level":"error"})
        }
        "traces" => {
            json!({"_msg":"span finished", "trace_id":format!("{:016x}{:016x}",rng.next(),rng.next()),
            "span_id":format!("{:016x}",rng.next()), "user_id":rng.next().to_string()})
        }
        "bursts" => {
            // 256 events in the first 20 ms of each second, including disorder.
            time = START_NS
                + i / 256 * 1_000_000_000
                + (rng.next() % 20) as i64 * 1_000_000
                + (rng.next() % 1000) as i64 * 1000;
            json!({"_msg":"queue drained", "queue":i%13,"depth":rng.next()%5000})
        }
        "entropy" => {
            let mut data = [0; 256];
            for chunk in data.chunks_exact_mut(8) {
                chunk.copy_from_slice(&rng.next().to_le_bytes());
            }
            let payload = if i % 2 == 0 {
                BASE64_STANDARD.encode(data)
            } else {
                BASE64_STANDARD.encode(zstd_native::compress(&data, 1).unwrap())
            };
            json!({"_msg":payload, "codec":if i%2==0 {"raw"} else {"zstd"}})
        }
        _ => unreachable!("case validated by caller"),
    };
    row["_time"] = time.into();
    row["app"] = app.into();
    row["host"] = host.into();
    row
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let case = args.next().unwrap_or_default();
    let rows = args.next().unwrap_or_default().parse::<i64>().unwrap_or(0);
    let seed = args.next().map(|s| s.parse()).transpose()?.unwrap_or(42);
    if !CASES.contains(&case.as_str())
        || !(1..=1_000_000_000).contains(&rows)
        || args.next().is_some()
    {
        return Err(format!(
            "usage: sf-bench <{}> <rows:1..1000000000> [seed]",
            CASES.join("|")
        )
        .into());
    }
    let mut rng = Random(seed);
    let mut out = io::BufWriter::new(io::stdout().lock());
    for i in 0..rows {
        serde_json::to_writer(&mut out, &record(&case, i, &mut rng))?;
        out.write_all(b"\n")?;
    }
    out.flush()?;
    Ok(())
}

#[test]
fn reproducible_and_distinct() {
    for case in CASES {
        let mut rng = Random(42);
        let row = record(case, 0, &mut rng);
        assert_eq!(row, record(case, 0, &mut Random(42)));
        assert_ne!(row, record(case, 1, &mut rng));
        assert!(row["_time"].is_i64() && row["_msg"].is_string());
        assert!(!row.to_string().contains('\n'));
    }
}
