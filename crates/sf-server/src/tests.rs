use super::*;
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use tower::ServiceExt;

#[test]
fn mixed_fields_survive_block_and_part_boundaries() -> Result<()> {
    use sf_format::{NativePart, PartScanner, PushdownPredicate};
    use sf_types::ScalarValue::{Missing, Null, Utf8};
    let input = br#"{"obj":{"v":1e+02}}
{"obj":{"v":"ok"}}
{"obj":{"v":-0}}
{"obj":{"v":1.00}}
{"obj":{"v":null}}
{}
{"obj":{"v":""}}
{"obj":{"v":0.12345678901234567890123456789}}"#;
    let records = sf_ingest::parse_json_lines(input, &[], 0)?;
    let expected = vec![
        Utf8("1e+02".into()),
        Utf8("ok".into()),
        Utf8("-0".into()),
        Utf8("1.00".into()),
        Null,
        Missing,
        Utf8("".into()),
        Utf8("0.12345678901234567890123456789".into()),
    ];
    for (part_rows, force_split) in [(8, false), (8, true), (1, false)] {
        let mut actual = Vec::new();
        for chunk in records.chunks(part_rows) {
            let mut rows = chunk.to_vec();
            if force_split {
                // Force the 2 MiB block budget without allocating large messages.
                for row in &mut rows {
                    row.raw_bytes = 1 << 20;
                }
            }
            let part = NativePart::build("test".into(), &rows)?;
            let dir = tempfile::tempdir()?;
            part.write_to(dir.path())?;
            let disk = NativePart::open(dir.path())?;
            let blocks = disk.prune_blocks(&PushdownPredicate::default())?;
            assert_eq!(blocks.len(), if force_split { 4 } else { 1 });
            for loc in blocks {
                let batch = disk.scan_block(&loc, &["obj.v".into()])?;
                actual.extend((0..batch.num_rows).map(|i| batch.columns[0].value(i)));
            }
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}

async fn send(router: &Router, path: &str, body: &str, expected: StatusCode) -> Vec<Value> {
    let response = router
        .clone()
        .oneshot(
            Request::post(path)
                .header("_stream_fields", "app")
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert_eq!(status, expected, "{}", String::from_utf8_lossy(&bytes));
    if !expected.is_success() {
        return vec![];
    }
    bytes
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

async fn query(router: &Router, query: &str) -> Vec<Value> {
    send(
        router,
        "/select/logsql/query",
        &serde_urlencoded::to_string([("query", query)]).unwrap(),
        StatusCode::OK,
    )
    .await
}

#[tokio::test]
async fn exact_roundtrip_before_flush_and_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let data = r#"{"_time":"2026-12-18T00:00:00.000000003Z","app":"cart","_msg":"error","v":1.00,"a":{"b":"ok"}}
{"_time":1797552000000000001,"app":"cart","_msg":"errorless","v":"ok","flag":null}
{"_time":1797552000000000002,"app":"cart","_msg":"error","v":"","flag":""}
{"_time":1797552000000000002,"app":"cart","_msg":"error","v":null}
{"_time":1797552000000000004,"app":"cart","_msg":"","flag":false}
{"_time":1797551999999999999,"app":"other","_msg":"error","v":1E+04}"#;
    let expected = vec![
        json!({"_time":1797552000000000001i64,"_stream":"{app=\"cart\"}","app":"cart","_msg":"errorless","v":"ok","flag":null}),
        json!({"_time":1797552000000000002i64,"_stream":"{app=\"cart\"}","app":"cart","_msg":"error","v":"","flag":""}),
        json!({"_time":1797552000000000002i64,"_stream":"{app=\"cart\"}","app":"cart","_msg":"error","v":null}),
        json!({"_time":1797552000000000003i64,"_stream":"{app=\"cart\"}","app":"cart","_msg":"error","v":"1.00","a.b":"ok"}),
        json!({"_time":1797552000000000004i64,"_stream":"{app=\"cart\"}","app":"cart","_msg":"","flag":"false"}),
    ];
    for restart in [false, true] {
        let (ingest, writers) = Pool::new("ingest", 2)?;
        let (query_pool, readers) = Pool::new("query", 2)?;
        let app = router(App {
            storage: Arc::new(Storage::open(dir.path(), 2)?),
            stream_fields: vec![],
            ingest,
            query: query_pool,
            next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        });
        if !restart {
            send(&app, "/insert/jsonline", data, StatusCode::NO_CONTENT).await;
            send(
                &app,
                "/insert/jsonline",
                "{}\n{\"a.b\":2}",
                StatusCode::BAD_REQUEST,
            )
            .await;
        }
        assert_eq!(query(&app, "{app=\"cart\"}").await, expected);
        assert_eq!(query(&app, "{app=\"cart\"} error").await, expected[1..4]);
        assert_eq!(
            query(
                &app,
                "_time:[1797552000000000002,1797552000000000002] error"
            )
            .await,
            expected[1..3]
        );
        let others = query(&app, "{app=\"other\"}").await;
        assert_eq!(
            others,
            vec![json!({"_time":1797551999999999999i64,"app":"other",
            "_stream":"{app=\"other\"}","_msg":"error","v":"1E+04"})]
        );
        assert_eq!(query(&app, "*").await.len(), if restart { 9 } else { 6 });
        if !restart {
            send(&app, "/internal/force_flush", "", StatusCode::NO_CONTENT).await;
            send(
                &app,
                "/insert/jsonline",
                r#"{"_time":1797551999999999999,"app":"later","v":-0}"#,
                StatusCode::NO_CONTENT,
            )
            .await;
            send(
                &app,
                "/insert/loki/api/v1/push",
                r#"{"streams":[{"stream":{"app":"loki"},"values":[["1797552000000000005","from loki"]]}]}"#,
                StatusCode::NO_CONTENT,
            )
            .await;
            send(
                &app,
                "/insert/opentelemetry/v1/logs",
                r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"app","value":{"stringValue":"otlp"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1797552000000000006","body":{"stringValue":"from otlp"}}]}]}]}"#,
                StatusCode::NO_CONTENT,
            )
            .await;
            send(&app, "/internal/force_flush", "", StatusCode::NO_CONTENT).await;
        }
        assert_eq!(query(&app, "{app=\"later\"}").await[0]["v"], "-0");
        let piped = query(&app, r#"{app="cart"} | fields _time, _msg | limit 2"#).await;
        assert_eq!(piped.len(), 2);
        assert!(piped[0].get("_msg").is_some());
        assert_eq!(query(&app, "{app=\"loki\"}").await[0]["_msg"], "from loki");
        assert_eq!(query(&app, "{app=\"otlp\"}").await[0]["_msg"], "from otlp");
        let hits = send(
            &app,
            "/select/logsql/hits",
            "query=*&step=1h",
            StatusCode::OK,
        )
        .await;
        assert!(
            hits[0]["hits"]
                .as_array()
                .is_some_and(|rows| !rows.is_empty())
        );
        #[cfg(feature = "ui")]
        {
            let ui = app
                .clone()
                .oneshot(Request::get("/ui").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(ui.status(), StatusCode::OK);
            let alias = app
                .clone()
                .oneshot(Request::get("/select/ui").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(alias.status(), StatusCode::OK);
            assert!(sf_ui::asset_bytes() <= 1 << 20);
        }
        drop(app);
        readers.join();
        writers.join();
    }
    Ok(())
}
