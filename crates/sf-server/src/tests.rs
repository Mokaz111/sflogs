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
            live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
            metrics: Arc::new(metrics::Metrics::default()),
        });
        if !restart {
            send(&app, "/insert/jsonline", data, StatusCode::NO_CONTENT).await;
            send(
                &app,
                "/insert/jsonline",
                "{}\n{\"a\":{\"b\":1},\"a.b\":2}",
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
                .oneshot(Request::get("/select").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(ui.status(), StatusCode::OK);
            let slash = app
                .clone()
                .oneshot(Request::get("/select/").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(slash.status(), StatusCode::OK);
            let alias = app
                .clone()
                .oneshot(Request::get("/ui").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(alias.status(), StatusCode::OK);
            let legacy = app
                .clone()
                .oneshot(Request::get("/select/ui").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(legacy.status(), StatusCode::OK);
            let query = app
                .clone()
                .oneshot(
                    Request::get("/select/logsql/query?query=*")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(query.status(), StatusCode::OK);
            assert!(sf_ui::asset_bytes() <= 1 << 20);
        }
        drop(app);
        readers.join();
        writers.join();
    }
    Ok(())
}

#[tokio::test]
async fn facets_stats_status_metrics_and_export() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec!["app".into()],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    send(
        &app,
        "/insert/jsonline",
        r#"{"_time":1797552000000000001,"app":"cart","_msg":"ok","level":"info"}
{"_time":1797552000000000001,"app":"cart","_msg":"again","level":null}
{"_time":1797552000000000002,"app":"pay","_msg":"done"}"#,
        StatusCode::NO_CONTENT,
    )
    .await;
    let names = send(
        &app,
        "/select/logsql/field_names",
        "query=*",
        StatusCode::OK,
    )
    .await;
    assert!(
        names[0]["values"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["name"] == "level")
    );
    let values = send(
        &app,
        "/select/logsql/field_values",
        "query=*&field=app",
        StatusCode::OK,
    )
    .await;
    assert!(
        values[0]["values"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["value"] == "cart")
    );
    let streams = send(&app, "/select/logsql/streams", "query=*", StatusCode::OK).await;
    assert!(streams[0]["values"].as_array().unwrap().len() >= 2);
    let stats = send(
        &app,
        "/select/logsql/stats_query",
        r#"query=* | stats count()"#,
        StatusCode::OK,
    )
    .await;
    assert!(!stats.is_empty());
    let status = app
        .clone()
        .oneshot(Request::get("/api/v1/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let metrics = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let text = String::from_utf8(
        to_bytes(metrics.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(text.contains("sf_ingest_rows_total"));
    let export = send(
        &app,
        "/select/logsql/export",
        "query=*&format=jsonl",
        StatusCode::OK,
    )
    .await;
    assert_eq!(export.len(), 3);
    drop(app);
    readers.join();
    writers.join();
    Ok(())
}

#[tokio::test]
async fn live_tail_follows_sequence_and_stops_when_dropped() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec!["app".into()],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let text = tokio::task::spawn_blocking(move || -> Result<String> {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(std::time::Duration::from_secs(3)))?;
        stream.write_all(
            b"POST /select/logsql/tail HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 7\r\n\r\nquery=*",
        )?;
        std::thread::sleep(std::time::Duration::from_millis(50));
        let mut ingest = std::net::TcpStream::connect(addr)?;
        let body = "{\"_time\":1797552000000000001,\"app\":\"cart\",\"_msg\":\"tail-one\"}\n{\"_time\":1797552000000000001,\"app\":\"cart\",\"_msg\":\"tail-two\"}";
        ingest.write_all(
            format!(
                "POST /insert/jsonline HTTP/1.1\r\nHost: localhost\r\n_stream_fields: app\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )?;
        let mut buf = vec![0u8; 4096];
        let mut collected = Vec::new();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    collected.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&collected);
                    if text.contains("tail-one") && text.contains("tail-two") {
                        return Ok(text.into_owned());
                    }
                }
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(String::from_utf8_lossy(&collected).into_owned())
    })
    .await??;
    assert!(text.contains("tail-one"), "{text}");
    assert!(text.contains("tail-two"), "{text}");
    assert!(text.contains("\"seq\":"), "{text}");
    server.abort();
    let _ = server.await;
    drop(readers);
    drop(writers);
    Ok(())
}

async fn send_tenant(
    router: &Router,
    path: &str,
    body: &str,
    account: &str,
    project: &str,
    expected: StatusCode,
) -> Vec<Value> {
    let mut request = Request::post(path).header("_stream_fields", "app,host");
    if !account.is_empty() {
        request = request.header("AccountID", account);
    }
    if !project.is_empty() {
        request = request.header("ProjectID", project);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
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

#[tokio::test]
async fn tenants_isolate_ingest_query_facets_export_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let make = |storage| {
        let (ingest, writers) = Pool::new("ingest", 2).unwrap();
        let (query_pool, readers) = Pool::new("query", 2).unwrap();
        (
            router(App {
                storage,
                stream_fields: vec!["app".into(), "host".into()],
                ingest,
                query: query_pool,
                next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
                stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
                live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
                metrics: Arc::new(metrics::Metrics::default()),
            }),
            writers,
            readers,
        )
    };
    let (app, writers, readers) = make(Arc::new(Storage::open(dir.path(), 2)?));
    let row = r#"{"_time":1797552000000000001,"app":"cart","host":"a","_msg":"one"}"#;
    send_tenant(
        &app,
        "/insert/jsonline",
        row,
        "1",
        "0",
        StatusCode::NO_CONTENT,
    )
    .await;
    send_tenant(
        &app,
        "/insert/jsonline",
        r#"{"_time":1797552000000000002,"app":"cart","host":"a","_msg":"two"}"#,
        "2",
        "0",
        StatusCode::NO_CONTENT,
    )
    .await;
    send_tenant(
        &app,
        "/insert/loki/api/v1/push",
        r#"{"streams":[{"stream":{"app":"cart","host":"a"},"values":[["1797552000000000003","loki-one"]]}]}"#,
        "1",
        "0",
        StatusCode::NO_CONTENT,
    )
    .await;
    send_tenant(
        &app,
        "/insert/opentelemetry/v1/logs",
        r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"app","value":{"stringValue":"cart"}},{"key":"host","value":{"stringValue":"a"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1797552000000000004","body":{"stringValue":"otlp-two"}}]}]}]}"#,
        "2",
        "0",
        StatusCode::NO_CONTENT,
    )
    .await;
    send_tenant(
        &app,
        "/insert/jsonline",
        row,
        "abc",
        "0",
        StatusCode::BAD_REQUEST,
    )
    .await;
    send_tenant(
        &app,
        "/insert/jsonline",
        row,
        "1",
        "-1",
        StatusCode::BAD_REQUEST,
    )
    .await;
    let left = send_tenant(
        &app,
        "/select/logsql/query",
        "query=*",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    let right = send_tenant(
        &app,
        "/select/logsql/query",
        "query=*",
        "2",
        "0",
        StatusCode::OK,
    )
    .await;
    let default = send_tenant(
        &app,
        "/select/logsql/query",
        "query=*",
        "",
        "",
        StatusCode::OK,
    )
    .await;
    assert_eq!(left.len(), 2);
    assert_eq!(right.len(), 2);
    assert!(default.is_empty());
    assert!(left.iter().any(|row| row["_msg"] == "one"));
    assert!(left.iter().any(|row| row["_msg"] == "loki-one"));
    assert!(right.iter().any(|row| row["_msg"] == "two"));
    assert!(right.iter().any(|row| row["_msg"] == "otlp-two"));
    let streams = send_tenant(
        &app,
        "/select/logsql/streams",
        "query=*",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(streams[0]["values"].as_array().unwrap().len(), 1);
    let names = send_tenant(
        &app,
        "/select/logsql/field_names",
        "query=*",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert!(
        names[0]["values"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["name"] == "_msg")
    );
    let hits = send_tenant(
        &app,
        "/select/logsql/hits",
        "query=*&step=1h",
        "2",
        "0",
        StatusCode::OK,
    )
    .await;
    let hit_count: u64 = hits[0]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["count"].as_u64().unwrap())
        .sum();
    assert_eq!(hit_count, 2);
    let export = send_tenant(
        &app,
        "/select/logsql/export",
        "query=*&format=jsonl",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(export.len(), 2);
    send(&app, "/internal/force_flush", "", StatusCode::NO_CONTENT).await;
    drop(app);
    readers.join();
    writers.join();
    let (app, writers, readers) = make(Arc::new(Storage::open(dir.path(), 2)?));
    let left = send_tenant(
        &app,
        "/select/logsql/query",
        "query=*",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    let right = send_tenant(
        &app,
        "/select/logsql/query",
        "query=*",
        "2",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(left.len(), 2);
    assert_eq!(right.len(), 2);
    drop(app);
    readers.join();
    writers.join();
    Ok(())
}

#[tokio::test]
async fn tenant_ids_lists_existing_tenants_and_rejects_account_header() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec!["app".into()],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    send_tenant(
        &app,
        "/insert/jsonline",
        r#"{"_time":1797552000000000001,"app":"cart","_msg":"one"}"#,
        "1",
        "0",
        StatusCode::NO_CONTENT,
    )
    .await;
    send_tenant(
        &app,
        "/insert/jsonline",
        r#"{"_time":1797552000000000002,"app":"pay","_msg":"two"}"#,
        "2",
        "3",
        StatusCode::NO_CONTENT,
    )
    .await;
    let listed = app
        .clone()
        .oneshot(
            Request::get("/select/tenant_ids")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let body = to_bytes(listed.into_body(), 1 << 20).await.unwrap();
    let tenants: Vec<Value> = serde_json::from_slice(&body)?;
    assert_eq!(
        tenants,
        vec![
            json!({"account_id": 1, "project_id": 0}),
            json!({"account_id": 2, "project_id": 3}),
        ]
    );
    let denied = app
        .clone()
        .oneshot(
            Request::get("/select/tenant_ids")
                .header("AccountID", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::BAD_REQUEST);
    let grouped = send_tenant(
        &app,
        "/select/logsql/hits",
        "query=*&step=1h&field=app",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(grouped[0]["hits"][0]["fields"]["app"], "cart");
    let values = send_tenant(
        &app,
        "/select/logsql/field_values",
        "query=*&field=app",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(values[0]["values"][0]["value"], "cart");
    assert_eq!(values[0]["values"][0]["hits"], 1);
    send_tenant(
        &app,
        "/insert/jsonline",
        r#"{"_time":1797552000000000100,"app":"cart","_msg":"later"}"#,
        "1",
        "0",
        StatusCode::NO_CONTENT,
    )
    .await;
    let ranged = send_tenant(
        &app,
        "/select/logsql/query",
        "query=*&start=1797552000000000100&end=1797552000000000100",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(ranged.len(), 1);
    assert_eq!(ranged[0]["_msg"], "later");
    let ranged_hits = send_tenant(
        &app,
        "/select/logsql/hits",
        "query=*&step=1h&start=1797552000000000100&end=1797552000000000100",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(ranged_hits[0]["hits"][0]["count"], 1);
    let ranged_names = send_tenant(
        &app,
        "/select/logsql/field_names",
        "query=*&start=1797552000000000100&end=1797552000000000100",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    let msg_hits = ranged_names[0]["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == "_msg")
        .unwrap()["hits"]
        .as_u64()
        .unwrap();
    assert_eq!(msg_hits, 1);
    let ranged_stats = send_tenant(
        &app,
        "/select/logsql/stats_query",
        "query=* | stats count() as total&start=1797552000000000100&end=1797552000000000100",
        "1",
        "0",
        StatusCode::OK,
    )
    .await;
    assert_eq!(ranged_stats[0]["total"], 1);
    drop(app);
    readers.join();
    writers.join();
    Ok(())
}

#[tokio::test]
async fn vector_zstd_jsonline_and_elasticsearch_bulk() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec![],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    let line = br#"{"message":"from vector","timestamp":"0","host":"a","container_name":"cart"}"#;
    let compressed = zstd_native::compress(line, 1).unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::post(
                "/insert/jsonline?_stream_fields=host,container_name&_msg_field=message&_time_field=timestamp",
            )
            .header("content-encoding", "zstd")
            .body(Body::from(compressed))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let bulk = b"{\"index\":{\"_index\":\"vector\"}}\n{\"message\":\"from bulk\",\"timestamp\":\"0\",\"host\":\"a\",\"container_name\":\"cart\"}\n";
    let compressed = zstd_native::compress(bulk, 1).unwrap();
    let response = app
        .clone()
        .oneshot(
            Request::post(
                "/insert/elasticsearch/_bulk?_stream_fields=host,container_name&_msg_field=message&_time_field=timestamp",
            )
            .header("content-encoding", "zstd")
            .body(Body::from(compressed))
            .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("\"errors\":false"));

    let rows = query(&app, "*").await;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|row| row["_msg"] == "from vector"));
    assert!(rows.iter().any(|row| row["_msg"] == "from bulk"));
    assert!(
        rows.iter()
            .all(|row| row["_stream"] == "{container_name=\"cart\",host=\"a\"}")
    );
    drop(app);
    readers.join();
    writers.join();
    Ok(())
}

/// Names of every file called `name` below `dir`, at any depth.
fn find(dir: &std::path::Path, name: &str) -> Result<Vec<std::path::PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            found.extend(find(&path, name)?);
        } else if path.file_name().is_some_and(|n| n == name) {
            found.push(path);
        }
    }
    Ok(found)
}

#[tokio::test]
async fn small_streams_share_one_block_and_keep_their_labels() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let start = 1_797_552_000_000_000_000_i64;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec![],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    // Twenty streams of three short lines each.
    let mut body = String::new();
    for stream in 0..20 {
        for line in 0..3 {
            body.push_str(&format!(
                r#"{{"_time":{},"app":"svc-{stream}","_msg":"line {stream}/{line}"}}"#,
                start + (stream * 3 + line) as i64
            ));
            body.push('\n');
        }
    }
    send(&app, "/insert/jsonline", &body, StatusCode::NO_CONTENT).await;
    send(&app, "/internal/force_flush", "", StatusCode::NO_CONTENT).await;

    let expected: Vec<_> = (0..20)
        .flat_map(|stream| {
            (0..3).map(move |line| {
                json!({"_time": start + (stream * 3 + line) as i64, "app": format!("svc-{stream}"),
                    "_stream": format!(r#"{{app="svc-{stream}"}}"#), "_msg": format!("line {stream}/{line}")})
            })
        })
        .collect();
    assert_eq!(query(&app, "*").await, expected);
    // Rows of other streams in the same block never leak into a result.
    let one = query(&app, r#"{app="svc-7"}"#).await;
    assert_eq!(one, expected[21..24]);
    let some = query(&app, r#"{app=~"svc-1[0-2]"}"#).await;
    assert_eq!(some.len(), 9);
    assert!(some.iter().all(|row| row["_stream"] != one[0]["_stream"]));
    assert_eq!(
        query(&app, r#"{app="svc-7"} "line 7/1""#).await,
        expected[22..23]
    );
    assert!(query(&app, r#"{app="svc-7"} missing"#).await.is_empty());
    assert!(query(&app, r#"{app="svc-99"}"#).await.is_empty());
    // The streaming renderer also resolves the labels of each row.
    let streamed = send(
        &app,
        "/select/logsql/query",
        "query=* | limit 60",
        StatusCode::OK,
    )
    .await;
    assert_eq!(streamed, expected);
    let hits = send(
        &app,
        "/select/logsql/hits",
        "query=*&step=1h",
        StatusCode::OK,
    )
    .await;
    assert_eq!(hits[0]["hits"][0]["count"], 60);

    // All twenty streams were sealed into a single V2 block.
    let metas: Vec<_> = find(dir.path(), "metadata.json")?
        .into_iter()
        .filter(|path| path.components().any(|c| c.as_os_str() == "datadb"))
        .collect();
    let [meta] = metas.as_slice() else {
        anyhow::bail!("expected one part");
    };
    let meta: Value = serde_json::from_slice(&std::fs::read(meta)?)?;
    assert_eq!(meta["format_version"], 2);
    assert_eq!(
        (meta["rows"].as_u64(), meta["blocks"].as_u64()),
        (Some(60), Some(1))
    );
    assert_eq!(meta["streams"].as_object().unwrap().len(), 20);
    drop(app);
    readers.join();
    writers.join();

    // The same part after a restart.
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 1)?),
        stream_fields: vec![],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    assert_eq!(query(&app, r#"{app=~"svc-(9|19)"}"#).await.len(), 6);
    assert_eq!(query(&app, "*").await, expected);
    drop(app);
    readers.join();
    writers.join();
    Ok(())
}

#[tokio::test]
async fn field_pruning_preserves_query_results() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec!["app".into()],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    send(
        &app,
        "/insert/jsonline",
        r#"{"_time":1797552000000000001,"app":"cart","_msg":"first","host":"api-1","code":100,"fixed":500}
{"_time":1797552000000000002,"app":"cart","_msg":"second","host":"api-2","code":200,"fixed":500}
{"_time":1797552000000000003,"app":"cart","_msg":"third","host":"api-1","code":300,"fixed":500}"#,
        StatusCode::NO_CONTENT,
    )
    .await;
    send(&app, "/internal/force_flush", "", StatusCode::NO_CONTENT).await;
    assert_eq!(query(&app, r#"host:="api-2""#).await.len(), 1);
    assert_eq!(query(&app, r#"code:>200"#).await.len(), 1);
    assert_eq!(query(&app, r#"code:>=200"#).await.len(), 2);
    assert_eq!(query(&app, r#"code:<200"#).await.len(), 1);
    assert_eq!(query(&app, r#"code:!=200"#).await.len(), 2);
    assert_eq!(query(&app, r#"fixed:>=500"#).await.len(), 3);
    assert!(query(&app, r#"fixed:!=500"#).await.is_empty());
    assert!(query(&app, r#"missing:="x""#).await.is_empty());
    assert_eq!(query(&app, r#"host:~"api-[12]""#).await.len(), 3);
    drop(app);
    readers.join();
    writers.join();
    Ok(())
}

#[tokio::test]
async fn dotted_kubernetes_labels_ingest_and_query() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (ingest, writers) = Pool::new("ingest", 2)?;
    let (query_pool, readers) = Pool::new("query", 2)?;
    let app = router(App {
        storage: Arc::new(Storage::open(dir.path(), 2)?),
        stream_fields: vec![],
        ingest,
        query: query_pool,
        next_query: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        stats: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        live: Arc::new(std::sync::Mutex::new(live::LiveHub::default())),
        metrics: Arc::new(metrics::Metrics::default()),
    });
    let bulk = b"{\"index\":{}}\n{\"message\":\"paid\",\"timestamp\":\"0\",\"kubernetes\":{\"pod_name\":\"cart-1\",\"pod_namespace\":\"shop\",\"container_name\":\"api\",\"pod_labels\":{\"app.kubernetes.io/name\":\"cart\"}}}\n";
    let response = app
        .clone()
        .oneshot(
            Request::post("/insert/elasticsearch/_bulk")
                .header("SL-Msg-Field", "message")
                .header("SL-Time-Field", "timestamp")
                .header(
                    "SL-Stream-Fields",
                    "kubernetes.pod_namespace,kubernetes.pod_name,kubernetes.container_name",
                )
                .body(Body::from(bulk.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));

    let rows = query(
        &app,
        r#""kubernetes.pod_labels.app.kubernetes.io/name":cart"#,
    )
    .await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["_msg"], "paid");
    assert_eq!(
        rows[0]["kubernetes.pod_labels.app.kubernetes.io/name"],
        "cart"
    );
    assert_eq!(query(&app, "kubernetes.*:cart").await.len(), 1);

    let vl = app
        .clone()
        .oneshot(
            Request::post("/insert/jsonline")
                .header("VL-Msg-Field", "message")
                .body(Body::from(r#"{"message":"from-vl"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vl.status(), StatusCode::NO_CONTENT);
    assert_eq!(query(&app, r#"_msg:="from-vl""#).await.len(), 1);

    drop(app);
    readers.join();
    writers.join();
    Ok(())
}
