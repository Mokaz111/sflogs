use sf_ingest::{
    FieldMap, parse_elasticsearch_bulk, parse_json_lines_with_map, parse_loki, parse_otlp,
};

#[test]
fn loki_and_otlp_normalize_to_json_line_records() {
    let loki = br#"{"streams":[{"stream":{"app":"cart"},"values":[["1797552000000000001","payment error"]]}]}"#;
    let rows = parse_loki(loki, 0).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].labels["app"], "cart");
    assert_eq!(rows[0].record.message, "payment error");
    assert_eq!(rows[0].record.timestamp, 1_797_552_000_000_000_001);

    let otlp = br#"{"resourceLogs":[{"resource":{"attributes":[{"key":"app","value":{"stringValue":"cart"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1797552000000000002","body":{"stringValue":"checkout"},"attributes":[{"key":"host","value":{"stringValue":"a"}}]}]}]}]}"#;
    let rows = parse_otlp(otlp, &["app".into()], 0).unwrap();
    assert_eq!(rows[0].labels["app"], "cart");
    assert_eq!(rows[0].record.message, "checkout");
    assert_eq!(
        rows[0].record.fields["host"],
        sf_types::ScalarValue::Utf8("a".into())
    );
}

#[test]
fn vector_fields_and_elasticsearch_bulk_map_message_and_time() {
    let map = FieldMap {
        msg_fields: vec!["message".into(), "msg".into()],
        time_fields: vec!["timestamp".into()],
        ignore_fields: vec!["event.original".into(), "log.*".into()],
    };
    let rows = parse_json_lines_with_map(
        br#"{"message":"","msg":"checkout","timestamp":"0","host":"a","event":{"original":"raw"},"log":{"offset":9}}"#,
        &["host".into()],
        42,
        &map,
    )
    .unwrap();
    assert_eq!(rows[0].record.message, "checkout");
    assert_eq!(rows[0].record.timestamp, 42);
    assert_eq!(rows[0].labels["host"], "a");
    assert!(!rows[0].record.fields.contains_key("event.original"));
    assert!(!rows[0].record.fields.contains_key("log.offset"));

    let (rows, actions) = parse_elasticsearch_bulk(
        b"{\"create\":{}}\n{\"message\":\"from bulk\",\"timestamp\":\"1797552000000000001\",\"host\":\"b\"}\n{\"index\":{\"_index\":\"logs\"}}\n{\"message\":\"second\",\"timestamp\":\"1797552000000000002\",\"host\":\"b\"}\n",
        &["host".into()],
        0,
        &map,
    )
    .unwrap();
    assert_eq!(actions, ["create", "index"]);
    assert_eq!(rows[0].record.message, "from bulk");
    assert_eq!(rows[1].record.timestamp, 1_797_552_000_000_000_002);
    assert!(parse_elasticsearch_bulk(b"{\"delete\":{}}\n{}\n", &[], 0, &map).is_err());
}

#[test]
fn dotted_protocol_keys_flatten_like_victorialogs() {
    let loki = br#"{"streams":[{"stream":{"app.kubernetes.io/name":"cart"},"values":[["1797552000000000001","ok"]]}]}"#;
    let rows = parse_loki(loki, 0).unwrap();
    assert_eq!(rows[0].labels["app.kubernetes.io/name"], "cart");

    let otlp = br#"{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1797552000000000002","body":{"stringValue":"paid"}}]}]}]}"#;
    let rows = parse_otlp(otlp, &["service.name".into()], 0).unwrap();
    assert_eq!(rows[0].labels["service.name"], "checkout");
    assert_eq!(
        rows[0].record.fields["service.name"],
        sf_types::ScalarValue::Utf8("checkout".into())
    );

    let (rows, _) = parse_elasticsearch_bulk(
        b"{\"index\":{}}\n{\"message\":\"from bulk\",\"kubernetes\":{\"pod_labels\":{\"app.kubernetes.io/name\":\"cart\"}}}\n",
        &[],
        0,
        &FieldMap::default(),
    )
    .unwrap();
    assert_eq!(
        rows[0].record.fields["kubernetes.pod_labels.app.kubernetes.io/name"],
        sf_types::ScalarValue::Utf8("cart".into())
    );
}
