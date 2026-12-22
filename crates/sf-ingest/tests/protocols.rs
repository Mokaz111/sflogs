use sf_ingest::{parse_loki, parse_otlp};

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
