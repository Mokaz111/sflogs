use sf_ingest::{parse_json_lines, parse_json_lines_with_depth, parse_timestamp};
use sf_types::{ScalarValue::*, canonical_stream};

#[test]
fn timestamps_share_units_offsets_and_range_checks() {
    let ns = 1_700_000_000_123_456_789;
    for (s, expected) in [
        ("1700000000123", 1_700_000_000_123_000_000),
        ("1700000000123456", 1_700_000_000_123_456_000),
        ("1700000000123456789", ns),
        ("2023-11-15T06:13:20.123456789+08:00", ns),
        ("1969-12-31T23:59:59.999999999Z", -1),
        ("-1700000000123", -1_700_000_000_123_000_000),
        ("-1700000000123456", -1_700_000_000_123_456_000),
        ("-9223372036854775808", i64::MIN),
        ("9223372036854775807", i64::MAX),
        ("0", 0),
    ] {
        assert_eq!(parse_timestamp(s).unwrap(), expected, "{s}");
    }
    for bad in [
        "",
        "1.0",
        "1e9",
        "9223372036854775808",
        "9999999999999",
        "9999999999999999",
        "-9223372036854775809",
        "2024-02-30T00:00:00Z",
        "2024-12-25T12:34:56",
        "2024-12-25T12:34:56.1234567891Z",
        "3000-01-01T00:00:00Z",
    ] {
        assert!(parse_timestamp(bad).is_err(), "{bad}");
    }
}

#[test]
fn preserves_order_duplicates_and_empty_messages_across_midnight() {
    let rows = parse_json_lines(
        br#"
          {"_time":"1970-01-01T00:00:00Z","_msg":""}
          {"_time":"1969-12-31T23:59:59.999999999Z"}
          {"_time":"-1700000000000","_msg":"a\nb"}
          {"_time":-1700000000000}
          {}"#,
        &[],
        123,
    )
    .unwrap();
    let timestamps: Vec<_> = rows.iter().map(|r| r.record.timestamp).collect();
    assert_eq!(
        timestamps,
        [
            0,
            -1,
            -1_700_000_000_000_000_000,
            -1_700_000_000_000_000_000,
            123
        ]
    );
    assert_eq!(rows[2].record.message, "a\nb");
    assert!(rows[0].record.message.is_empty() && rows[4].record.message.is_empty());
    assert!(
        rows.iter()
            .all(|r| r.record.fields.is_empty() && r.labels.is_empty())
    );
    assert!(parse_json_lines(b"\r\n  \t\n", &[], 42).unwrap().is_empty());
}

#[test]
fn labels_are_sorted_escaped_and_do_not_consume_fields() {
    let keys = ["zone", "app", "app", "x.id", "flag", "nil", "absent"].map(String::from);
    let rows = parse_json_lines(
        br#"{"zone":"","x":{"id":42},"flag":true,"app":"a\"b\\c","nil":null}"#,
        &keys,
        42,
    )
    .unwrap();
    let row = &rows[0];
    assert_eq!(row.record.stream_id, 0);
    assert_eq!(
        canonical_stream(&row.labels),
        r#"{app="a\"b\\c",flag="true",x.id="42",zone=""}"#
    );
    assert_eq!(row.record.fields["flag"], Bool(true));
    assert_eq!(row.record.fields["x.id"], Int64(42));
    assert_eq!(row.record.fields["zone"], Utf8(String::new()));
    assert_eq!(row.record.fields["nil"], Null);
    assert!(!row.record.fields.contains_key("absent"));
}

#[test]
fn raw_bytes_count_only_normalized_utf8_and_one_lf() {
    let canonical = "{\"_time\":1700000000000000000,\"_msg\":\"雪 \\n\",\"x.y\":1,\"z\":null}\n";
    let source = " { \"x\": { \"y\": 1 }, \"z\": null, \"_msg\": \"\\u96ea \\n\", \"_time\": 1700000000000 }\r\n";
    let rows = parse_json_lines(
        format!("{source}\n{}", source.trim_end()).as_bytes(),
        &["x.y".into()],
        0,
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], rows[1]);
    assert_eq!(rows[0].raw_bytes, canonical.len() as u64);
    assert_eq!(
        parse_json_lines(b"{}", &[], 7).unwrap()[0].raw_bytes,
        b"{\"_time\":7,\"_msg\":\"\"}\n".len() as u64
    );
}

#[test]
fn no_batch_coercion_and_no_silent_numeric_rounding() {
    let rows = parse_json_lines(
        br#"{"k":200,"max":9223372036854775807,"min":-9223372036854775808}
            {"k":"0200","n":18446744073709551616}
            {"k":false,"n":-9223372036854775809}
            {"k":1.25,"n":0.12345678901234567890123456789}
            {"k":"","n":1e9999}
            {"k":null,"n":1.2300}
            {}"#,
        &[],
        0,
    )
    .unwrap();
    let values: Vec<_> = rows
        .iter()
        .map(|r| r.record.fields.get("k").cloned().unwrap_or(Missing))
        .collect();
    assert_eq!(
        values,
        [
            Int64(200),
            Utf8("0200".into()),
            Bool(false),
            Utf8("1.25".into()),
            Utf8("".into()),
            Null,
            Missing
        ]
    );
    assert_eq!(rows[0].record.fields["max"], Int64(i64::MAX));
    assert_eq!(rows[0].record.fields["min"], Int64(i64::MIN));
    for (row, expected) in rows[1..].iter().zip([
        "18446744073709551616",
        "-9223372036854775809",
        "0.12345678901234567890123456789",
        "1e9999",
        "1.2300",
    ]) {
        assert_eq!(row.record.fields["n"], Utf8(expected.into()));
    }
}

#[test]
fn negative_zero_is_not_folded_into_an_integer() {
    let rows = parse_json_lines(br#"{"n":-0}"#, &["n".into()], 0).unwrap();
    assert_eq!(rows[0].record.fields["n"], Utf8("-0".into()));
    assert_eq!(rows[0].labels["n"], "-0");
}

#[test]
fn bounded_flattening_keeps_json_values_intact() {
    let body = br#"{"a":{"b":{"c":{"d":{"e":{"z":true, "f":42}}}}},"other":{},"arr":[ 18446744073709551616, null, {"x":"\u0061"} ]}"#;
    let row = &parse_json_lines(body, &[], 1).unwrap()[0];
    assert_eq!(
        row.record.fields["a.b.c.d.e"],
        Utf8(r#"{"f":42,"z":true}"#.into())
    );
    assert_eq!(row.record.fields["other"], Utf8("{}".into()));
    assert_eq!(
        row.record.fields["arr"],
        Utf8(r#"[18446744073709551616,null,{"x":"a"}]"#.into())
    );
    let deeper = parse_json_lines_with_depth(body, &[], 1, 6).unwrap();
    assert_eq!(deeper[0].record.fields["a.b.c.d.e.f"], Int64(42));
    assert!(parse_json_lines_with_depth(body, &[], 1, 0).is_err());
    assert!(parse_json_lines_with_depth(body, &[], 1, usize::MAX).is_err());
    let deep = format!("{{\"k\":{}0{}}}", "[".repeat(2000), "]".repeat(2000));
    assert!(parse_json_lines(deep.as_bytes(), &[], 0).is_err());
}

#[test]
fn width_cap_after_flattening_retains_labels_and_overflow_types() {
    let mut data: serde_json::Value = serde_json::json!({"a": {}, "z": "label"});
    for n in 0..999 {
        data["a"][format!("k{n:04}")] = n.into();
    }
    let parse = |v: &serde_json::Value| {
        parse_json_lines(&serde_json::to_vec(v).unwrap(), &["z".into()], 0)
            .unwrap()
            .remove(0)
    };
    let row = parse(&data);
    assert_eq!(row.record.fields.len(), 1000);
    assert!(!row.record.fields.contains_key("_overflow_fields"));
    data["a"]["n"] = serde_json::Value::Null;
    data["a"]["s"] = "01".into();
    let wide = parse(&data);
    assert_eq!(wide.record.fields.len(), 1000);
    assert_eq!(wide.labels["z"], "label");
    assert_eq!(wide.record.fields["z"], Utf8("label".into()));
    assert_eq!(
        wide.record.fields["_overflow_fields"],
        Utf8(r#"{"a.k0998":998,"a.n":null,"a.s":"01"}"#.into())
    );
}

#[test]
fn size_limit_is_on_input_bytes_before_trimming_and_excludes_crlf() {
    let mut line = b"{}".to_vec();
    line.resize(1 << 20, b' ');
    line.extend_from_slice(b"\r\n");
    assert_eq!(parse_json_lines(&line, &[], 0).unwrap().len(), 1);
    line.insert(2, b' ');
    assert!(
        parse_json_lines(&line, &[], 0)
            .unwrap_err()
            .to_string()
            .contains("1 MiB")
    );
    let amplified = format!(r#"{{"{}":{{"x":1,"y":2}}}}"#, "k".repeat(530_000));
    assert!(parse_json_lines(amplified.as_bytes(), &[], 0).is_err());
}

#[test]
fn malformed_records_reject_whole_batch_with_physical_line_number() {
    let bad_lines: &[&[u8]] = &[
        b"\xff",
        b"null",
        b"[]",
        b"{",
        b"{}{}",
        br#"{"k":01}"#,
        br#"{"k":"\ud800"}"#,
        br#"{"":1}"#,
        br#"{"_time":null}"#,
        br#"{"_time":"invalid"}"#,
        br#"{"_time":1.5}"#,
        br#"{"_msg":[]}"#,
        br#"{"_msg":null}"#,
        br#"{"_stream":"fake"}"#,
        br#"{"_stream_id":3}"#,
        br#"{"_overflow_fields":{}}"#,
        br#"{"_msg":"one","_msg":"two"}"#,
        br#"{"a":{"b":1},"a.b":2}"#,
        br#"{"x":1,"\u0078":2}"#,
        br#"{"x":[{"a":1,"a":2}]}"#,
    ];
    for bad in bad_lines {
        let mut input = b"{}\r\n \t\n".to_vec();
        input.extend_from_slice(bad);
        let err = parse_json_lines(&input, &[], 0).unwrap_err();
        assert!(err.to_string().starts_with("line 3:"), "{err}");
    }
    for key in ["", "_time", "_msg", "_stream", "_overflow_fields", "a=b"] {
        assert!(parse_json_lines(b"{}", &[key.into()], 0).is_err());
    }
}

#[test]
fn literal_dots_and_slashes_stay_in_flattened_names() {
    let rows = parse_json_lines(
        br#"{"log.level":"info","kubernetes":{"pod_name":"cart-1","pod_labels":{"app.kubernetes.io/name":"cart"}}}"#,
        &["kubernetes.pod_name".into()],
        1,
    )
    .unwrap();
    assert_eq!(rows[0].record.fields["log.level"], Utf8("info".into()));
    assert_eq!(
        rows[0].record.fields["kubernetes.pod_labels.app.kubernetes.io/name"],
        Utf8("cart".into())
    );
    assert_eq!(rows[0].labels["kubernetes.pod_name"], "cart-1");
    assert!(
        parse_json_lines(br#"{"a":{"b":1},"a.b":2}"#, &[], 0)
            .unwrap_err()
            .to_string()
            .contains("duplicate flattened field name")
    );
    let labeled = parse_json_lines(
        br#"{"app.kubernetes.io/name":"cart"}"#,
        &["app.kubernetes.io/name".into()],
        1,
    )
    .unwrap();
    assert_eq!(labeled[0].labels["app.kubernetes.io/name"], "cart");
}
