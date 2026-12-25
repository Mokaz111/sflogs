use serde_json::json;
use sf_query::{Query, render_row};
use sf_types::{
    Cmp, ColumnBatch, ColumnData, ColumnPrune, NamedColumn, ScalarValue, StreamLabels, StringArena,
    TimeRange,
};

fn batch(timestamps: &[i64], messages: ColumnData) -> ColumnBatch {
    ColumnBatch {
        num_rows: timestamps.len(),
        timestamps: timestamps.to_vec(),
        stream_ids: vec![42; timestamps.len()],
        columns: vec![NamedColumn {
            name: "_msg".into(),
            presence: None,
            data: messages,
        }],
        selection: None,
    }
}

fn text(messages: &[&str]) -> ColumnData {
    let mut data = Vec::new();
    let mut offsets = vec![0];
    for message in messages {
        data.extend(message.as_bytes());
        offsets.push(data.len() as u32);
    }
    ColumnData::Utf8 {
        data,
        offsets,
        nulls: None,
    }
}

#[test]
fn combined_query_keeps_physical_indices_and_leaves_global_limit_to_scanner() {
    let query = Query::parse(
        r#"_time:15m {app="checkout", env = "prod"} error "payment declined" | limit 1"#,
        900_000_000_000,
    )
    .unwrap();
    assert_eq!(query.labels["app"], "checkout");
    assert_eq!(query.labels["env"], "prod");
    assert_eq!(query.limit, Some(1));
    assert_eq!(
        query.range,
        TimeRange {
            start: 0,
            end: 900_000_000_000
        }
    );
    let hit = "error: payment declined!";
    let mut data = batch(
        &[-1, 0, 1, 2, 3, query.range.end, query.range.end + 1],
        text(&[
            hit,
            hit,
            "errors: payment declined",
            "error: payment was declined",
            "ERROR: payment declined",
            hit,
            hit,
        ]),
    );
    let original = data.clone();
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection.take(), Some(vec![1, 5]));
    assert_eq!(data, original);
    data.selection = Some(vec![5, 3, 2]);
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![5]));
}

#[test]
fn timestamp_bounds_are_inclusive_and_preserve_nanoseconds() {
    let query = Query::parse(
        "_time:[2026-12-18T00:00:00.000000001Z, 2026-12-18T01:00:00Z]",
        0,
    )
    .unwrap();
    let TimeRange { start, end } = query.range;
    assert_eq!(end - start, 3_600_000_000_000 - 1);
    let mut data = batch(&[start - 1, start, end, end + 1], ColumnData::Missing);
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![1, 2]));
}

#[test]
fn quotes_protect_delimiters_and_match_constant_messages() {
    let query = Query::parse(r#"{app="a, } \"|"} "a \"| b"|limit 10"#, 0).unwrap();
    assert_eq!(query.labels["app"], "a, } \"|");
    let mut data = batch(
        &[10, 20],
        ColumnData::Constant(ScalarValue::Utf8("a \"| b".into())),
    );
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection, None);
}

#[test]
fn dictionary_tokens_respect_unicode_boundaries_nulls_and_presence() {
    let mut data = batch(
        &[0; 4],
        ColumnData::Dictionary {
            dict: StringArena {
                data: "错误-42有错误".as_bytes().to_vec(),
                offsets: vec![0, 9, 18],
            },
            codes: vec![0, 0, 0, 1],
            nulls: Some([false, true, false, false].into_iter().collect()),
        },
    );
    data.columns[0].presence = Some([true, true, false, true].into_iter().collect());
    Query::parse("错误", 0).unwrap().filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![0]));
}

#[test]
fn plan_range_filters_wildcard_rows() {
    let mut query = Query::parse("*", 0).unwrap();
    query.range = TimeRange { start: 2, end: 3 };
    let mut data = batch(&[1, 2, 3, 4], ColumnData::Missing);
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![1, 2]));
}

#[test]
fn wildcard_does_not_require_a_message_or_expand_a_selection() {
    let query = Query::parse("*", 0).unwrap();
    assert_eq!(query.range, TimeRange::ALL);
    assert_eq!(query.limit, None);
    assert!(query.labels.is_empty());
    let mut data = batch(&[1, 2], ColumnData::Missing);
    data.selection = Some(vec![0]);
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![0]));
    Query::parse("error", 0).unwrap().filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![]));
}

#[test]
fn unsupported_or_incomplete_syntax_is_not_silently_ignored() {
    for input in [
        "",
        "| limit 1",
        r#"{app="a", app="b"}"#,
        r#"{app="a",}"#,
        "{app=prod}",
        r#""unclosed"#,
        r#""foo"bar"#,
        "_time:0m",
        "_time:1w",
        "_time:1m _time:1h",
        "_time:9223372036854775807d",
        "_time:[bad, time]",
        "_time:[2026-12-18T01:00:00Z,2026-12-18T00:00:00Z]",
        "* | stats",
        "* | limit",
        "* | unknown 1",
        "* | limit -1",
        "* | limit 1 | limit 2",
        "* | limit 1 extra",
    ] {
        assert!(Query::parse(input, 0).is_err(), "accepted {input:?}");
    }
    assert!(Query::parse("_time:1s", i64::MIN).is_err());
}

#[test]
fn ndjson_preserves_types_and_omits_only_missing_fields() {
    use ScalarValue::*;
    let labels = StreamLabels::from([
        ("env".into(), "prod".into()),
        ("app".into(), "checkout".into()),
    ]);
    let mut data = batch(&[0, i64::MAX], text(&["other", "a\n\"b\""]));
    data.selection = Some(vec![1]);
    for (name, value) in [
        ("empty", Utf8(String::new())),
        ("absent", Missing),
        ("null", Null),
        ("ok", Bool(false)),
        ("latency", Float64(1.25)),
        ("count", Int64(i64::MIN)),
    ] {
        data.columns.push(NamedColumn {
            name: name.into(),
            presence: None,
            data: ColumnData::Constant(value),
        });
    }
    let line = render_row(&data, 1, &labels).unwrap();
    assert_eq!(line.last(), Some(&b'\n'));
    assert!(!line[..line.len() - 1].contains(&b'\n'));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&line).unwrap(),
        json!({
            "_time": i64::MAX, "_stream": r#"{app="checkout",env="prod"}"#, "_msg": "a\n\"b\"",
            "empty": "", "null": null, "ok": false, "latency": 1.25, "count": i64::MIN,
        })
    );
    assert!(render_row(&data, 2, &labels).is_err());
}

#[test]
fn pipes_project_filter_and_aggregate() {
    use sf_query::{apply_pipes, batch_rows};
    let query = Query::parse(
        r#"* | filter error | fields _msg, host | stats by (host) count() as n"#,
        0,
    )
    .unwrap();
    let mut data = batch(&[1, 2, 3], text(&["error one", "ok", "error two"]));
    data.columns.push(NamedColumn {
        name: "host".into(),
        presence: None,
        data: ColumnData::Constant(ScalarValue::Utf8("a".into())),
    });
    query.filter(&mut data).unwrap();
    let labels = StreamLabels::new();
    let rows = apply_pipes(batch_rows(&data, |_, _| &labels), &query.pipes).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].fields["n"], ScalarValue::Int64(2));
    assert!(Query::parse(r#"{app=~"cart|pay"} err* OR -debug"#, 0).is_ok());
    assert!(Query::parse("*", 0).unwrap().bloom_tokens().is_empty());
    assert_eq!(
        Query::parse("error \"payment declined\"", 0)
            .unwrap()
            .bloom_tokens(),
        ["error", "payment", "declined"]
    );
    assert!(
        Query::parse("err* OR error", 0)
            .unwrap()
            .bloom_tokens()
            .is_empty()
    );
}

#[test]
fn stream_terms_follow_each_row_of_a_mixed_batch() {
    use sf_query::batch_rows;
    use std::collections::BTreeMap;
    // Rows of two streams in one batch, as a V2 block may pack them.
    let mut data = batch(&[1, 2, 3], text(&["error", "error", "ok"]));
    data.stream_ids = vec![1, 2, 2];
    let mut labels = BTreeMap::new();
    labels.insert(1_u64, StreamLabels::from([("app".into(), "cart".into())]));
    labels.insert(2, StreamLabels::from([("app".into(), "pay".into())]));
    let labels_of = |batch: &ColumnBatch, row: usize| &labels[&batch.stream_ids[row]];
    for (query, expected) in [
        (r#"{app="cart"} error"#, vec![(1, "cart")]),
        (r#"{app="cart"} ok"#, vec![]),
        (r#"{app=~"pay|tip"}"#, vec![(2, "pay"), (3, "pay")]),
        ("error", vec![(1, "cart"), (2, "pay")]),
    ] {
        let mut data = data.clone();
        Query::parse(query, 0)
            .unwrap()
            .filter_with(&mut data, |batch, row| Ok(labels_of(batch, row)))
            .unwrap();
        let rows: Vec<_> = batch_rows(&data, labels_of)
            .into_iter()
            .map(|row| (row.time, row.labels["app"].clone()))
            .collect();
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(t, a)| (t, a.to_owned()))
            .collect();
        assert_eq!(rows, expected, "{query}");
    }
}

#[test]
fn quoted_fields_slashes_and_prefixes_parse_and_match() {
    let query = Query::parse(r#""kubernetes.pod_labels.app.kubernetes.io/name":cart"#, 0).unwrap();
    let mut data = batch(&[1, 2], text(&["hit", "miss"]));
    data.columns.push(NamedColumn {
        name: "kubernetes.pod_labels.app.kubernetes.io/name".into(),
        presence: None,
        data: ColumnData::Utf8 {
            data: b"cartpay".to_vec(),
            offsets: vec![0, 4, 7],
            nulls: None,
        },
    });
    query.filter(&mut data).unwrap();
    assert_eq!(data.selection, Some(vec![0]));

    let prefix = Query::parse("kubernetes.*:cart", 0).unwrap();
    let mut data = batch(&[1, 2], text(&["hit", "miss"]));
    data.columns.push(NamedColumn {
        name: "kubernetes.pod_name".into(),
        presence: None,
        data: ColumnData::Constant(ScalarValue::Utf8("cart".into())),
    });
    prefix.filter(&mut data).unwrap();
    assert_eq!(data.selection, None);

    assert!(Query::parse(r#"{app.kubernetes.io/name="cart"}"#, 0).is_ok());
    assert!(
        Query::parse(
            r#"* | fields "kubernetes.pod_labels.app.kubernetes.io/name""#,
            0
        )
        .is_ok()
    );
    assert!(Query::parse(r#""log.level":error"#, 0).is_ok());
    assert!(Query::parse(r#"'log.level':error"#, 0).is_ok());
}

#[test]
fn prune_hints_only_use_positive_conjuncts() {
    let query = Query::parse(r#"error host:="api" code:>=500"#, 0).unwrap();
    assert_eq!(
        query.prune_hints(),
        vec![
            ColumnPrune::Tokens {
                column: "_msg".into(),
                tokens: vec!["error".into()],
            },
            ColumnPrune::Tokens {
                column: "host".into(),
                tokens: vec!["api".into()],
            },
            ColumnPrune::Numeric {
                column: "code".into(),
                cmp: Cmp::Ge,
                bound: 500.0,
            },
        ]
    );
    let multi = Query::parse(r#"host:="a-b""#, 0).unwrap();
    assert_eq!(
        multi.prune_hints(),
        vec![ColumnPrune::Tokens {
            column: "host".into(),
            tokens: vec!["a".into(), "b".into()],
        }]
    );
    for input in [
        r#"host:="api" OR host:="web""#,
        r#"host:="api" -debug"#,
        r#"host:="null""#,
        r#"* | filter host:="api""#,
    ] {
        assert!(
            Query::parse(input, 0).unwrap().prune_hints().is_empty(),
            "unexpected hint for {input:?}"
        );
    }
    assert!(Query::parse(r#"{app=~"["}"#, 0).is_err());
    assert!(Query::parse(r#"host:~"[""#, 0).is_err());
    assert!(Query::parse(r#"_time:>100"#, 0).is_err());
}
