use parquet::file::reader::{FileReader, SerializedFileReader};
use sf_export::{promoted_state, write_parquet};
use sf_query::Row;
use sf_types::{ScalarValue, StreamLabels};
use std::collections::BTreeMap;
use std::fs::File;

fn field_text(record: &parquet::record::Row, name: &str) -> String {
    match record
        .get_column_iter()
        .find(|(n, _)| *n == name)
        .unwrap()
        .1
    {
        parquet::record::Field::Str(text) => text.clone(),
        other => other.to_string().trim_matches('"').to_string(),
    }
}

fn row(fields: BTreeMap<String, ScalarValue>) -> Row {
    Row {
        time: 1_797_552_000_000_000_001,
        labels: StreamLabels::from([("app".into(), "cart".into())]),
        fields,
    }
}

#[test]
fn parquet_export_keeps_missing_and_null_distinct() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.parquet");
    let mut missing = BTreeMap::new();
    missing.insert("_msg".into(), ScalarValue::Utf8("missing-flag".into()));
    missing.insert("app".into(), ScalarValue::Utf8("cart".into()));
    let mut explicit_null = BTreeMap::new();
    explicit_null.insert("_msg".into(), ScalarValue::Utf8("null-flag".into()));
    explicit_null.insert("app".into(), ScalarValue::Utf8("cart".into()));
    explicit_null.insert("flag".into(), ScalarValue::Null);
    explicit_null.insert("level".into(), ScalarValue::Null);
    let mut present = BTreeMap::new();
    present.insert("_msg".into(), ScalarValue::Utf8("ok".into()));
    present.insert("app".into(), ScalarValue::Utf8("cart".into()));
    present.insert("flag".into(), ScalarValue::Utf8("yes".into()));
    present.insert("level".into(), ScalarValue::Utf8("info".into()));
    assert_eq!(
        write_parquet(&path, vec![row(missing), row(explicit_null), row(present)]).unwrap(),
        3
    );
    let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
    let meta = reader.metadata().file_metadata();
    assert_eq!(meta.num_rows(), 3);
    let schema = meta.schema_descr();
    let names: Vec<_> = schema
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    assert!(names.contains(&"_time".into()));
    assert!(names.contains(&"_time_ns".into()));
    assert!(names.contains(&"_extra_json".into()));
    assert!(names.contains(&"_present_json".into()));

    let mut extra = Vec::new();
    let mut present_json = Vec::new();
    let mut iter = reader.get_row_iter(None).unwrap();
    while let Some(record) = iter.next().transpose().unwrap() {
        extra.push(field_text(&record, "_extra_json"));
        present_json.push(field_text(&record, "_present_json"));
    }
    assert!(!extra[0].contains("flag"));
    assert!(extra[1].contains("\"flag\":null"));
    assert!(extra[2].contains("\"flag\":\"yes\""));
    assert_eq!(
        promoted_state(&present_json[0], "level").unwrap(),
        "missing"
    );
    assert_eq!(promoted_state(&present_json[1], "level").unwrap(), "null");
    assert_eq!(promoted_state(&present_json[2], "level").unwrap(), "value");
}
