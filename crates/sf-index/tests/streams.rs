use anyhow::Result;
use sf_index::streams::{self, Streams};
use sf_types::StreamLabels;
use std::collections::BTreeMap;
use tempfile::tempdir;

fn labels(app: &str) -> StreamLabels {
    BTreeMap::from([("app".into(), app.into())])
}

#[test]
fn publish_reload_and_resolve() -> Result<()> {
    let dir = tempdir()?;
    let mut streams = Streams::default();
    assert_eq!(streams.assign(&labels("cart")), 1);
    assert_eq!(streams.assign(&labels("checkout")), 2);
    streams::publish(dir.path(), &streams)?;
    let loaded = streams::load(dir.path())?;
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded.get(2), Some(&labels("checkout")));
    assert_eq!(
        loaded
            .resolve(&[("app".into(), "cart".into())])
            .iter()
            .collect::<Vec<_>>(),
        vec![1]
    );
    Ok(())
}

#[test]
fn loads_m1_stream_manifest() -> Result<()> {
    let dir = tempdir()?;
    let streams = BTreeMap::from([(1, labels("svc"))]);
    let crc = sf_codec::crc32c(&serde_json::to_vec(&streams)?);
    let body = serde_json::json!({"format_version":1,"streams":streams,"crc32c":crc});
    std::fs::write(dir.path().join("parts.json"), serde_json::to_vec(&body)?)?;
    let loaded = streams::load(dir.path())?;
    assert_eq!(loaded.get(1), Some(&labels("svc")));
    Ok(())
}
