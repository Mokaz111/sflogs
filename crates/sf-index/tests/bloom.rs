use anyhow::Result;
use sf_codec::Encoding;
use sf_index::bloom;
use sf_types::ScalarValue::Utf8;

#[test]
fn inserted_tokens_have_no_false_negatives() -> Result<()> {
    let values: Vec<_> = (0..200)
        .map(|i| Utf8(format!("payment declined id-{i} alpha")))
        .collect();
    let payload = bloom::build(Encoding::Raw, &values, true, 7, 1 << 20).expect("bloom");
    assert!(bloom::may_contain_tokens(
        &payload,
        7,
        &["payment", "declined"]
    )?);
    assert!(!bloom::may_contain_tokens(&payload, 7, &["missingtoken"])?);
    Ok(())
}

#[test]
fn dictionary_and_numeric_columns_skip_bloom() {
    let values = vec![Utf8("prod".into()), Utf8("prod".into())];
    assert!(bloom::build(Encoding::Dictionary, &values, false, 1, 1 << 20).is_none());
    let numbers = vec![Utf8("12".into()), Utf8("34".into())];
    assert!(bloom::build(Encoding::Raw, &numbers, false, 1, 1 << 20).is_none());
}
