use sf_codec::{
    Encoding, MAX_ROWS, decode_column, decode_frame, decode_timestamps, encode_column,
    encode_frame, encode_timestamps,
};
use sf_types::{
    ColumnData, Error, NamedColumn,
    ScalarValue::{self, *},
};

fn text(s: &str) -> ScalarValue {
    Utf8(s.to_owned())
}

// Materialize for comparison only. The decoder must keep dictionaries and
// constants compact and null/missing distinct, even for sparse columns.
fn at(col: &NamedColumn, row: usize) -> ScalarValue {
    if col.presence.as_ref().is_some_and(|p| !p.get(row).unwrap()) {
        return Missing;
    }
    let (nulls, value) = match &col.data {
        ColumnData::Missing => return Missing,
        ColumnData::Constant(v) => return v.clone(),
        ColumnData::Int64 { values, nulls } => (nulls, Int64(values[row])),
        ColumnData::Float64 { values, nulls } => (nulls, Float64(values[row])),
        ColumnData::Bool { values, nulls } => (nulls, Bool(values.get(row).unwrap())),
        ColumnData::Utf8 {
            data,
            offsets,
            nulls,
        } => {
            let range = offsets[row] as usize..offsets[row + 1] as usize;
            (nulls, text(std::str::from_utf8(&data[range]).unwrap()))
        }
        ColumnData::Dictionary { dict, codes, nulls } => {
            (nulls, text(dict.get(codes[row] as usize).unwrap()))
        }
    };
    if nulls.as_ref().is_some_and(|n| n.get(row).unwrap()) {
        Null
    } else {
        value
    }
}

fn round_trip(input: &[ScalarValue], expected: Encoding) -> Vec<ScalarValue> {
    let (encoding, bytes) = encode_column(input).unwrap();
    assert_eq!(encoding, expected);
    let framed = encode_frame(&bytes, 1).unwrap();
    let payload = decode_frame(&framed).unwrap();
    let (rows, col) = decode_column("field".into(), &payload).unwrap();
    assert_eq!(rows, input.len());
    assert_eq!(col.name, "field");
    for cut in 0..bytes.len().min(100) {
        assert!(decode_column(String::new(), &bytes[..cut]).is_err());
    }
    (0..rows).map(|i| at(&col, i)).collect()
}

#[test]
fn constants_and_absent_values() {
    for value in [
        Null,
        Bool(false),
        Float64(1.5),
        Int64(-1),
        text(""),
        text("上海"),
    ] {
        let values = vec![value; 30];
        assert_eq!(round_trip(&values, Encoding::Constant), values);
    }
    let values = vec![Missing; 100];
    assert_eq!(round_trip(&values, Encoding::Missing), values);
    let values = [Missing, Null, Missing];
    assert_eq!(round_trip(&values, Encoding::Null), values);
}

#[test]
fn sparse_and_typed_values() {
    for (encoding, values) in [
        (
            Encoding::Raw,
            vec![Missing, Null, text(""), text("0"), text("001")],
        ),
        (
            Encoding::DecimalText,
            vec![text("-32"), text("12"), Null, Missing],
        ),
        (
            Encoding::Ipv4,
            vec![text("10.0.0.1"), text("255.0.0.2"), Missing],
        ),
        (
            Encoding::Prefix,
            vec![text("主机-甲"), Null, Missing, text("主机-乙")],
        ),
        (
            Encoding::Int64,
            vec![Int64(i64::MIN), Missing, Null, Int64(i64::MAX)],
        ),
        (
            Encoding::Float64,
            vec![Float64(-0.), Null, Float64(0.), Float64(1.25)],
        ),
        (Encoding::Bool, vec![Bool(true), Null, Bool(false), Missing]),
    ] {
        assert_eq!(round_trip(&values, encoding), values);
    }
    let mut sparse = vec![Missing; MAX_ROWS];
    sparse[MAX_ROWS - 1] = Int64(9000);
    assert!(encode_column(&sparse).unwrap().1.len() < MAX_ROWS / 8 + 20);
    assert_eq!(round_trip(&sparse, Encoding::Int64), sparse);
    sparse.push(Null);
    assert_eq!(encode_column(&sparse), Err(Error::Limit));
    assert!(encode_column(&[]).is_err());
}

#[test]
fn mixed_types_are_text_without_conflating_null_and_missing() {
    let values = [
        Int64(200),
        Missing,
        Null,
        text(""),
        text("ok"),
        Bool(true),
        Float64(2.5),
    ];
    assert_eq!(
        round_trip(&values, Encoding::Raw),
        [
            text("200"),
            Missing,
            Null,
            text(""),
            text("ok"),
            text("true"),
            text("2.5")
        ]
    );
}

#[test]
fn dictionary_frequency_order_thresholds_and_early_exit() {
    let values: Vec<_> = [text("z"), text("a"), text("b"), text("z"), Null, Missing]
        .into_iter()
        .cycle()
        .take(24)
        .collect();
    assert_eq!(round_trip(&values, Encoding::Dictionary), values);
    let (_, bytes) = encode_column(&values).unwrap();
    let (_, col) = decode_column(String::new(), &bytes).unwrap();
    let ColumnData::Dictionary { dict, .. } = col.data else {
        panic!("dictionary expanded")
    };
    assert_eq!(dict.data, b"zab");
    let unique: Vec<_> = (0..4100).map(|n| Utf8(format!("k{}", n % 1025))).collect();
    assert_eq!(round_trip(&unique, Encoding::Raw), unique);
    let mut skew = vec![text("x"); 9];
    skew.push(text("this dictionary would cost over forty percent"));
    assert_eq!(round_trip(&skew, Encoding::Raw), skew);
}

#[test]
fn frozen_v1_frame_and_timestamp_bytes() {
    // [true, missing, null, false], CRC independently computed with 0x82f63b78.
    let frame = [
        0x53, 0x46, 0x4c, 0x47, 1, 0, 0, 0, 9, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0xa5, 0x9d, 9,
        0x2e, 5, 3, 4, 0, 0, 0, 13, 4, 1,
    ];
    let values = [Bool(true), Missing, Null, Bool(false)];
    let (_, bytes) = encode_column(&values).unwrap();
    assert_eq!(encode_frame(&bytes, 1).unwrap(), frame);
    assert_eq!(decode_frame(&frame).unwrap(), bytes);
    let times = [0, 3, 5, 9];
    let expected = [
        4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1, 3, 33,
    ];
    assert_eq!(encode_timestamps(&times).unwrap(), expected);
    assert_eq!(decode_timestamps(&expected).unwrap(), times);
}

#[test]
fn reject_malformed_inner_payloads() {
    for bad in [
        &[6, 0, 1, 0, 0, 0, 1, 0xff][..],      // invalid UTF-8
        &[5, 3, 1, 0, 0, 0, 0, 1],             // both missing and null
        &[7, 0, 4, 0, 0, 0, 1, 1, b'a', 1, 1], // dictionary index out of range
        &[0, 0, 1, 0, 0, 0, 1],                // trailing byte
        &[99, 0, 1, 0, 0, 0],                  // unknown encoding
        &[0, 0, 255, 255, 255, 255],           // oversized count
    ] {
        assert!(decode_column(String::new(), bad).is_err());
    }
}
