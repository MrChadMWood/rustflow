use flow_core::expansion::{
    ExpansionBounds, ExpansionLayout, FillValue, SourcePosition, ZipPolicy,
};
use flow_model::{Error, Limits};
use serde_json::json;

fn bounds(rows: usize) -> ExpansionBounds {
    ExpansionBounds::new(8, rows).unwrap()
}

fn fill() -> FillValue {
    FillValue::new(
        &json!({"tag":"null"}),
        Limits {
            bytes: 1024,
            depth: 16,
            nodes: 128,
            integer_digits: 32,
        },
    )
    .unwrap()
}

#[test]
fn products_refuse_overflow_and_limits_before_any_row_exists() {
    assert_eq!(
        ExpansionBounds::new(0, 1).err(),
        Some(Error("INVALID_EXPANSION_BOUNDS"))
    );
    assert_eq!(
        ExpansionBounds::new(1, 0).err(),
        Some(Error("INVALID_EXPANSION_BOUNDS"))
    );
    assert_eq!(
        ExpansionLayout::product(&[], bounds(10)).err(),
        Some(Error("INVALID_EXPANSION_INPUTS"))
    );
    assert_eq!(
        ExpansionLayout::zip(&[], ZipPolicy::Strict, bounds(10)).err(),
        Some(Error("INVALID_EXPANSION_INPUTS"))
    );
    assert_eq!(
        ExpansionLayout::product(&[1; 9], bounds(10)).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        ExpansionLayout::product(&[usize::MAX, 2], bounds(usize::MAX)).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        ExpansionLayout::product(&[3, 4], bounds(11)).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    let exact = ExpansionLayout::product(&[3, 4], bounds(12)).unwrap();
    assert_eq!(exact.cardinality(), 12);
    assert_eq!(
        exact.row(11).unwrap(),
        vec![SourcePosition::Input(2), SourcePosition::Input(3)]
    );
    assert_eq!(exact.row(12), Err(Error("EXPANSION_POSITION_OUT_OF_RANGE")));
    // A genuine empty factor yields no materialization, even when an earlier
    // partial product would overflow. Source admission is a separate proof.
    let empty = ExpansionLayout::product(&[usize::MAX, 2, 0], bounds(1)).unwrap();
    assert_eq!(empty.cardinality(), 0);
    assert_eq!(empty.row(0), Err(Error("EXPANSION_POSITION_OUT_OF_RANGE")));
}

#[test]
fn explicit_zip_modes_keep_padding_distinct_from_a_null_value() {
    assert_eq!(
        ExpansionLayout::zip(&[2, 3], ZipPolicy::Strict, bounds(10)).err(),
        Some(Error("ZIP_LENGTH_MISMATCH"))
    );
    let shortest = ExpansionLayout::zip(&[2, 3], ZipPolicy::Shortest, bounds(10)).unwrap();
    assert_eq!(shortest.cardinality(), 2);
    assert!(shortest.fill().is_none());
    let strict = ExpansionLayout::zip(&[2, 2], ZipPolicy::Strict, bounds(2)).unwrap();
    assert_eq!(
        strict.row(1).unwrap(),
        vec![SourcePosition::Input(1), SourcePosition::Input(1)]
    );
    let longest = ExpansionLayout::zip(&[2, 3], ZipPolicy::Longest(fill()), bounds(10)).unwrap();
    assert_eq!(longest.cardinality(), 3);
    assert_eq!(
        longest.row(2).unwrap(),
        vec![SourcePosition::Fill, SourcePosition::Input(2)]
    );
    assert_eq!(
        longest.fill().unwrap().canonical_bytes(),
        br#"{"tag":"null"}"#
    );
    let invalid = serde_json::Value::Null;
    assert_eq!(
        FillValue::new(
            &invalid,
            Limits {
                bytes: 1024,
                depth: 16,
                nodes: 128,
                integer_digits: 32
            }
        )
        .err(),
        Some(Error("INVALID_VALUE"))
    );
    assert_eq!(invalid, serde_json::Value::Null);
    let mapped = ExpansionLayout::map(5, bounds(5)).unwrap();
    assert_eq!(mapped.input_lengths(), &[5]);
    assert_eq!(mapped.row(2).unwrap(), vec![SourcePosition::Input(2)]);
    assert_eq!(
        ExpansionLayout::map(5, bounds(4)).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    let empty = ExpansionLayout::map(0, bounds(1)).unwrap();
    assert_eq!(empty.cardinality(), 0);
    assert_eq!(
        empty.row_with_meter(0, &mut |_| panic!("empty layout has no row")),
        Err(Error("EXPANSION_POSITION_OUT_OF_RANGE"))
    );
}

fn product_oracle(lengths: &[usize]) -> Vec<Vec<SourcePosition>> {
    let mut rows = vec![Vec::new()];
    for &length in lengths {
        let mut next = Vec::new();
        for prefix in rows {
            for index in 0..length {
                let mut row = prefix.clone();
                row.push(SourcePosition::Input(index));
                next.push(row);
            }
        }
        rows = next;
    }
    rows
}

#[test]
fn layouts_match_independent_materializing_oracles_at_small_finite_sizes() {
    let mut cases = 0;
    for arity in 1..=4 {
        for mut number in 0..5usize.pow(arity) {
            let mut lengths = Vec::new();
            for _ in 0..arity {
                lengths.push(number % 5);
                number /= 5;
            }
            let product = ExpansionLayout::product(&lengths, bounds(1024)).unwrap();
            let expected = product_oracle(&lengths);
            assert_eq!(product.cardinality(), expected.len());
            for (index, row) in expected.into_iter().enumerate() {
                assert_eq!(
                    product.row(index).unwrap(),
                    row,
                    "lengths={lengths:?} row={index}"
                );
            }
            let strict = ExpansionLayout::zip(&lengths, ZipPolicy::Strict, bounds(1024));
            if lengths.iter().all(|length| *length == lengths[0]) {
                assert_eq!(strict.unwrap().cardinality(), lengths[0]);
            } else {
                assert_eq!(strict.err(), Some(Error("ZIP_LENGTH_MISMATCH")));
            }
            for (policy, size) in [
                (ZipPolicy::Shortest, *lengths.iter().min().unwrap()),
                (ZipPolicy::Longest(fill()), *lengths.iter().max().unwrap()),
            ] {
                let layout = ExpansionLayout::zip(&lengths, policy, bounds(1024)).unwrap();
                assert_eq!(layout.cardinality(), size);
                for index in 0..size {
                    let row: Vec<_> = lengths
                        .iter()
                        .map(|&length| {
                            if index < length {
                                SourcePosition::Input(index)
                            } else {
                                SourcePosition::Fill
                            }
                        })
                        .collect();
                    assert_eq!(layout.row(index).unwrap(), row);
                }
            }
            cases += 1;
        }
    }
    assert_eq!(cases, 780);
}

#[test]
fn metering_exhaustion_stops_without_partial_layout_or_source_mutation() {
    let lengths = [2, 3];
    for allowance in 0..=4usize {
        let mut remaining = allowance;
        let mut failed = false;
        let result = ExpansionLayout::product_with_meter(&lengths, bounds(6), &mut |amount| {
            assert!(!failed, "no callback after a meter failure");
            if let Some(next) = remaining.checked_sub(amount) {
                remaining = next;
                Ok(())
            } else {
                failed = true;
                Err(Error("RESOURCE_LIMIT"))
            }
        });
        if allowance == 4 {
            let layout = result.unwrap();
            assert_eq!(remaining, 0);
            for row_budget in 0..=4usize {
                let mut left = row_budget;
                let mut stopped = false;
                let row = layout.row_with_meter(5, &mut |amount| {
                    assert!(!stopped);
                    match left.checked_sub(amount) {
                        Some(next) => {
                            left = next;
                            Ok(())
                        }
                        None => {
                            stopped = true;
                            Err(Error("RESOURCE_LIMIT"))
                        }
                    }
                });
                if row_budget == 4 {
                    assert_eq!(
                        row.unwrap(),
                        vec![SourcePosition::Input(1), SourcePosition::Input(2)]
                    );
                    assert_eq!(left, 0);
                } else {
                    assert_eq!(row, Err(Error("RESOURCE_LIMIT")));
                }
            }
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(lengths, [2, 3]);
    }
}

#[test]
fn zip_meter_exhaustion_stops_without_partial_layout() {
    let lengths = [2, 2];
    for allowance in 0..=4usize {
        let mut remaining = allowance;
        let mut stopped = false;
        let result = ExpansionLayout::zip_with_meter(
            &lengths,
            ZipPolicy::Strict,
            bounds(2),
            &mut |amount| {
                assert!(!stopped);
                match remaining.checked_sub(amount) {
                    Some(next) => {
                        remaining = next;
                        Ok(())
                    }
                    None => {
                        stopped = true;
                        Err(Error("RESOURCE_LIMIT"))
                    }
                }
            },
        );
        if allowance == 4 {
            assert_eq!(result.unwrap().cardinality(), 2);
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
            assert!(stopped);
        }
        assert_eq!(lengths, [2, 2]);
    }
}
