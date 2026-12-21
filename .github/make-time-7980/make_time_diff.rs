// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Run on the pre-migration Comet revision. Neither call goes through coerce_types.
use arrow::array::{AsArray, Decimal128Array, Int32Array, Time64NanosecondArray};
use arrow::datatypes::{DataType, Field, Time64NanosecondType, TimeUnit};
use datafusion::common::{config::ConfigOptions, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_comet_spark_expr::SparkMakeTime as Comet;
use datafusion_spark::function::datetime::make_time::SparkMakeTime as Upstream;
use std::sync::Arc;

fn invoke(
    udf: &dyn ScalarUDFImpl,
    args: &[ColumnarValue],
    rows: usize,
) -> Result<Time64NanosecondArray> {
    let result = udf.invoke_with_args(ScalarFunctionArgs {
        args: args.to_vec(),
        arg_fields: args
            .iter()
            .map(|v| Arc::new(Field::new("arg", v.data_type(), true)))
            .collect(),
        number_rows: rows,
        return_field: Arc::new(Field::new(
            "t",
            DataType::Time64(TimeUnit::Nanosecond),
            true,
        )),
        config_options: Arc::new(ConfigOptions::default()),
    })?;
    let ColumnarValue::Array(a) = result else {
        panic!("expected an array")
    };
    Ok(a.as_primitive::<Time64NanosecondType>().clone())
}

fn compare(args: &[ColumnarValue], rows: usize) -> bool {
    match (
        invoke(&Comet::new(), args, rows),
        invoke(&Upstream::new(), args, rows),
    ) {
        (Ok(a), Ok(b)) => {
            assert_eq!(a.len(), rows);
            assert_eq!(a, b, "different output for {args:?}");
            true
        }
        (Err(DataFusionError::Execution(a)), Err(DataFusionError::Execution(b))) => {
            // Require the full field, range and offending value. The wrapper is new.
            assert_eq!(
                format!("[DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION] {a}.  SQLSTATE: 22023"),
                b,
                "error mismatch for {args:?}"
            );
            false
        }
        (a, b) => panic!("mismatch for {args:?}: {a:?} vs {b:?}"),
    }
}

#[test]
fn make_time_grid() {
    let mut valid = 0;
    let mut errors = 0;
    for h in [
        None,
        Some(i32::MIN),
        Some(-1),
        Some(0),
        Some(12),
        Some(23),
        Some(24),
        Some(i32::MAX),
    ] {
        for m in [
            None,
            Some(i32::MIN),
            Some(-1),
            Some(0),
            Some(30),
            Some(59),
            Some(60),
            Some(i32::MAX),
        ] {
            for s in [
                None,
                Some(-9_999_999_999_999_999),
                Some(-1_500_000),
                Some(-1_000_000),
                Some(-1),
                Some(0),
                Some(1),
                Some(999_999),
                Some(1_000_000),
                Some(45_123_456),
                Some(59_999_999),
                Some(60_000_000),
                Some(100_500_000),
                Some(2_147_483_647_999_999),
                Some(2_147_483_648_000_000),
                Some(4_294_967_297_999_999),
                Some(9_999_999_999_999_999),
            ] {
                let scalars = [
                    ScalarValue::Int32(h),
                    ScalarValue::Int32(m),
                    ScalarValue::Decimal128(s, 16, 6),
                ];
                for mask in 0..8 {
                    let rows = if mask == 0 { 1 } else { 3 };
                    let args: Vec<_> = scalars
                        .iter()
                        .enumerate()
                        .map(|(i, v)| {
                            if mask & (1 << i) == 0 {
                                ColumnarValue::Scalar(v.clone())
                            } else {
                                ColumnarValue::Array(v.to_array_of_size(rows).unwrap())
                            }
                        })
                        .collect();
                    let success = compare(&args, rows);
                    assert_eq!(
                        success,
                        h.is_none()
                            || m.is_none()
                            || s.is_none()
                            || (matches!(h, Some(0..=23))
                                && matches!(m, Some(0..=59))
                                && matches!(s, Some(0..=59_999_999)))
                    );
                    if success {
                        valid += 1
                    } else {
                        errors += 1
                    }
                }
            }
        }
    }
    println!(
        "{} scalar/array cases: {valid} successful, {errors} matched errors",
        valid + errors
    );
}

#[test]
fn make_time_columns() {
    let mut seed = 7980_u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed >> 32
    };
    let mut total = 0;
    for rows in [0_usize, 1, 7, 64, 8192, 65_536] {
        for null_percent in [0, 10, 50, 100] {
            let h: Int32Array = (0..rows + 1)
                .map(|_| (next() % 100 >= null_percent).then(|| (next() % 24) as i32))
                .collect();
            let m: Int32Array = (0..rows + 2)
                .map(|_| (next() % 100 >= null_percent).then(|| (next() % 60) as i32))
                .collect();
            let s: Decimal128Array = (0..rows + 3)
                .map(|_| (next() % 100 >= null_percent).then(|| (next() % 60_000_000) as i128))
                .collect();
            let s = s.with_precision_and_scale(16, 6).unwrap();
            let args = [
                ColumnarValue::Array(Arc::new(h.slice(1, rows))),
                ColumnarValue::Array(Arc::new(m.slice(2, rows))),
                ColumnarValue::Array(Arc::new(s.slice(3, rows))),
            ];
            assert!(compare(&args, rows));
            total += rows;
        }
    }
    println!("{total} rows in 24 sliced batches");
}

#[test]
fn make_time_first_unmasked_error() {
    let seconds = Decimal128Array::from(vec![Some(-1), Some(0), Some(0), Some(60_000_000)])
        .with_precision_and_scale(16, 6)
        .unwrap();
    let args = [
        ColumnarValue::Array(Arc::new(Int32Array::from(vec![
            None,
            Some(0),
            Some(24),
            Some(1),
        ]))),
        ColumnarValue::Array(Arc::new(Int32Array::from(vec![
            Some(60),
            Some(1),
            Some(30),
            Some(2),
        ]))),
        ColumnarValue::Array(Arc::new(seconds)),
    ];
    assert!(!compare(&args, 4));
    assert!(invoke(&Upstream::new(), &args, 4)
        .unwrap_err()
        .to_string()
        .contains("HourOfDay"));
}
