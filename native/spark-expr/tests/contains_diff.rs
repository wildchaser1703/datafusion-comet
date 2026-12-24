// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Run against Comet before removing its local kernel.

use arrow::array::{Array, ArrayRef, BinaryArray, BooleanArray, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field};
use datafusion::common::{config::ConfigOptions, Result, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_comet_spark_expr::SparkContains as Comet;
use datafusion_spark::function::string::contains::SparkContains as Spark;
use std::sync::Arc;

fn invoke(
    udf: &dyn ScalarUDFImpl,
    left: &ColumnarValue,
    right: &ColumnarValue,
    rows: usize,
) -> Result<ColumnarValue> {
    let args = vec![left.clone(), right.clone()];
    let arg_fields = args
        .iter()
        .map(|a| Arc::new(Field::new("arg", a.data_type(), true)))
        .collect();
    udf.invoke_with_args(ScalarFunctionArgs {
        args,
        arg_fields,
        number_rows: rows,
        return_field: Arc::new(Field::new("result", DataType::Boolean, true)),
        config_options: Arc::new(ConfigOptions::default()),
    })
}

fn compare(left: &ColumnarValue, right: &ColumnarValue, rows: usize, expected: &[Option<bool>]) {
    let legacy = invoke(&Comet::new(), left, right, rows).unwrap();
    let upstream = invoke(&Spark::new(), left, right, rows).unwrap();
    match (legacy, upstream) {
        (ColumnarValue::Array(a), ColumnarValue::Array(b)) => {
            assert_eq!(a.as_ref(), b.as_ref());
            assert_eq!(
                b.as_any().downcast_ref::<BooleanArray>().unwrap(),
                &BooleanArray::from(expected.to_vec())
            );
        }
        (ColumnarValue::Scalar(a), ColumnarValue::Scalar(b)) => {
            assert_eq!(a, b);
            assert_eq!(b, ScalarValue::Boolean(expected[0]));
        }
        other => panic!("result shape changed: {other:?}"),
    }
}

fn scalar(a: &ArrayRef, row: usize) -> ColumnarValue {
    ColumnarValue::Scalar(ScalarValue::try_from_array(a, row).unwrap())
}

fn array(a: &ArrayRef) -> ColumnarValue {
    ColumnarValue::Array(Arc::clone(a))
}

#[test]
fn string_columns_literals_and_dictionary_scalars() {
    let h = StringArray::from(vec![
        Some("café\0猫"),
        Some("CAT"),
        Some(""),
        None,
        Some("comet"),
        Some("é"),
    ]);
    let n = StringArray::from(vec![
        Some("é"),
        Some("cat"),
        Some(""),
        Some("猫"),
        None,
        Some("e\u{301}"),
    ]);
    let rows = h.len();
    for dt in [
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
    ] {
        let h = cast(&h, &dt).unwrap();
        let n = cast(&n, &dt).unwrap();
        let both = [Some(true), Some(false), Some(true), None, None, Some(false)];
        compare(&array(&h), &array(&n), rows, &both);
        compare(
            &array(&h),
            &scalar(&n, 0),
            rows,
            &[
                Some(true),
                Some(false),
                Some(false),
                None,
                Some(false),
                Some(true),
            ],
        );
        compare(
            &scalar(&h, 0),
            &array(&n),
            rows,
            &[
                Some(true),
                Some(false),
                Some(true),
                Some(true),
                None,
                Some(false),
            ],
        );
        compare(
            &array(&h),
            &scalar(&n, 2),
            rows,
            &[
                Some(true),
                Some(true),
                Some(true),
                None,
                Some(true),
                Some(true),
            ],
        );
        compare(&array(&h), &scalar(&n, 4), rows, &[None; 6]);
        compare(&scalar(&h, 3), &array(&n), rows, &[None; 6]);
        compare(
            &array(&h.slice(1, 4)),
            &array(&n.slice(1, 4)),
            4,
            &both[1..5],
        );
        compare(&array(&h.slice(0, 0)), &scalar(&n, 0), 0, &[]);
        compare(&scalar(&h, 0), &array(&n.slice(0, 0)), 0, &[]);
        for (row, value) in both.iter().enumerate() {
            for rows in [0, 1, 8] {
                compare(&scalar(&h, row), &scalar(&n, row), rows, &[*value]);
            }
        }
        let utf8 = ColumnarValue::Scalar(ScalarValue::Utf8(Some("é".into())));
        compare(
            &array(&h),
            &utf8,
            rows,
            &[
                Some(true),
                Some(false),
                Some(false),
                None,
                Some(false),
                Some(true),
            ],
        );
        compare(
            &utf8,
            &array(&n),
            rows,
            &[
                Some(true),
                Some(false),
                Some(true),
                Some(false),
                None,
                Some(false),
            ],
        );
    }
}

#[test]
fn binary_columns_and_null_scalars() {
    let h: Vec<Option<&[u8]>> = vec![
        Some(b"\x00\xff\x01"),
        Some(b""),
        Some(b"x"),
        None,
        Some(b"\x80"),
    ];
    let n: Vec<Option<&[u8]>> = vec![Some(b"\xff"), Some(b""), Some(b"xy"), Some(b"x"), None];
    for dt in [
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
    ] {
        let h = cast(&BinaryArray::from(h.clone()), &dt).unwrap();
        let n = cast(&BinaryArray::from(n.clone()), &dt).unwrap();
        compare(
            &array(&h),
            &array(&n),
            5,
            &[Some(true), Some(true), Some(false), None, None],
        );
        compare(&array(&h), &scalar(&n, 4), 5, &[None; 5]);
        compare(&scalar(&h, 3), &array(&n), 5, &[None; 5]);
        compare(&array(&h.slice(0, 0)), &array(&n.slice(0, 0)), 0, &[]);
        compare(&scalar(&h, 0), &scalar(&n, 4), 5, &[None]);
    }
}

#[test]
fn non_null_binary_scalars_match_the_equivalent_comet_columns() {
    // The old scalar path rejects binary. Use its byte-preserving array path
    // as the reference and verify the old error separately.
    let h: Vec<Option<&[u8]>> = vec![
        Some(b"\x00\xff\x01"),
        Some(b""),
        Some(b"xy"),
        None,
        Some(b"\x80"),
    ];
    let n: Vec<Option<&[u8]>> = vec![Some(b"\xff"), Some(b""), Some(b"xy"), Some(b"\x00"), None];
    for dt in [
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ] {
        let h = cast(&BinaryArray::from(h.clone()), &dt).unwrap();
        let n = cast(&BinaryArray::from(n.clone()), &dt).unwrap();
        for (left, right, expected) in [
            (
                array(&h),
                scalar(&n, 0),
                vec![Some(true), Some(false), Some(false), None, Some(false)],
            ),
            (
                array(&h),
                scalar(&n, 1),
                vec![Some(true), Some(true), Some(true), None, Some(true)],
            ),
            (
                scalar(&h, 0),
                array(&n),
                vec![Some(true), Some(true), Some(false), Some(true), None],
            ),
            (scalar(&h, 0), scalar(&n, 0), vec![Some(true); 5]),
            (scalar(&h, 2), scalar(&n, 0), vec![Some(false); 5]),
        ] {
            let err = invoke(&Comet::new(), &left, &right, 5).unwrap_err();
            assert!(err.to_string().contains("requires string type"), "{err}");
            let old = invoke(
                &Comet::new(),
                &array(&left.to_array(5).unwrap()),
                &array(&right.to_array(5).unwrap()),
                5,
            )
            .unwrap();
            let new = invoke(&Spark::new(), &left, &right, 5).unwrap();
            assert_eq!(
                matches!(new, ColumnarValue::Scalar(_)),
                matches!(
                    (&left, &right),
                    (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
                )
            );
            let new = new.to_array(5).unwrap();
            assert_eq!(old.to_array(5).unwrap().as_ref(), new.as_ref());
            assert_eq!(
                new.as_any().downcast_ref::<BooleanArray>().unwrap(),
                &BooleanArray::from(expected)
            );
        }
    }
}

#[test]
fn utf8_scalar_and_binary_column() {
    let bytes: Vec<Option<&[u8]>> = vec![Some(b"\xffabc"), Some(b""), Some(b"z"), None];
    let col = BinaryArray::from(bytes);
    for dt in [
        DataType::Binary,
        DataType::LargeBinary,
        DataType::BinaryView,
    ] {
        let binary = array(&cast(&col, &dt).unwrap());
        let text = ColumnarValue::Scalar(ScalarValue::Utf8(Some("abc".into())));
        compare(
            &binary,
            &text,
            4,
            &[Some(true), Some(false), Some(false), None],
        );
        compare(
            &text,
            &binary,
            4,
            &[Some(false), Some(true), Some(false), None],
        );
    }
}

#[test]
fn null_and_invalid_scalars() {
    let left = ColumnarValue::Array(Arc::new(StringArray::from(vec![Some("abc"), None])));
    let null = ColumnarValue::Scalar(ScalarValue::Null);
    compare(&left, &null, 2, &[None, None]);
    compare(&null, &left, 2, &[None, None]);
    compare(&null, &null, 2, &[None]);
    let number = ColumnarValue::Scalar(ScalarValue::Int32(Some(123)));
    for (h, n) in [(&number, &left), (&left, &number)] {
        assert!(invoke(&Comet::new(), h, n, 2).is_err());
        assert!(invoke(&Spark::new(), h, n, 2).is_err());
    }
}
