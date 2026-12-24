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

//! Compare two implementations on identical input. Set REVERSE_ORDER=1
//! to run the upstream function before the local one.
use arrow::array::{BinaryArray, StringArray};
use arrow::datatypes::{DataType, Field};
use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use datafusion::common::{config::ConfigOptions, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_comet_spark_expr::SparkContains as Comet;
use datafusion_spark::function::string::contains::SparkContains as Spark;
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::hint::black_box;
use std::sync::Arc;

fn measure(c: &mut Criterion, shape: &str, rows: usize, left: ColumnarValue, right: ColumnarValue) {
    let args = vec![left, right];
    let arg_fields = args
        .iter()
        .map(|a| Arc::new(Field::new("arg", a.data_type(), true)))
        .collect();
    let args = ScalarFunctionArgs {
        args,
        arg_fields,
        number_rows: rows,
        return_field: Arc::new(Field::new("result", DataType::Boolean, true)),
        config_options: Arc::new(ConfigOptions::default()),
    };
    let comet = Comet::new();
    let spark = Spark::new();
    let mut legacy = args.clone();
    let mut label = "comet";
    if shape.ends_with("binary_scalar") {
        // This is an expanded-column reference only, not a timing for native
        // scalar support. The old kernel rejects a non-null binary scalar.
        assert!(comet.invoke_with_args(args.clone()).is_err());
        legacy.args[1] = ColumnarValue::Array(args.args[1].to_array(rows).unwrap());
        label = "comet_expanded";
    }
    let a = comet
        .invoke_with_args(legacy.clone())
        .unwrap()
        .to_array(rows)
        .unwrap();
    let b = spark
        .invoke_with_args(args.clone())
        .unwrap()
        .to_array(rows)
        .unwrap();
    assert_eq!(a.as_ref(), b.as_ref(), "{shape} {rows}");

    let mut cases: [(&str, &dyn ScalarUDFImpl, &ScalarFunctionArgs); 2] =
        [(label, &comet, &legacy), ("spark", &spark, &args)];
    if std::env::var_os("REVERSE_ORDER").is_some() {
        cases.reverse();
    }
    let mut g = c.benchmark_group(format!("contains/{rows}/{shape}"));
    for (name, udf, input) in cases {
        g.bench_function(name, |b| {
            b.iter_batched(
                || input.clone(),
                |args| black_box(udf.invoke_with_args(black_box(args)).unwrap()),
                BatchSize::SmallInput,
            );
        });
    }
    g.finish();
}

fn bench(c: &mut Criterion) {
    let literal = |s: &str| ColumnarValue::Scalar(ScalarValue::Utf8(Some(s.to_owned())));
    for rows in [8192, 65536] {
        for random in [false, true] {
            let mut rng = StdRng::seed_from_u64(7976);
            let mode = if random { "mixed" } else { "fixed" };
            let mut h = Vec::with_capacity(rows);
            let mut n = Vec::with_capacity(rows);
            for _ in 0..rows {
                let len = if random { rng.random_range(0..=96) } else { 16 };
                let suffix = if !random || rng.random_bool(0.5) {
                    "comet"
                } else {
                    "other"
                };
                let v = format!("{}{suffix}", "a".repeat(len));
                h.push((!random || !rng.random_bool(0.125)).then_some(v));
                let needle = if random && rng.random_bool(0.5) {
                    "missing"
                } else {
                    "comet"
                };
                n.push((!random || !rng.random_bool(0.125)).then_some(needle));
            }
            let strings = ColumnarValue::Array(Arc::new(StringArray::from(h.clone())));
            let patterns = ColumnarValue::Array(Arc::new(StringArray::from(n.clone())));
            measure(
                c,
                &format!("{mode}/string_scalar"),
                rows,
                strings.clone(),
                literal("comet"),
            );
            measure(
                c,
                &format!("{mode}/scalar_string"),
                rows,
                literal("datafusion-comet"),
                patterns.clone(),
            );
            measure(c, &format!("{mode}/string_array"), rows, strings, patterns);
            let bytes: BinaryArray = h
                .iter()
                .map(|s| {
                    s.as_ref().map(|s| {
                        let mut v = s.as_bytes().to_vec();
                        if v.ends_with(b"comet") {
                            v.extend([0, 255]);
                        }
                        v
                    })
                })
                .collect();
            let needles: BinaryArray = n
                .iter()
                .map(|s| {
                    s.map(|s| {
                        if s == "comet" {
                            &b"\x00\xff"[..]
                        } else {
                            &b"missing"[..]
                        }
                    })
                })
                .collect();
            let binary = ColumnarValue::Array(Arc::new(bytes));
            measure(
                c,
                &format!("{mode}/binary_array"),
                rows,
                binary.clone(),
                ColumnarValue::Array(Arc::new(needles)),
            );
            measure(
                c,
                &format!("{mode}/binary_scalar"),
                rows,
                binary,
                ColumnarValue::Scalar(ScalarValue::Binary(Some(vec![0, 255]))),
            );
        }
    }
    measure(
        c,
        "string_literals",
        1,
        literal("datafusion-comet"),
        literal("comet"),
    );
}

criterion_group!(benches, bench);
criterion_main!(benches);
