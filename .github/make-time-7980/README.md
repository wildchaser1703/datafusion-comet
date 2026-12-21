<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Comet make_time comparison

[Comet #7980](https://github.com/apache/datafusion-comet/issues/7980) · [Proposed three-file change](https://github.com/wildchaser1703/datafusion-comet/commit/572a250069f449e37652963fcfbe3774218113a5) · [Comparison run](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50817119907) · [Full Comet CI](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50817867718)

The [differential test](make_time_diff.rs) and [Criterion benchmark](make_time.rs) run on [Comet's original kernel](https://github.com/apache/datafusion-comet/blob/01bf7951e14969a479a338820143e9b42cf92dcc/native/spark-expr/src/datetime_funcs/make_time.rs) and [datafusion-spark 56.1.0](https://github.com/apache/datafusion-spark/blob/v56.1.0/crates/spark/src/function/datetime/make_time.rs) in the same build. The comparison harness lives only on the fork. Running it after the re-export would compare the upstream function with itself.

## Results

The [three Rust tests](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50817119907/job/156829878373) call both implementations directly, without coercion. Spark 4.1 and 4.2 supply `INT, INT, DECIMAL(16,6)`. The comparison covers that input contract. It makes no claim about uncoerced calls with other types.

- All 8,704 combinations matched across 8 choices of hour, 8 choices of minute, 17 choices of seconds and 8 combinations of scalar and column inputs. The 2,864 successful cases returned the same nanosecond values and nulls. All 5,840 errors agreed on the first invalid field, range and value. The test checks the additional Spark identifier and SQLSTATE explicitly.
- All 295,200 rows matched across 24 sliced batches, including empty arrays, with independent offsets and 0%, 10%, 50% or 100% null probability per column.
- When a null masked the first invalid row and subsequent rows had invalid hours and then invalid seconds, both kernels reported the hour from the first unmasked invalid row.

In the SQL fixture a NULL minute masks `-0.000001` seconds. A literal zero in place of the minute exposes the error. [The old kernel](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50818006799/job/156832931704) omitted `DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION` in both ANSI modes. With the re-export, the check passed with ANSI on and off on [Spark 4.1.3](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50818177241/job/156837287493) and [Spark 4.2.0](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50818177241/job/156837287504). The fixture checks native execution via `expect_native(staticinvoke)` and looks for the identifier in the error text. It does not assert a JVM exception class.

## Benchmark results

[Criterion output](https://github.com/wildchaser1703/datafusion-comet/actions/runs/50817119907/job/156829879113) · [Comparison code](https://github.com/wildchaser1703/datafusion-comet/tree/45cf082af39ec565d8a27c1ea99a79a5225b32fc/.github/make-time-7980) · [Runner configuration](https://github.com/wildchaser1703/datafusion-comet/blob/45cf082af39ec565d8a27c1ea99a79a5225b32fc/.github/workflows/check-make-time.yml)

The benchmark ran both UDFs on identical arrays in one binary, then reversed their order. It used an AMD EPYC 9V74 runner on Linux, Rust 1.100.1, Criterion 0.7 and Comet's optimized `ci` profile. Each case had 30 samples, one second of warmup and a two-second measurement target. **Times are medians in microseconds per batch.** Negative changes mean less time with upstream. Each percentage uses unrounded timings. Seconds were valid in every case.

| Rows    | Hour and minute nulls | Comet first | Upstream second | Upstream first | Comet second | Change, run 1 | Change, run 2 |
| ------- | --------------------- | ----------- | --------------- | -------------- | ------------ | ------------- | ------------- |
| 8,192   | None                  | 114.7       | 107.2           | 107.3          | 114.8        | -6.55%        | -6.54%        |
| 8,192   | 10% aligned           | 129.2       | 120.7           | 120.8          | 131.1        | -6.60%        | -7.86%        |
| 8,192   | 100%                  | 41.9        | 50.4            | 50.5           | 41.6         | +20.21%       | +21.45%       |
| 8,192   | 50% independent       | 74.3        | 71.0            | 71.1           | 74.5         | -4.55%        | -4.64%        |
| 65,536  | None                  | 1060.3      | 852.4           | 852.9          | 937.6        | -19.61%       | -9.04%        |
| 65,536  | 10% aligned           | 1034.3      | 960.5           | 964.1          | 1069.9       | -7.13%        | -9.89%        |
| 65,536  | 100%                  | 348.5       | 397.7           | 398.8          | 349.2        | +14.12%       | +14.21%       |
| 65,536  | 50% independent       | 1080.9      | 1075.9          | 1074.6         | 1079.9       | -0.46%        | -0.49%        |
| 524,288 | None                  | 7486.5      | 6798.2          | 6791.4         | 7908.5       | -9.19%        | -14.13%       |
| 524,288 | 10% aligned           | 8396.4      | 7647.4          | 7659.3         | 8429.1       | -8.92%        | -9.13%        |
| 524,288 | 100%                  | 2792.1      | 3144.5          | 3229.4         | 2810.9       | +12.62%       | +14.89%       |
| 524,288 | 50% independent       | 8847.4      | 8850.5          | 8764.2         | 8848.7       | +0.03%        | -0.96%        |

At 8,192 rows, upstream saved about 7.5 µs without nulls. When both integer columns were entirely null it cost an extra 8.5–8.9 µs. That slowdown repeated across sizes. With independent random nulls at the two larger sizes the differences were within 1%. The benchmark gives no estimate of the prevalence of entirely null columns or whole-query performance.

## Reproduction

In a full checkout of the [comparison commit](https://github.com/wildchaser1703/datafusion-comet/commit/45cf082af39ec565d8a27c1ea99a79a5225b32fc), use these commands in a disposable worktree. The commands replace the benchmark file in that worktree. They assume a Linux x86-64-v3 host with JDK 17 and the [project build dependencies](https://github.com/apache/datafusion-comet/blob/01bf7951e14969a479a338820143e9b42cf92dcc/docs/source/contributor-guide/development.md).

```bash
cp .github/make-time-7980/make_time_diff.rs native/spark-expr/tests/
cp .github/make-time-7980/make_time.rs native/spark-expr/benches/
cd native
export LD_LIBRARY_PATH="$JAVA_HOME/lib/server:${LD_LIBRARY_PATH:-}"
export RUSTFLAGS="-Ctarget-cpu=x86-64-v3 -Clink-arg=-fuse-ld=bfd"
cargo test --locked -p datafusion-comet-spark-expr --test make_time_diff -- --nocapture
args=(--locked --profile ci -p datafusion-comet-spark-expr --bench make_time -- --noplot --sample-size 30 --warm-up-time 1 --measurement-time 2)
cargo bench "${args[@]}" --save-baseline forward
REVERSE=1 cargo bench "${args[@]}" --save-baseline reverse
```

On the [proposed branch](https://github.com/wildchaser1703/datafusion-comet/tree/572a250069f449e37652963fcfbe3774218113a5), use the following from the repository root with JDK 17 and the project's Linux build dependencies. Use a clean Maven build for each Spark profile.

```bash
export SPARK_HOME="$PWD"
export LD_LIBRARY_PATH="$JAVA_HOME/lib/server:${LD_LIBRARY_PATH:-}"
(
  cd native
  cargo fmt --all -- --check
  cargo build --locked -p datafusion-comet
  cargo test --locked -p datafusion-comet-spark-expr --test test_udf_registration
  cargo test --locked -p datafusion-comet-spark-expr --lib datetime_funcs::
  cargo check --locked -p datafusion-comet-spark-expr --bench make_time
)
for profile in spark-4.1 spark-4.2; do
  ./mvnw -B -ntp -P"$profile" -Dtest=none \
    -Dsuites="org.apache.comet.CometSqlFileTestSuite make_time" clean test
done
```
