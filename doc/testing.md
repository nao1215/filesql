# Testing

`make test` runs everything below except the long fuzz and property searches, which run on a schedule in CI.

## Examples and unit tests

Public functions have runnable examples in `example_api_test.go` (and `prep/example_api_test.go`, `dialect/example_test.go`), checked by `go test` against their `Output:` comments. Unit tests sit beside the source they test, one `_test.go` per source file.

## Property-based tests

The property tests draw their inputs with [rapid](https://pkg.go.dev/pgregory.net/rapid) and shrink a failure to a small counterexample. Their names start with `TestProperty_`.

- `compression_test.go`: what each codec writes it reads back byte for byte, two streams written one after another read back as their concatenation, and `RemoveCompressionExtension` takes off exactly the extension a codec adds.

## Metamorphic tests

A table has no single right answer to compare against, but the same table written in another way has to load the same. These tests generate a table and change only how it is written. Their names start with `TestMetamorphic_` and they live in `filesql_integration_test.go`.

- The same table as CSV, CSV with CRLF, TSV, LTSV and XLSX, as CSV through every codec that has a writer, and as CSV read one row per chunk, loads with the same column types and the same typed values.
- A table dumped as CSV, TSV, LTSV, Parquet or XLSX loads back as the table it was dumped from.

The generator mixes in empty cells, padded numbers, numbers past int64, exponent spellings, dates and text that needs quoting, because type inference draws its lines there.

## Differential tests

`TestDifferential_StoredValuesMatchSQLiteColumnAffinity` in `filesql_integration_test.go` loads a generated CSV with filesql, then builds the same table in a plain SQLite database with the column types filesql chose and every cell inserted as text. SQLite's column affinity decides what each cell becomes there, so the two have to hold the same values, apart from the documented rule that a blank cell in an INTEGER or REAL column is NULL.

## Running the generated tests longer

`go test` draws a hundred inputs per test. Draw more, or replay a failure, with rapid's flags:

```sh
go test . -run '^Test(Property|Metamorphic|Differential)_' -rapid.checks=20000
go test . -run '^TestMetamorphic_' -rapid.seed=<seed printed by the failure>
```

The `Property` workflow (`.github/workflows/property.yml`) draws 20,000 inputs per test every night with a new seed. A failure writes the shrunk input under `testdata/rapid/`, which is ignored by git and uploaded by the workflow.

## Fuzzing

The fuzz targets parse files and queries this package did not write: `FuzzCSVReader` (`internal/reader`), `FuzzParseFormats` and `FuzzParseBinary` (`internal/parser`), `FuzzCodecReader` (`internal/codec`), `FuzzTranslate` and `FuzzTranslationPrepares` (`dialect`), and `FuzzParse` and `FuzzLex` (`dialect/internal/parser`). `go test` runs their seed corpus. The `Fuzz` workflow searches each for 15 seconds on a pull request and for ten minutes every night.

```sh
go test ./internal/parser -run '^$' -fuzz '^FuzzParseFormats$' -fuzztime 1m
```

## Mutation testing

[gomagi](https://github.com/nao1215/gomagi) changes one comparison, bound, arithmetic or logical operator at a time and runs the tests that reach it; a mutant no test notices is a line the tests execute without checking. The `Mutation` workflow (`.github/workflows/mutation.yml`) mutates the lines a pull request changes, and the whole module once a week.

```sh
go install github.com/nao1215/gomagi/cmd/gomagi@latest
gomagi run ./...                        # the whole module
gomagi run --diff origin/main ./...     # only the lines changed since origin/main
gomagi run ./internal/infer             # one package
```

Score (killed / (killed + lived)) of the full run on 2026-12-01, which took 12m4s with `--workers 4` on a 32-CPU machine. A timed-out mutant is one whose tests no longer finish, counted apart from both:

| Package | Killed | Lived | Not covered | Timed out | Score |
|---|---|---|---|---|---|
| `dialect/internal/runtime` | 2894 | 426 | 93 | 37 | 87.17% |
| `internal/reader` | 932 | 134 | 35 | 27 | 87.43% |
| `.` (root package) | 867 | 146 | 10 | 23 | 85.59% |
| `dialect/internal/parser` | 653 | 95 | 166 | 32 | 87.30% |
| `prep` | 627 | 67 | 1 | 4 | 90.35% |
| `dialect/internal/lower` | 521 | 55 | 57 | 3 | 90.45% |
| `internal/parser/wire` | 350 | 19 | 2 | 0 | 94.85% |
| `dialect/internal/token` | 337 | 77 | 62 | 12 | 81.40% |
| `internal/parser/ach` | 236 | 16 | 7 | 0 | 93.65% |
| `dialect/internal/render` | 221 | 32 | 80 | 0 | 87.35% |
| `internal/codec` | 104 | 17 | 1 | 2 | 85.95% |
| `internal/infer` | 100 | 9 | 0 | 0 | 91.74% |
| `internal/writer` | 56 | 3 | 4 | 0 | 94.92% |
| `internal/textin` | 52 | 18 | 0 | 3 | 74.29% |
| `internal/atomicwrite` | 39 | 0 | 0 | 0 | 100.00% |
| `internal/parser` | 11 | 0 | 0 | 1 | 100.00% |
| `dialect` | 3 | 0 | 0 | 0 | 100.00% |
| all | 8003 | 1114 | 525 | 144 | 87.78% |

gomagi also inverts `&&` and `||`, `break` and `continue`, assignments and bitwise operators, which gremlins, used before, left out, so these scores are not comparable with the gremlins efficacy recorded before. The 10 mutants gomagi reports as not viable change a constant expression, such as `60 * microsPerSecond`, into one that does not compile.

Two gates hold these numbers. A pull request fails when the lines it changes score below 90%; one whose lines hold no mutant, such as a change to tests or comments, passes. The weekly run fails when the module scores below 86%, one point under the score above, so a timeout more on the hosted runner does not fail a module whose tests did not change.

## 32-bit platforms

The `Unit test (GOARCH=386)` job runs the packages that build for 386, where `int` is 32 bits. It found `REPEAT` and `REGEXP_COUNT` converting an int64 to int, which wraps there. The root package and anything whose tests import it are left out: `github.com/moov-io/ach`, which reads ACH files, declares constants past the range of a 32-bit int and does not compile for 386.

## Benchmarks

The benchmarks in the root package and `dialect` sit behind the `benchmark` build tag (`make benchmark`), because the root package's read 100,000 rows. The `Benchmark` workflow builds the base and the head of a pull request on one runner with `scripts/ci_benchmark.py`, runs the benchmarks of the root package, `dialect`, `prep`, `internal/parser/ach` and `internal/parser/wire` in turn for 8 rounds with `GOMAXPROCS=1`, and fails a benchmark whose median is more than 1.25 times the base's while even its fastest sample is slower than the base's median.

```sh
python3 scripts/ci_benchmark.py --base origin/main --head HEAD
```

## Coverage

The `Coverage` workflow fails a pull request that lowers the total, or takes it below 93%. The module was at 93.2% on 2026-11-27.
