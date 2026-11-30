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

[gremlins](https://github.com/go-gremlins/gremlins) v0.6.0 changes one comparison, bound or arithmetic operator at a time and runs the package's tests; a mutant no test notices is a line the tests execute without checking. The `Mutation` workflow (`.github/workflows/mutation.yml`) mutates the lines a pull request changes, and every package once a week in one job per package.

```sh
gremlins unleash --workers 4 --timeout-coefficient 10 --exclude-files / ./internal/infer
git config diff.context 0; git config diff.interHunkContext 0   # one hunk per edit, so --diff sees every changed line
gremlins unleash --diff origin/main --workers 4 .
```

`--exclude-files /` keeps a run to the one directory it is given. Run `--diff` from the module root, where the paths git prints match the files gremlins mutates.

Efficacy (killed / (killed + lived)) measured on 2026-11-19, the first full run. A timed-out mutant is one whose tests no longer finish, counted apart from both:

| Package | Killed | Lived | Timed out | Efficacy |
|---|---|---|---|---|
| `.` (root package) | 798 | 94 | 10 | 89.46% |
| `prep` | 623 | 41 | 2 | 93.83% |
| `internal/infer` | 68 | 1 | 5 | 98.55% |
| `internal/reader` | 727 | 81 | 15 | 89.98% |
| `internal/codec` | 75 | 8 | 2 | 90.36% |
| `internal/textin` | 40 | 8 | 3 | 83.33% |
| `internal/writer` | 53 | 2 | 0 | 96.36% |
| `internal/atomicwrite` | 36 | 0 | 0 | 100.00% |
| `internal/parser/ach` | 235 | 13 | 0 | 94.76% |
| `internal/parser/wire` | 376 | 7 | 0 | 98.17% |
| `internal/parser` | 12 | 0 | 0 | 100.00% |
| `dialect/internal/parser` | 518 | 35 | 20 | 93.67% |
| `dialect/internal/lower` | 415 | 20 | 2 | 95.40% |
| `dialect/internal/token` | 170 | 72 | 4 | 70.25% |
| `dialect/internal/render` | 199 | 17 | 0 | 92.13% |
| `dialect/internal/runtime` | 2559 | 256 | 12 | 90.91% |

`internal/infer` was 79.73% before the edge cases in `TestNumericLiteralPredicatesOnTheirEdges` were added; the one mutant left changes `>=` to `>` at 2^63, where the conversion back to int64 fails either way. The row for the root package is the run of 2026-11-27. `internal/parser/ach` was 43.05% until its tables were written back through one field reader and `TestWriteBack_EveryColumnRoundTrips` edited every cell of every fixture, and 86.29% until the tests in `convert_edges_test.go` named the batch and entry one past the last and counted the addenda of an entry; most of the 13 mutants left fill cells that are already empty. The rows for `dialect/internal/parser`, `dialect/internal/lower` and `dialect/internal/render` are local runs of 2026-11-29. `dialect/internal/lower` was 76.88% (77.00% on the hosted runner) until `TestEveryClauseIsLowered` put a construct to rewrite in every clause the walk visits and the tests beside it pinned the dialect rules that choose between two spellings. `dialect/internal/render` was 76.17% until `TestRenderWritesEveryClauseBack` held each clause to an exact rendering, which the reparse test cannot do for a clause dropped both times. `dialect/internal/parser` was 77.15% until `TestWhatTheParserReadReachesSQLite` and `TestWhereTheParserStops` pinned what a query becomes, or the error and position it stops at, for the spellings one dialect reads and another refuses. The rows for `prep` and the `internal` packages other than `internal/reader`, `internal/infer` and `internal/parser/ach` are local runs of 2026-11-29, after `TestValidatorsOnTheEdgesOfTheirRanges`, `TestFieldCountMismatchNamesTheLine`, `TestValidateFieldWidthsReportsTruncationWhereverItSits`, `TestRefusalsNameTheColumn`, `TestAnUnnamedColumnIsWrittenWhereALabelCarriesIt`, `TestTSVRecordRefusesAFieldThatStartsWithASeparator` and `TestCommitStagedFile_ReportsTheRenameWhenNothingIsInTheWay` pinned the edges and error messages the mutants changed. The weekly run of 2026-11-29 had them at 92.33% (`prep`), 85.54% (`internal/codec`), 79.17% (`internal/textin`), 87.04% (`internal/writer`), 97.22% (`internal/atomicwrite`), 95.82% (`internal/parser/wire`) and 91.67% (`internal/parser`). The rows for `internal/reader` and `dialect/internal/runtime` are local runs of 2026-11-29 too. `internal/reader` was 77.53% until the `*_edges_test.go` tests held the XLSX, Parquet and delimited readers to the edges of their limits, row counts and line numbers. `dialect/internal/runtime` was 85.12% until `engine_edges_test.go` checked the PostgreSQL, MySQL and GoogleSQL helpers against answers read from PostgreSQL 17.11 and MySQL 8.4.11, and against calendar and integer arithmetic for GoogleSQL. Many of the mutants left there flip a boundary the code past it answers the same way, such as a pad length equal to the input's. The weekly run of 2026-11-22 measured `dialect` at 100%.

Two gates hold these numbers. A pull request fails when the lines it changes reach 90% efficacy or less, set in `.gremlins.yaml` because gremlins v0.6.0 ignores the value of `--threshold-efficacy`. The weekly run fails a package that falls to the floor of its own score, which the workflow writes into a config file per package and passes with `--config`. A floor is the score of the 2026-11-22 run truncated to a whole percent (2026-11-27 for the root package). A score equal to its floor fails too: `dialect/internal/lower` scored exactly 77.00% against a floor of 77 and failed on 2026-11-29. A floor raised since then is one point below the truncated score, so a timeout more or a mutant less on the hosted runner does not fail a package whose tests did not change: `dialect/internal/lower` 94, `dialect/internal/render` 91, `dialect/internal/parser` 92, `internal/atomicwrite` 99, `internal/parser` 99, `internal/parser/wire` 97, `internal/writer` 95, `internal/codec` 89, `internal/textin` 82, `internal/reader` 88, `internal/parser/ach` 93 and `dialect/internal/runtime` 89 (`prep` stays at 92); the environment variable `GREMLINS_UNLEASH_THRESHOLD_EFFICACY` reaches gremlins as a string, which it reads as no threshold. Both run with `GOFLAGS=-count=1`: gremlins times each mutant against a first run of the tests, and a run answered from the test cache takes milliseconds, so every mutant would time out.

## 32-bit platforms

The `Unit test (GOARCH=386)` job runs the packages that build for 386, where `int` is 32 bits. It found `REPEAT` and `REGEXP_COUNT` converting an int64 to int, which wraps there. The root package and anything whose tests import it are left out: `github.com/moov-io/ach`, which reads ACH files, declares constants past the range of a 32-bit int and does not compile for 386.

## Benchmarks

The benchmarks in the root package and `dialect` sit behind the `benchmark` build tag (`make benchmark`), because the root package's read 100,000 rows. The `Benchmark` workflow builds the base and the head of a pull request on one runner with `scripts/ci_benchmark.py`, runs the benchmarks of the root package, `dialect`, `prep`, `internal/parser/ach` and `internal/parser/wire` in turn for 8 rounds with `GOMAXPROCS=1`, and fails a benchmark whose median is more than 1.25 times the base's while even its fastest sample is slower than the base's median.

```sh
python3 scripts/ci_benchmark.py --base origin/main --head HEAD
```

## Coverage

The `Coverage` workflow fails a pull request that lowers the total, or takes it below 93%. The module was at 93.2% on 2026-11-27.
