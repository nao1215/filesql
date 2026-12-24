package reader

import (
	"errors"
	"io"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readText reads body as format and collects every record it emits.
func readText(t *testing.T, body string, format Format, opts Options) (Result, [][]string, error) {
	t.Helper()
	var records [][]string
	result, err := Read(strings.NewReader(body), format, opts, func(c *Chunk) error {
		records = append(records, c.Records...)
		return nil
	})
	return result, records, err
}

// TestCSVRecordsThatEndWithoutATerminator pins the records a CSV reader builds
// when the file stops right after a delimiter or a closing quote, and the line
// number a syntax error names on a last line that has no line feed.
func TestCSVRecordsThatEndWithoutATerminator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want [][]string
	}{
		{"a delimiter is the last byte", "a,b\n1,", [][]string{{"1", ""}}},
		{"a closing quote is the last byte", "a,b\n1,\"x\"", [][]string{{"1", "x"}}},
		{"an empty quoted field is the last thing", "a,b\n1,\"\"", [][]string{{"1", ""}}},
		{"an empty quoted field comes first", "a,b\n\"\",2\n", [][]string{{"", "2"}}},
		{"a closing quote before CRLF", "a,b\n\"x\",\"y\"\r\n", [][]string{{"x", "y"}}},
		{"a blank CRLF line is no record", "a,b\r\n\r\n1,2\r\n", [][]string{{"1", "2"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, records, err := readText(t, tt.body, FormatCSV, Options{})
			require.NoError(t, err)
			assert.Equal(t, tt.want, records)
		})
	}

	t.Run("a quote never closed on the last line names that line", func(t *testing.T) {
		t.Parallel()

		_, _, err := readText(t, "a,b\n1,2\n3,\"x", FormatCSV, Options{})
		require.ErrorIs(t, err, ErrCSVSyntax)
		assert.Contains(t, err.Error(), "line 3:")
	})

	t.Run("a carriage return after a closing quote that ends nothing is refused", func(t *testing.T) {
		t.Parallel()

		reader := NewCSVReader(strings.NewReader("\"x\"\ry\n"))
		_, err := reader.Read()
		require.ErrorIs(t, err, ErrCSVSyntax)
		assert.Contains(t, err.Error(), "after a closing quote")
	})
}

// TestDelimitedRecordAtTheLimitLoads pins that the bound on one record is the
// largest record that loads, not the smallest one refused, for CSV, TSV and
// JSONL alike.
func TestDelimitedRecordAtTheLimitLoads(t *testing.T) {
	t.Parallel()

	const limit = 64
	for name, tt := range map[string]struct {
		format Format
		line   string
	}{
		"csv":   {FormatCSV, strings.Repeat("x", limit-1) + "\n"},
		"tsv":   {FormatTSV, strings.Repeat("x", limit-1) + "\n"},
		"jsonl": {FormatJSONL, `"` + strings.Repeat("x", limit-3) + `"` + "\n"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.Len(t, tt.line, limit)
			body := tt.line
			if tt.format != FormatJSONL {
				body = "h\n" + tt.line
			}
			_, records, err := readText(t, body, tt.format, Options{maxRecord: limit})
			require.NoError(t, err)
			assert.Len(t, records, 1)

			_, _, err = readText(t, strings.Replace(body, "x", "xx", 1), tt.format, Options{maxRecord: limit})
			assert.ErrorIs(t, err, ErrRecordTooLong)
		})
	}
}

// TestDelimitedReadCountsAndNumbersItsRows pins the row numbers Reconcile is
// handed, the totals the result reports, and that a ragged record with no
// Reconcile is kept as it came.
func TestDelimitedReadCountsAndNumbersItsRows(t *testing.T) {
	t.Parallel()

	t.Run("Reconcile sees only the ragged records, numbered from one", func(t *testing.T) {
		t.Parallel()

		var seen []int
		opts := Options{Reconcile: func(record []string, want, rowNum int) ([]string, bool, error) {
			seen = append(seen, rowNum)
			if rowNum == 3 {
				return nil, true, nil
			}
			return append(record, make([]string, want-len(record))...), false, nil
		}}
		result, records, err := readText(t, "a,b\n1,2\n3\n4\n5,6\n", FormatCSV, opts)
		require.NoError(t, err)
		assert.Equal(t, []int{2, 3}, seen)
		assert.Equal(t, [][]string{{"1", "2"}, {"3", ""}, {"5", "6"}}, records)
		assert.Equal(t, 4, result.Total)
		assert.Equal(t, 1, result.Skipped)
		assert.Equal(t, 3, result.Rows)
	})

	t.Run("a ragged record with no Reconcile is kept as it came", func(t *testing.T) {
		t.Parallel()

		_, records, err := readText(t, "a,b\n1\n", FormatCSV, Options{})
		require.NoError(t, err)
		assert.Equal(t, [][]string{{"1"}}, records)
	})

	t.Run("an input with nothing in it is empty, not malformed", func(t *testing.T) {
		t.Parallel()

		for _, format := range []Format{FormatCSV, FormatTSV} {
			_, _, err := readText(t, "", format, Options{})
			require.ErrorIs(t, err, ErrEmptyData)
			assert.NotErrorIs(t, err, ErrParsing)
		}
	})

	t.Run("a blank first line is passed over before the header", func(t *testing.T) {
		t.Parallel()

		result, records, err := readText(t, "\n  \na\tb\n1\t2\n", FormatTSV, Options{})
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, result.Header)
		assert.Equal(t, [][]string{{"1", "2"}}, records)
	})
}

// TestTSVBlankLines pins that a blank line is a record only in a file of one
// column, and that a TSV reader made directly reads with the default bound.
func TestTSVBlankLines(t *testing.T) {
	t.Parallel()

	t.Run("one column keeps a blank line as its empty value", func(t *testing.T) {
		t.Parallel()

		_, records, err := readText(t, "a\n1\n\n2\n", FormatTSV, Options{})
		require.NoError(t, err)
		assert.Equal(t, [][]string{{"1"}, {""}, {"2"}}, records)
	})

	t.Run("two columns pass over a blank line", func(t *testing.T) {
		t.Parallel()

		_, records, err := readText(t, "a\tb\n1\t2\n\n3\t4\n", FormatTSV, Options{})
		require.NoError(t, err)
		assert.Equal(t, [][]string{{"1", "2"}, {"3", "4"}}, records)
	})

	t.Run("a reader made directly reads a line", func(t *testing.T) {
		t.Parallel()

		record, err := NewTSVReader(strings.NewReader("a\tb\n")).Read()
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, record)
	})
}

// TestColumnHelpersOnTheirEdges pins the helpers a header goes through at the
// edges of what they accept: the widest table, the positions their messages
// name, and the letters at either end of the ASCII range.
func TestColumnHelpersOnTheirEdges(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateColumnCount(MaxColumns))
	require.ErrorIs(t, ValidateColumnCount(MaxColumns+1), ErrUnsupportedFormat)

	err := ValidateColumnNames([]string{"a", "b", "A"})
	require.ErrorIs(t, err, ErrDuplicateColumn)
	assert.Contains(t, err.Error(), "(column 3)")

	err = ValidateColumnNames([]string{"a", "b\x00"})
	require.ErrorIs(t, err, ErrInvalidData)
	assert.Contains(t, err.Error(), "column 2,")

	assert.Equal(t, "az@[`{", ASCIIFold("AZ@[`{"))
	assert.Equal(t, []string{"a", "column_2"}, NameBlankColumns([]string{"a", ""}))
	assert.Equal(t, []string{"a", "b"}, NameBlankColumns([]string{"a", "b"}))
	// A blank column's name moves along past every name the header wrote.
	assert.Equal(t, []string{"column_2", "column_2_2"}, NameBlankColumns([]string{"column_2", ""}))
	assert.Equal(t, []string{"column_2_2", "column_2_3", "column_2"},
		NameBlankColumns([]string{"column_2_2", "", "column_2"}))
}

// TestLTSVCountsAndNumbersItsRows pins the row numbers Unlabeled is handed and
// the totals the result reports, a skipped record included, and the position a
// NUL in a label is reported at.
func TestLTSVCountsAndNumbersItsRows(t *testing.T) {
	t.Parallel()

	var seen []int
	opts := Options{Unlabeled: func(_ []string, rowNum int) (bool, error) {
		seen = append(seen, rowNum)
		return true, nil
	}}
	result, records, err := readText(t, "a:1\n\nstray\na:2\tb:3\n", FormatLTSV, opts)
	require.NoError(t, err)
	assert.Equal(t, []int{2}, seen)
	assert.Equal(t, 3, result.Total)
	assert.Equal(t, 1, result.Skipped)
	assert.Equal(t, 2, result.Rows)
	assert.Len(t, records, 2)

	_, _, err = readText(t, "a:1\tb\x00:2\n", FormatLTSV, Options{})
	require.ErrorIs(t, err, ErrInvalidData)
	assert.Contains(t, err.Error(), "column 2,")
}

// TestLTSVReadsWithoutCopiesOfTheInput pins what reading LTSV allocates. The
// input was held three times over (the bytes, a string of them and a slice of
// every line) and each line built two maps, so 400 KB of short records
// allocated about a hundred times its size.
//
// It is not parallel because it reads the bytes the process allocated around
// the call.
func TestLTSVReadsWithoutCopiesOfTheInput(t *testing.T) { //nolint:paralleltest // measures process-wide allocation
	const lines = 100_000
	body := strings.Repeat("a:1\n", lines)

	rows := 0
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	result, err := readLTSV(strings.NewReader(body), Options{}, func(c *Chunk) error {
		rows += len(c.Records)
		return nil
	})
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	assert.Equal(t, lines, rows)
	assert.Equal(t, lines, result.Total)

	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("%d bytes of input allocated %d bytes", len(body), allocated)
	// A four-byte record costs a slice header and a string header to hold. That
	// is what remains, about 24 times the input against 240 before.
	assert.Less(t, allocated, uint64(32*len(body)))
}

// TestLTSVPlacesValuesByLabel pins where a record's values land when records
// name their labels in different orders and cases, and what a record that
// names none of a column gets.
func TestLTSVPlacesValuesByLabel(t *testing.T) {
	t.Parallel()

	result, records, err := readText(t, "b:1\ta:2\nA:3\tc:4\r\nc:5\n", FormatLTSV, Options{})
	require.NoError(t, err)
	assert.Equal(t, []string{"b", "a", "c"}, result.Header)
	assert.Equal(t, [][]string{{"1", "2", ""}, {"", "3", "4"}, {"", "", "5"}}, records)

	_, _, err = readText(t, "a:1\tA:2\n", FormatLTSV, Options{})
	require.ErrorIs(t, err, ErrDuplicateColumn)
}

// TestJSONReportsWhereItStopped pins the element and line numbers a JSON read
// names, how it words data after the array, and that a blank JSONL line is no
// value.
func TestJSONReportsWhereItStopped(t *testing.T) {
	t.Parallel()

	t.Run("an element past the limit is named by its position", func(t *testing.T) {
		t.Parallel()

		body := `[1,2,"` + strings.Repeat("x", 4096) + `"]`
		_, _, err := readText(t, body, FormatJSON, Options{maxRecord: 1024})
		require.ErrorIs(t, err, ErrRecordTooLong)
		assert.Contains(t, err.Error(), "element 3 ")
	})

	t.Run("a value after the array is invalid data of its own", func(t *testing.T) {
		t.Parallel()

		_, _, err := readText(t, `[1] 2`, FormatJSON, Options{})
		require.ErrorIs(t, err, ErrInvalidData)
		assert.Equal(t, "unexpected data after JSON array", err.Error())
	})

	t.Run("a stray close after the array carries the decoder's reason", func(t *testing.T) {
		t.Parallel()

		_, _, err := readText(t, `[1]]`, FormatJSON, Options{})
		require.ErrorIs(t, err, ErrInvalidData)
		assert.True(t, strings.HasPrefix(err.Error(), "unexpected data after JSON array: "), err.Error())
	})

	t.Run("a JSONL line that is not JSON is named by its number", func(t *testing.T) {
		t.Parallel()

		_, _, err := readText(t, "1\n\n{\n", FormatJSONL, Options{})
		require.ErrorIs(t, err, ErrInvalidData)
		assert.Contains(t, err.Error(), "line 3:")
	})

	t.Run("a blank JSONL line is passed over", func(t *testing.T) {
		t.Parallel()

		result, records, err := readText(t, "1\n\n  \n2\n", FormatJSONL, Options{})
		require.NoError(t, err)
		assert.Equal(t, [][]string{{"1"}, {"2"}}, records)
		assert.Equal(t, 2, result.Total)
	})

	t.Run("a JSONL source that fails is a parse error", func(t *testing.T) {
		t.Parallel()

		cause := errors.New("disk gone")
		_, err := Read(&failingReader{data: "1\n", err: cause}, FormatJSONL, Options{}, func(*Chunk) error { return nil })
		require.ErrorIs(t, err, cause)
		assert.ErrorIs(t, err, ErrParsing)
	})
}

// TestEveryFormatPassesOnTheLastChunksRefusal pins that the error emit returns
// for the chunk a read hands over last ends the read with that error, in every
// text format.
func TestEveryFormatPassesOnTheLastChunksRefusal(t *testing.T) {
	t.Parallel()

	refused := errors.New("emit refused")
	for name, tt := range map[string]struct {
		format Format
		body   string
	}{
		"csv":   {FormatCSV, "a\n1\n"},
		"tsv":   {FormatTSV, "a\n1\n"},
		"ltsv":  {FormatLTSV, "a:1\n"},
		"json":  {FormatJSON, "[1]"},
		"jsonl": {FormatJSONL, "1\n"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := Read(strings.NewReader(tt.body), tt.format, Options{}, func(*Chunk) error { return refused })
			assert.ErrorIs(t, err, refused)
		})
	}
}

// oneShotErrorReader hands over its data with err once, and io.EOF after that,
// the way a source fails a single read and then has nothing more.
type oneShotErrorReader struct {
	data string
	err  error
	done bool
}

func (o *oneShotErrorReader) Read(p []byte) (int, error) {
	if o.done {
		return 0, io.EOF
	}
	o.done = true
	return copy(p, o.data), o.err
}

// TestNormalizeLineEndingsReplaysTheErrorItsPeekTook pins that an error the
// source returns only once, to the peek that decides the line endings, still
// reaches the reader after the bytes that came with it.
func TestNormalizeLineEndingsReplaysTheErrorItsPeekTook(t *testing.T) {
	t.Parallel()

	cause := errors.New("source failed once")
	got, err := io.ReadAll(NormalizeLineEndings(&oneShotErrorReader{data: "a,b\n", err: cause}, FormatCSV))
	require.ErrorIs(t, err, cause)
	assert.Equal(t, "a,b\n", string(got))
}

// TestTSVReturnsTheSourceErrorWhenALineIsCutShort checks that a source which
// fails part way through a line is reported as the failure it is, before any
// of the partial line is handed out. The scanner gave the bytes after the last
// newline back as a final record, and the caller, which checks each record's
// width as it arrives, refused that short record as a column count mismatch
// before it ever asked for the next one and saw the source's error. A last line
// without a newline that ends with io.EOF is a whole line and still loads.
func TestTSVReturnsTheSourceErrorWhenALineIsCutShort(t *testing.T) {
	t.Parallel()

	// readUntilError returns the records Read hands out before its first
	// error, and that error.
	readUntilError := func(src io.Reader) ([][]string, error) {
		reader := NewTSVReader(src)
		var records [][]string
		for {
			record, err := reader.Read()
			if err != nil {
				return records, err
			}
			records = append(records, record)
		}
	}

	cause := errors.New("connection reset by peer")
	tests := []struct {
		name string
		src  io.Reader
		want [][]string
	}{
		{
			name: "a failure mid-line",
			src:  io.MultiReader(strings.NewReader("id\tname\n1"), iotest.ErrReader(cause)),
			want: [][]string{{"id", "name"}},
		},
		{
			name: "a failure right after a newline",
			src:  io.MultiReader(strings.NewReader("id\tname\n1\ta\n"), iotest.ErrReader(cause)),
			want: [][]string{{"id", "name"}, {"1", "a"}},
		},
		{
			// In a one-column file a blank line is a record, the column's empty
			// value, and it is a complete line even though the cut follows it.
			name: "a blank line just before the cut in a one-column file",
			src:  iotest.DataErrReader(io.MultiReader(strings.NewReader("a\n1\n\n2"), iotest.ErrReader(cause))),
			want: [][]string{{"a"}, {"1"}, {""}},
		},
		{
			name: "complete lines and a partial one delivered with the error",
			src:  iotest.DataErrReader(io.MultiReader(strings.NewReader("id\tname\n1\ta\n2"), iotest.ErrReader(cause))),
			want: [][]string{{"id", "name"}, {"1", "a"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			records, err := readUntilError(tt.src)
			require.ErrorIs(t, err, cause)
			assert.Equal(t, tt.want, records, "no part of the cut line may be handed out as a record")
		})
	}

	t.Run("a last line without a newline still loads", func(t *testing.T) {
		t.Parallel()

		records, err := readUntilError(strings.NewReader("id\tname\n1\ta"))
		require.ErrorIs(t, err, io.EOF)
		assert.Equal(t, [][]string{{"id", "name"}, {"1", "a"}}, records)
	})
}

// TestLTSVCountsTheCellsItFillsIn pins that the cells filled in for records
// naming fewer labels than the table has columns are held to the limit.
func TestLTSVCountsTheCellsItFillsIn(t *testing.T) {
	t.Parallel()

	// Three records of one label under four columns leave nine cells to fill in.
	const body = "a:0\tb:0\tc:0\td:0\na:1\na:2\na:3\n"

	_, records, err := readText(t, body, FormatLTSV, Options{MaxExpanded: 9})
	require.NoError(t, err)
	assert.Equal(t, [][]string{{"0", "0", "0", "0"}, {"1", "", "", ""}, {"2", "", "", ""}, {"3", "", "", ""}}, records)

	_, _, err = readText(t, body, FormatLTSV, Options{MaxExpanded: 8})
	require.ErrorIs(t, err, ErrTooLarge)
	require.ErrorIs(t, err, ErrParsing)
	assert.Contains(t, err.Error(), "past the limit of 8")
}

// TestMaxExpandedDefaultsBelowOne pins the limit a read uses when the caller
// names none, or names one that would refuse every input.
func TestMaxExpandedDefaultsBelowOne(t *testing.T) {
	t.Parallel()

	assert.Equal(t, int64(DefaultMaxExpanded), maxExpandedOf(Options{}))
	assert.Equal(t, int64(DefaultMaxExpanded), maxExpandedOf(Options{MaxExpanded: -1}))
	assert.Equal(t, int64(1), maxExpandedOf(Options{MaxExpanded: 1}))
	assert.Equal(t, int64(1<<30), int64(DefaultMaxExpanded))
}
