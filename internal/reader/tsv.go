package reader

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
)

// TSVReader reads tab-separated records, taking every field literally.
//
// TSV has no quoting. IANA's text/tab-separated-values says a field is the bytes
// between two tabs, so a double quote in one is an ordinary character. Reading
// TSV with a CSV reader brings CSV's quote handling with it: a value as plain as
// 5'9" tall fails the whole import with `bare " in non-quoted-field`.
type TSVReader struct {
	// source is the input, kept until the scanner is made, which is on first
	// use so a lowered maxRecord sizes the buffer it is read through.
	source  io.Reader
	scanner *bufio.Scanner
	// fields is the field count of the first record, which decides what a blank
	// line means. See Read.
	fields int
	read   bool
	// line counts the lines handed back, so a refusal can name the one that
	// caused it.
	line int
	// maxRecord bounds one record. Zero reads maxRecordSize; a test lowers it
	// to reach the bound without producing the whole of it.
	maxRecord int
}

// NewTSVReader returns a reader over the tab-separated records in r.
func NewTSVReader(r io.Reader) *TSVReader {
	return &TSVReader{source: r}
}

// recordLimit is the largest record this reader will hold.
func (t *TSVReader) recordLimit() int {
	if t.maxRecord > 0 {
		return t.maxRecord
	}
	return maxRecordSize
}

// records is the scanner, made on first use.
//
// A record is a line, and a line can be as long as the data in it, so the
// buffer grows to the limit rather than stopping at the 64 KiB a scanner
// defaults to -- that default would fail the whole read on a file whose rows
// are merely wide.
func (t *TSVReader) records() *bufio.Scanner {
	if t.scanner == nil {
		limit := t.recordLimit()
		source := &failureRecorder{source: t.source}
		t.scanner = bufio.NewScanner(source)
		t.scanner.Buffer(make([]byte, 0, min(bufio.MaxScanTokenSize, limit)), limit)
		t.scanner.Split(source.scanLines)
	}
	return t.scanner
}

// failureRecorder remembers the error its source failed with, so the split
// function can tell a last line cut short by that failure from a last line
// that simply has no newline.
type failureRecorder struct {
	source io.Reader
	err    error
}

// Read implements io.Reader.
func (f *failureRecorder) Read(p []byte) (int, error) {
	n, err := f.source.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		f.err = err
	}
	return n, err
}

// scanLines is bufio.ScanLines, except that the bytes after the last newline
// are not a line when the source failed rather than ended. A scanner calls the
// split function with atEOF set on either, and ScanLines would hand the partial
// line back as a record, which then fails the column check and hides the
// source's error. Returning the error stops the scan and makes it what
// Scanner.Err reports; the complete lines before it are still handed out first.
func (f *failureRecorder) scanLines(data []byte, atEOF bool) (int, []byte, error) {
	if atEOF && f.err != nil && !bytes.Contains(data, []byte{'\n'}) {
		return 0, nil, f.err
	}
	return bufio.ScanLines(data, atEOF)
}

// Read returns the next record, or io.EOF when there are none left.
//
// A blank line is a record only in a one-column file, where it is that column's
// empty value. With more columns it cannot be a record of that shape, so it is
// skipped, as a CSV reader skips it.
func (t *TSVReader) Read() ([]string, error) {
	scanner := t.records()
	for scanner.Scan() {
		t.line++
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" && t.read && t.fields > 1 {
			continue
		}

		record := strings.Split(line, "\t")
		// The width comes from the first line that holds something. A line of
		// whitespace is one field and is not a record the header search keeps,
		// so letting it set the width made every blank line further down a
		// record of the wrong shape in a file that reads perfectly well.
		if !t.read && !blankLine(line) {
			t.fields = len(record)
			t.read = true
		}
		return record, nil
	}

	if err := scanner.Err(); err != nil {
		// A record past the limit is the one failure worth wording here: the
		// scanner reports its own buffer, which says nothing to a caller holding
		// the file. Everything else is the source's failure and is passed on.
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, recordTooLongError(t.line+1, t.recordLimit())
		}
		return nil, err
	}
	return nil, io.EOF
}

// ReadAll returns every remaining record.
func (t *TSVReader) ReadAll() ([][]string, error) {
	var records [][]string
	for {
		record, err := t.Read()
		if errors.Is(err, io.EOF) {
			return records, nil
		}
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
}
