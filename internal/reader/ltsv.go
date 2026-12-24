package reader

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// labelOrder collects LTSV labels, keeping each one once and in the order it
// was first seen. LTSV has no header line, so the columns can only be the
// labels the records carry; the set has to be built while reading, and the
// order has to be remembered rather than recovered from the set afterwards.
type labelOrder struct {
	// index is the column each label names, keyed by the folded label.
	index map[string]int
	order []string
}

func newLabelOrder() *labelOrder {
	return &labelOrder{index: make(map[string]int)}
}

// add records a label, ignoring one already seen. Two labels differing only in
// case are one label, the way they are within a single record and the way
// SQLite compares the column names it ends up holding: keeping them apart made
// "id" and "ID" two columns, and the table SQLite was then asked to create was
// refused with an error naming neither the file nor the rule. The spelling kept
// is the one that named the column first.
func (l *labelOrder) add(name string) {
	folded := LTSVLabelKey(name)
	if _, known := l.index[folded]; known {
		return
	}
	l.index[folded] = len(l.order)
	l.order = append(l.order, name)
}

// readLTSV reads labeled tab-separated records in chunks.
//
// The whole input is read first because the columns are whatever labels the
// records carry, and the last record can still name one the earlier ones did
// not.
func readLTSV(src io.Reader, opts Options, emit Emit) (Result, error) {
	// A record is held whole while its pairs are read, so one record with no
	// terminator would otherwise make the read cost the whole stream. The file
	// is still read whole -- the columns are whatever labels the records carry
	// -- but a single record is bounded the way a delimited record and a JSONL
	// line are.
	//
	// The input is held once. It was held as bytes, as a string of them and as a
	// slice of every line, which for short records is four times the bytes again.
	bounded := newLineBoundedReader(NormalizeLineEndings(src, FormatLTSV), recordLimitOf(opts))
	var held strings.Builder
	if _, err := io.Copy(&held, bounded); err != nil {
		if errors.Is(err, ErrRecordTooLong) {
			return Result{}, err
		}
		return Result{}, parseError(err, "failed to read LTSV")
	}
	content := held.String()

	// First pass: collect the labels in the order they first appear. A map would
	// lose the order, and the column order is the file's to decide.
	labels := newLabelOrder()
	//
	// Both passes cut the lines and the pairs off the front of what is left. An
	// iterator over each line allocated per line, which for short records came
	// to more than the records themselves.
	for rest, more := content, true; more; {
		var line string
		line, rest, more = strings.Cut(rest, "\n")
		for pairs, morePairs := ltsvLine(line), true; morePairs; {
			var pair string
			pair, pairs, morePairs = strings.Cut(pairs, "\t")
			if key, _, ok := ltsvPair(pair); ok {
				labels.add(key)
			}
		}
	}
	if len(labels.order) == 0 {
		return Result{}, emptyError("no valid LTSV records found")
	}

	header := labels.order
	// The labels are the columns, so a file naming more of them than a table
	// holds is refused here rather than by the CREATE TABLE that follows.
	if err := ValidateColumnCount(len(header)); err != nil {
		return Result{}, err
	}
	result := Result{Header: header}
	rows := newChunker(header, opts, emit)
	filled := newFillBudget(opts)
	rowNum := 0
	// namedAt is the line that last named each column, which is how a label
	// repeated within one record is told from one named by an earlier record
	// without a set built per line.
	namedAt := make([]int, len(header))
	lineNum := 0
	// named is the values one line names and the column each goes to. It is
	// reused from line to line, and the record is built from it only once the
	// line is known to be kept, so a skipped line costs no record.
	type namedValue struct {
		column int
		value  string
	}
	var named []namedValue
	for rest, more := content, true; more; {
		var line string
		line, rest, more = strings.Cut(rest, "\n")
		lineNum++
		// Labels are compared folded; see LTSVLabelKey. A record's value goes to
		// the column the first record named, whatever case this one wrote it in.
		named = named[:0]
		var unlabeled []string
		for pairs, morePairs := ltsvLine(line), true; morePairs; {
			var pair string
			pair, pairs, morePairs = strings.Cut(pairs, "\t")
			key, value, ok := ltsvPair(pair)
			if !ok {
				// A field with nothing to name it is data no column can hold.
				// An empty one is not a field at all: a line ending in a tab,
				// and a line of nothing but tabs, are how a file separates its
				// records rather than how it writes one.
				if pair != "" {
					unlabeled = append(unlabeled, pair)
				}
				continue
			}
			if strings.ContainsRune(key, 0) {
				return Result{}, columnNameNULError(key, len(named)+1)
			}
			// A label repeated within the same record cannot be two distinct
			// columns; keeping the last value would silently drop the earlier one,
			// so reject it. The first pass saw every label, so each has a column.
			column := labels.index[LTSVLabelKey(key)]
			if namedAt[column] == lineNum {
				return Result{}, duplicateColumnError("%q in LTSV record", key)
			}
			namedAt[column] = lineNum
			named = append(named, namedValue{column: column, value: value})
		}
		if len(named) == 0 && len(unlabeled) == 0 {
			continue
		}
		rowNum++

		if len(unlabeled) > 0 {
			skip, err := refuseUnlabeled(opts.Unlabeled, unlabeled, rowNum)
			if err != nil {
				return Result{}, err
			}
			if skip {
				result.Total++
				result.Skipped++
				continue
			}
		}

		// A record naming one label under two thousand costs the file a few bytes
		// and the table two thousand cells, so the cells filled in are counted.
		if err := filled.spend(len(header)-len(named), rowNum); err != nil {
			return Result{}, err
		}
		record := make([]string, len(header))
		for _, n := range named {
			record[n.column] = n.value
		}
		result.Total++
		if err := rows.add(record); err != nil {
			return Result{}, err
		}
	}

	if err := rows.finish(); err != nil {
		return Result{}, err
	}
	result.Rows = rows.rows
	result.Types = rows.types()
	return result, nil
}

// refuseUnlabeled asks the caller what becomes of a record holding fields that
// name no label. A caller that named no answer gets the strict one, since a
// read with no policy of its own has nothing to weigh the alternative against.
func refuseUnlabeled(unlabeled Unlabeled, fields []string, rowNum int) (bool, error) {
	if unlabeled == nil {
		return false, invalidError(nil, "row %d holds a field that names no label: %s", rowNum, QuoteFields(fields))
	}
	return unlabeled(fields, rowNum)
}

// QuoteFields spells the fields of a record for a message, quoted so a field
// that is empty or only spaces is visible and shortened so a long line does not
// become the whole error. It is exported because the caller that decides what
// becomes of such a record words its own refusal, and one wording of the same
// list is better than two.
func QuoteFields(fields []string) string {
	const shown = 3
	quoted := make([]string, 0, shown)
	for _, field := range fields[:min(len(fields), shown)] {
		quoted = append(quoted, strconv.Quote(truncateLine(field, 40)))
	}
	if len(fields) > shown {
		return strings.Join(quoted, ", ") + fmt.Sprintf(" and %d more", len(fields)-shown)
	}
	return strings.Join(quoted, ", ")
}

// ltsvLine is the tab-separated pairs one line holds. Only the line terminator
// is removed. TrimSpace took the trailing spaces of the last field with it, so
// a value ending in a space lost it.
func ltsvLine(line string) string {
	return strings.TrimRight(line, "\r")
}

// ltsvPair splits one pair into its label and value, reporting whether it is a
// pair at all. The value is the bytes up to the next tab or newline. Trimming
// it lost whitespace the writer had written and CSV would have kept, so the
// same data read from two formats disagreed. The label is trimmed because a
// space around one is malformed either way.
func ltsvPair(pair string) (key, value string, ok bool) {
	label, rest, found := strings.Cut(pair, ":")
	if !found {
		return "", "", false
	}
	return strings.TrimSpace(label), rest, true
}
