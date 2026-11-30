package ach

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/moov-io/ach"
	"github.com/nao1215/filesql/internal/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loadEdgeFixture parses a file from testdata into a TableSet.
func loadEdgeFixture(t *testing.T, name string) *TableSet {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name)) //nolint:gosec // A fixture of this package
	require.NoError(t, err)
	ts, err := ParseReader(bytes.NewReader(raw))
	require.NoError(t, err)
	return ts
}

// TestCoordinatesOnePastTheEnd pins that a row naming the batch or entry just
// past the last one the file has is refused as out of range, in every table
// that names one. The coordinate equal to the count is the first that is not a
// record; the tests beside these only try -1.
func TestCoordinatesOnePastTheEnd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		fixture string
		table   func(ts *TableSet) *parser.TableData
		column  string
		value   func(file *ach.File) int
		want    string
	}{
		{
			name: "batches", fixture: "ppd-debit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.batches }, column: "batch_index",
			value: func(f *ach.File) int { return len(f.Batches) }, want: "batch_index 1 out of range",
		},
		{
			name: "entries batch", fixture: "ppd-debit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.entries }, column: "batch_index",
			value: func(f *ach.File) int { return len(f.Batches) }, want: "batch_index 1 out of range",
		},
		{
			name: "entries entry", fixture: "ppd-debit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.entries }, column: "entry_index",
			value: func(f *ach.File) int { return len(f.Batches[0].GetEntries()) }, want: "entry_index 1 out of range for batch 0",
		},
		{
			name: "addenda batch", fixture: "cor-example.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.addenda }, column: "batch_index",
			value: func(f *ach.File) int { return len(f.Batches) }, want: "out of range",
		},
		{
			name: "addenda entry", fixture: "cor-example.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.addenda }, column: "entry_index",
			value: func(f *ach.File) int { return len(f.Batches[0].GetEntries()) }, want: "out of range for batch 0",
		},
		{
			name: "iat batches", fixture: "iat-credit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.iatBatches }, column: "batch_index",
			value: func(f *ach.File) int { return len(f.IATBatches) }, want: "out of range",
		},
		{
			name: "iat entries batch", fixture: "iat-credit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.iatEntries }, column: "batch_index",
			value: func(f *ach.File) int { return len(f.IATBatches) }, want: "out of range",
		},
		{
			name: "iat entries entry", fixture: "iat-credit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.iatEntries }, column: "entry_index",
			value: func(f *ach.File) int { return len(f.IATBatches[0].Entries) }, want: "out of range for batch 0",
		},
		{
			name: "iat addenda batch", fixture: "iat-credit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.iatAddenda }, column: "batch_index",
			value: func(f *ach.File) int { return len(f.IATBatches) }, want: "out of range",
		},
		{
			name: "iat addenda entry", fixture: "iat-credit.ach",
			table: func(ts *TableSet) *parser.TableData { return ts.iatAddenda }, column: "entry_index",
			value: func(f *ach.File) int { return len(f.IATBatches[0].Entries) }, want: "out of range for batch 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ts := loadEdgeFixture(t, tt.fixture)
			td := tt.table(ts)
			require.NotEmpty(t, td.Records)
			// The first row of the first batch, so that the entry count read
			// from batch 0 is the one the row is checked against.
			batchCol := findHeaderIndex(t, td.Headers, "batch_index")
			require.Equal(t, "0", td.Records[0][batchCol])
			td.Records[0][findHeaderIndex(t, td.Headers, tt.column)] = strconv.Itoa(tt.value(ts.originalFile))

			_, err := ts.toFile()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

// TestAnAddedAddendaRowIsRefused pins that a row appended after the rows a
// table was read with is refused even when its coordinate names no other row:
// an addenda index is not checked against the entry, so only the row count
// tells the new row apart.
func TestAnAddedAddendaRowIsRefused(t *testing.T) {
	t.Parallel()

	ts := loadEdgeFixture(t, "cor-example.ach")
	require.NotEmpty(t, ts.addenda.Records)
	added := append([]string(nil), ts.addenda.Records[0]...)
	added[findHeaderIndex(t, ts.addenda.Headers, "addenda_index")] = "99"
	ts.addenda.Records = append(ts.addenda.Records, added)

	_, err := ts.toFile()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rows cannot be added by a write")
}

// TestAHandBuiltRowPastTheLastAddendaIsSkipped pins what a TableSet with no
// parsed coordinates to compare against does with a row whose addenda index is
// one past the last Addenda05, Addenda17 or Addenda18 of its entry: the row
// names no record, so nothing is written from it and the write goes on.
func TestAHandBuiltRowPastTheLastAddendaIsSkipped(t *testing.T) {
	t.Parallel()

	t.Run("addenda05", func(t *testing.T) {
		t.Parallel()

		file := createTestACHFile(t)
		entry := file.Batches[0].GetEntries()[0]
		entry.Addenda05 = nil
		entry.AddAddenda05(ach.NewAddenda05())
		ts := fromFile(file)
		ts.parsedCoords = nil
		row := append([]string(nil), ts.addenda.Records[0]...)
		require.Equal(t, "05", row[findHeaderIndex(t, ts.addenda.Headers, "addenda_type")])
		row[findHeaderIndex(t, ts.addenda.Headers, "addenda_index")] = strconv.Itoa(len(entry.Addenda05))
		ts.addenda.Records = [][]string{row}
		entry.Addenda05[0].PaymentRelatedInformation = "existing"

		require.NoError(t, ts.applyAddendaModifications(file))
		assert.Equal(t, "existing", entry.Addenda05[0].PaymentRelatedInformation)
	})

	for _, addendaType := range []string{"17", "18"} {
		t.Run("iat addenda"+addendaType, func(t *testing.T) {
			t.Parallel()

			ts := loadEdgeFixture(t, "iat-credit.ach")
			file := ts.originalFile
			entry := file.IATBatches[0].Entries[0]
			ts.parsedCoords = nil
			row := append([]string(nil), ts.iatAddenda.Records[0]...)
			row[findHeaderIndex(t, ts.iatAddenda.Headers, "batch_index")] = "0"
			row[findHeaderIndex(t, ts.iatAddenda.Headers, "entry_index")] = "0"
			row[findHeaderIndex(t, ts.iatAddenda.Headers, "addenda_type")] = addendaType
			past := iatAddendaBefore17(entry) + len(entry.Addenda17)
			if addendaType == "18" {
				past += len(entry.Addenda18)
			}
			row[findHeaderIndex(t, ts.iatAddenda.Headers, "addenda_index")] = strconv.Itoa(past)
			ts.iatAddenda.Records = [][]string{row}
			before17 := make([]string, 0, len(entry.Addenda17))
			for _, a := range entry.Addenda17 {
				before17 = append(before17, a.PaymentRelatedInformation)
			}
			before18 := make([]string, 0, len(entry.Addenda18))
			for _, a := range entry.Addenda18 {
				before18 = append(before18, a.ForeignCorrespondentBankName)
			}

			require.NoError(t, ts.applyIATAddendaModifications(file))
			after17 := make([]string, 0, len(entry.Addenda17))
			for _, a := range entry.Addenda17 {
				after17 = append(after17, a.PaymentRelatedInformation)
			}
			after18 := make([]string, 0, len(entry.Addenda18))
			for _, a := range entry.Addenda18 {
				after18 = append(after18, a.ForeignCorrespondentBankName)
			}
			assert.Equal(t, before17, after17)
			assert.Equal(t, before18, after18)
		})
	}
}

// TestAddendaIndexCountsEveryAddendaOfTheEntry pins that the addenda_index of
// an entry's rows runs 0, 1, 2, ... across every kind of addenda it carries,
// in the order they are listed, so each row names its own position.
func TestAddendaIndexCountsEveryAddendaOfTheEntry(t *testing.T) {
	t.Parallel()

	file := createTestACHFile(t)
	entry := file.Batches[0].GetEntries()[0]
	entry.Addenda02 = nil
	entry.Addenda05 = nil
	entry.AddAddenda05(ach.NewAddenda05())
	entry.AddAddenda05(ach.NewAddenda05())
	entry.Addenda98 = ach.NewAddenda98()
	entry.Addenda99 = ach.NewAddenda99()
	entry.Addenda98Refused = ach.NewAddenda98Refused()
	entry.Addenda99Dishonored = ach.NewAddenda99Dishonored()
	entry.Addenda99Contested = ach.NewAddenda99Contested()

	td := convertAddenda(file)
	batchCol := findHeaderIndex(t, td.Headers, "batch_index")
	entryCol := findHeaderIndex(t, td.Headers, "entry_index")
	indexCol := findHeaderIndex(t, td.Headers, "addenda_index")
	typeCol := findHeaderIndex(t, td.Headers, "addenda_type")

	var indexes, types []string
	for _, record := range td.Records {
		if record[batchCol] == "0" && record[entryCol] == "0" {
			indexes = append(indexes, record[indexCol])
			types = append(types, record[typeCol])
		}
	}
	assert.Equal(t, []string{"05", "05", "98", "99", "98_refused", "99_dishonored", "99_contested"}, types)
	assert.Equal(t, []string{"0", "1", "2", "3", "4", "5", "6"}, indexes)
}

// TestAFileWithoutIATBatchesHasNoIATTables pins that the IAT tables exist only
// for a file that has IAT batches.
func TestAFileWithoutIATBatchesHasNoIATTables(t *testing.T) {
	t.Parallel()

	ts := fromFile(createTestACHFile(t))
	require.Empty(t, ts.originalFile.IATBatches)
	assert.Nil(t, ts.GetIATBatchesTable())
	assert.Nil(t, ts.GetIATEntriesTable())
	assert.Nil(t, ts.GetIATAddendaTable())
}

// TestCoordinateKeysReadAShortRecordAsEmpty pins that a record shorter than
// the header is read with its missing coordinate as empty.
func TestCoordinateKeysReadAShortRecordAsEmpty(t *testing.T) {
	t.Parallel()

	td := &parser.TableData{
		Headers: []string{"batch_index", "entry_index"},
		Records: [][]string{{"0"}},
	}
	keys := coordinateKeys(td, "batch_index", "entry_index")
	require.Len(t, keys, 1)
	assert.Equal(t, coordinateKey([]string{"batch_index", "entry_index"}, []string{"0", ""}), keys[0])
}
