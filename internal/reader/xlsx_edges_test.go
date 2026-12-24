package reader

import (
	"bytes"
	"encoding/xml"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xuri/excelize/v2"
)

// TestXLSXHelpersOnTheirEdges pins the small readers a workbook goes through at
// the edges of what they accept: the letters at either end of a range, the
// digits at either end of '0'..'9', the longest index, and the serials either
// side of the days the 1900 system does not convert.
func TestXLSXHelpersOnTheirEdges(t *testing.T) {
	t.Parallel()

	t.Run("lowerASCII", func(t *testing.T) {
		t.Parallel()

		for in, want := range map[byte]byte{'A': 'a', 'Z': 'z', 'm': 'm', '@': '@', '[': '['} {
			assert.Equal(t, want, lowerASCII(in), "lowerASCII(%q)", in)
		}
	})

	t.Run("isElapsedUnit", func(t *testing.T) {
		t.Parallel()

		for in, want := range map[string]bool{
			"h": true, "HH": true, "mm": true, "sss": true,
			"": false, "hm": false, "Magenta": false, "d": false,
		} {
			assert.Equal(t, want, isElapsedUnit([]byte(in)), "isElapsedUnit(%q)", in)
		}
	})

	t.Run("serialIn1900System", func(t *testing.T) {
		t.Parallel()

		for in, want := range map[float64]bool{
			0.99: false, 1: true, 59.99: true, 60: false, 60.5: false, 61: true,
		} {
			_, got := serialIn1900System(in)
			assert.Equal(t, want, got, "serialIn1900System(%v)", in)
		}
	})

	t.Run("isExponent", func(t *testing.T) {
		t.Parallel()

		for in, want := range map[string]bool{
			"0": true, "9": true, "+5": true, "-12": true,
			"": false, "+": false, "/": false, ":": false, "5a": false,
		} {
			assert.Equal(t, want, isExponent(in), "isExponent(%q)", in)
		}
	})

	t.Run("drawnShort", func(t *testing.T) {
		t.Parallel()

		for in, want := range map[string]bool{
			"1.5E+10": true, "E+10": false,
			strings.Repeat("1", 14): false, strings.Repeat("1", 15): true,
		} {
			assert.Equal(t, want, drawnShort(in), "drawnShort(%q)", in)
		}
	})

	t.Run("sharedStringIndex", func(t *testing.T) {
		t.Parallel()

		type indexCase struct {
			in   string
			want int
			ok   bool
		}
		tests := []indexCase{
			{"", 0, false},
			{"+", 0, false},
			{"+12", 12, true},
			{"007", 7, true},
			{strings.Repeat("9", 19), 0, false},
			{"-1", 0, false},
			{"1a", 0, false},
		}
		// Eighteen digits are the most the index reads, and they fit only a
		// 64-bit int.
		if strconv.IntSize == 64 {
			var eighteenNines int64 = 999999999999999999
			tests = append(tests, indexCase{strings.Repeat("9", 18), int(eighteenNines), true})
		}
		for _, tt := range tests {
			got, ok := sharedStringIndex([]byte(tt.in))
			assert.Equal(t, tt.ok, ok, "sharedStringIndex(%q)", tt.in)
			assert.Equal(t, tt.want, got, "sharedStringIndex(%q)", tt.in)
		}
	})

	t.Run("checkRowNumber", func(t *testing.T) {
		t.Parallel()

		row := func(attrs ...xml.Attr) xml.StartElement {
			return xml.StartElement{Name: xml.Name{Local: "row"}, Attr: attrs}
		}
		last := strconv.Itoa(excelize.TotalRows)
		past := strconv.Itoa(excelize.TotalRows + 1)

		require.NoError(t, checkRowNumber(row(xml.Attr{Name: xml.Name{Local: "r"}, Value: last})))
		err := checkRowNumber(row(
			xml.Attr{Name: xml.Name{Local: "spans"}, Value: "1:2"},
			xml.Attr{Name: xml.Name{Local: "r"}, Value: past},
		))
		require.ErrorContains(t, err, "exceeds")
		require.NoError(t, checkRowNumber(xml.StartElement{Name: xml.Name{Local: "c"},
			Attr: []xml.Attr{{Name: xml.Name{Local: "r"}, Value: past}}}))
	})
}

// TestSheetRowsOnTheirEdges pins where a sheet's header and records are taken
// from when its rows are empty, how far a sheet's held rows extend it, and the
// last column a cell can be placed in.
func TestSheetRowsOnTheirEdges(t *testing.T) {
	t.Parallel()

	noXML := &heldRows{workbook: &Workbook{}}

	header, records := tableRows([][]string{nil, {"h"}, nil, {"x"}}, noXML)
	assert.Equal(t, 2, header)
	assert.Equal(t, []int{4}, records)

	header, records = tableRows([][]string{nil, nil}, noXML)
	assert.Equal(t, 0, header)
	assert.Nil(t, records)

	held := &rowSet{}
	held.add(0)
	held.add(3)
	assert.Equal(t, 3, held.lastRow())
	assert.True(t, held.has(3))
	assert.False(t, held.has(65))
	assert.False(t, held.has(0))
	assert.Len(t, extendToHeldRows([][]string{{"h"}}, held), 3)
	assert.Len(t, extendToHeldRows([][]string{{"h"}, {"a"}, {"b"}}, held), 3)

	rows := placeCell(nil, sheetCell{row: 1, col: excelize.MaxColumns}, "x")
	require.Len(t, rows, 1)
	assert.Len(t, rows[0], excelize.MaxColumns)
	assert.Equal(t, "x", rows[0][excelize.MaxColumns-1])
	assert.Empty(t, placeCell(nil, sheetCell{row: 1, col: excelize.MaxColumns + 1}, "x"))
}

// TestReadXLSXCountsItsRecords pins the total a sheet read reports.
func TestReadXLSXCountsItsRecords(t *testing.T) {
	t.Parallel()

	result, records, err := readSheet(t, workbookOf(t, [][]string{{"a"}, {"1"}, {"2"}}))
	require.NoError(t, err)
	assert.Len(t, records, 2)
	assert.Equal(t, 2, result.Total)
	assert.Equal(t, 2, result.Rows)
}

// TestReadXLSXCountsTheCellsItFillsIn pins that the cells filled in for rows
// shorter than the header are held to the limit. A row of one cell under a wide
// header costs the file a few bytes and the table the header's width, so a
// small workbook could ask for any number of cells.
func TestReadXLSXCountsTheCellsItFillsIn(t *testing.T) {
	t.Parallel()

	// Three rows of one cell under four columns leave nine cells to fill in.
	data := workbookOf(t, [][]string{{"a", "b", "c", "d"}, {"1"}, {"2"}, {"3"}})
	read := func(limit int64) ([][]string, error) {
		var records [][]string
		_, err := Read(bytes.NewReader(data), FormatXLSX, Options{MaxExpanded: limit}, func(chunk *Chunk) error {
			records = append(records, chunk.Records...)
			return nil
		})
		return records, err
	}

	records, err := read(9)
	require.NoError(t, err)
	assert.Equal(t, [][]string{{"1", "", "", ""}, {"2", "", "", ""}, {"3", "", "", ""}}, records)

	_, err = read(8)
	require.ErrorIs(t, err, ErrTooLarge)
	require.ErrorIs(t, err, ErrParsing)
	assert.Contains(t, err.Error(), "row 4 brings the empty cells filled in for short records past the limit of 8")

	_, err = read(0)
	require.NoError(t, err, "no limit named reads the default")

	// A row storing only its last cell arrives at the header's width, with the
	// cells in front of it already filled in. Those count the same.
	data = workbookOf(t, [][]string{{"a", "b", "c", "d"}, {"", "", "", "1"}, {"", "", "", "2"}, {"", "", "", "3"}})
	records, err = read(9)
	require.NoError(t, err)
	assert.Equal(t, [][]string{{"", "", "", "1"}, {"", "", "", "2"}, {"", "", "", "3"}}, records)
	_, err = read(8)
	require.ErrorIs(t, err, ErrTooLarge)
}
