package reader

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xuri/excelize/v2"
)

func TestOpenWorkbookRejectsWrappedZipSize(t *testing.T) {
	t.Parallel()
	var data bytes.Buffer
	archive := zip.NewWriter(&data)
	_, err := archive.CreateRaw(&zip.FileHeader{
		Name: "xl/worksheets/sheet1.xml", Method: zip.Store,
		UncompressedSize64: uint64(1) << 63,
	})
	require.NoError(t, err)
	require.NoError(t, archive.Close())
	require.NotPanics(t, func() {
		book, err := OpenWorkbook(bytes.NewReader(data.Bytes()))
		if book != nil {
			require.NoError(t, book.Close())
		}
		require.Error(t, err)
	})
}

func TestOpenWorkbookRejectsCompoundFileBeforeExcelize(t *testing.T) {
	t.Parallel()
	// An encrypted workbook is an OLE compound file, not a ZIP archive. Excelize
	// sends such input to its decryption path, which panics or allocates from
	// the file's own sizes (GO-2026-6684, GO-2026-6689). The ZIP check has to
	// refuse it first, so the error must be the archive reader's.
	data := make([]byte, 0, 8+4096)
	data = append(data, 0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1)
	data = append(data, bytes.Repeat([]byte{0xFF}, 4096)...)
	require.NotPanics(t, func() {
		book, err := OpenWorkbook(bytes.NewReader(data))
		if book != nil {
			require.NoError(t, book.Close())
		}
		require.ErrorIs(t, err, zip.ErrFormat)
	})
}

func TestWorkbookRejectsOversizedRowAfterValidRow(t *testing.T) {
	t.Parallel()
	for name, replacement := range map[string]string{
		"plain":    `r="1048577"`,
		"entity":   `r="&#49;048577"`,
		"long tag": `extra="` + strings.Repeat("x", 5000) + `" r="1048577"`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := workbookOf(t, [][]string{{"header"}, {"value"}})
			data = rewritePart(t, data, "xl/worksheets/sheet2.xml", func(s string) string {
				return strings.ReplaceAll(s, `r="2"`, replacement)
			})
			book, err := OpenWorkbook(bytes.NewReader(data))
			require.NoError(t, err)
			defer func() { require.NoError(t, book.Close()) }()
			_, err = book.Rows("people")
			require.Error(t, err)
		})
	}
}

func TestReadXLSXRejectsNegativeStyleIndices(t *testing.T) {
	t.Parallel()
	for _, attr := range []string{"fillId", "borderId", "fontId"} {
		t.Run(attr, func(t *testing.T) {
			t.Parallel()
			data := workbookOf(t, [][]string{{"header"}, {"value"}})
			data = rewritePart(t, data, "xl/styles.xml", func(s string) string {
				return strings.ReplaceAll(s, attr+`="0"`, attr+`="-1"`)
			})
			require.NotPanics(t, func() {
				_, _, err := readSheet(t, data)
				require.Error(t, err)
			})
		})
	}
}

func renameArchiveParts(t *testing.T, data []byte, rename func(string) string) []byte {
	t.Helper()
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	var result bytes.Buffer
	out := zip.NewWriter(&result)
	for _, part := range archive.File {
		body, err := part.Open()
		require.NoError(t, err)
		content, err := io.ReadAll(body)
		require.NoError(t, err)
		require.NoError(t, body.Close())
		writer, err := out.Create(rename(part.Name))
		require.NoError(t, err)
		_, err = writer.Write(content)
		require.NoError(t, err)
	}
	require.NoError(t, out.Close())
	return result.Bytes()
}

func TestWorkbookBackslashParts(t *testing.T) {
	t.Parallel()
	data := workbookOf(t, [][]string{{"header"}, {"value"}})
	data = renameArchiveParts(t, data, func(name string) string { return strings.ReplaceAll(name, "/", "\\") })
	_, _, err := readSheet(t, data)
	require.NoError(t, err)
}

func TestWorkbookRejectsBackslashNegativeStyles(t *testing.T) {
	t.Parallel()
	data := workbookOf(t, [][]string{{"header"}, {"value"}})
	data = rewritePart(t, data, "xl/styles.xml", func(s string) string { return strings.ReplaceAll(s, `fillId="0"`, `fillId="-1"`) })
	data = renameArchiveParts(t, data, func(name string) string {
		if name == "xl/styles.xml" {
			return "xl\\styles.xml"
		}
		return name
	})
	require.NotPanics(t, func() {
		_, _, err := readSheet(t, data)
		require.Error(t, err)
	})
}

func TestWorkbookRejectsDuplicateWorksheet(t *testing.T) {
	t.Parallel()
	data := workbookOf(t, [][]string{{"header"}, {"value"}})
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	var result bytes.Buffer
	out := zip.NewWriter(&result)
	for _, part := range archive.File {
		require.NoError(t, out.Copy(part))
	}
	writer, err := out.Create("xl/worksheets/sheet2.xml")
	require.NoError(t, err)
	_, err = io.WriteString(writer, `<worksheet><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>header</t></is></c></row><row r="1048577"/></sheetData></worksheet>`)
	require.NoError(t, err)
	require.NoError(t, out.Close())
	book, err := OpenWorkbook(bytes.NewReader(result.Bytes()))
	if book != nil {
		require.NoError(t, book.Close())
	}
	require.Error(t, err)
}

func TestWorksheetBackslashRelationship(t *testing.T) {
	t.Parallel()
	data := workbookOf(t, [][]string{{"header"}, {"value"}})
	data = rewritePart(t, data, "xl/_rels/workbook.xml.rels", func(s string) string {
		return strings.ReplaceAll(s, "worksheets/", "worksheets\\")
	})
	_, _, err := readSheet(t, data)
	require.NoError(t, err)
}

// A row is padded with an empty string for every column in front of its last
// cell, so a sheet with one cell per row in the last column cost 470 KB a row
// before it was refused. It has to be refused at the first such row.
func TestReadSheetStopsAtTheFirstRowWiderThanTheHeader(t *testing.T) {
	const rows = 2000
	sheet := func(t *testing.T, column string, hidden bool) []byte {
		t.Helper()
		book := excelize.NewFile()
		defer func() { require.NoError(t, book.Close()) }()
		require.NoError(t, book.SetCellValue("Sheet1", "A1", "a"))
		require.NoError(t, book.SetCellValue("Sheet1", "B1", "b"))
		style := 0
		if hidden {
			draw := ";;;"
			var err error
			style, err = book.NewStyle(&excelize.Style{CustomNumFmt: &draw})
			require.NoError(t, err)
		}
		// Column B is written here and moved in the XML: the library would
		// write every cell in front of a far one.
		for r := 2; r <= rows+1; r++ {
			cell := fmt.Sprintf("B%d", r)
			require.NoError(t, book.SetCellValue("Sheet1", cell, r))
			require.NoError(t, book.SetCellStyle("Sheet1", cell, cell, style))
		}
		buf, err := book.WriteToBuffer()
		require.NoError(t, err)
		return rewritePart(t, buf.Bytes(), "xl/worksheets/sheet1.xml", func(s string) string {
			return regexp.MustCompile(`r="B(\d\d+|[2-9])"`).ReplaceAllString(s, `r="`+column+`$1"`)
		})
	}

	for name, hidden := range map[string]bool{"drawn": false, "hidden by its format": true} {
		t.Run(name, func(t *testing.T) {
			_, records, err := readSheet(t, sheet(t, "B", hidden))
			require.NoError(t, err)
			require.Len(t, records, rows)

			data := sheet(t, "XFD", hidden)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, _, err = readSheet(t, data)
			runtime.ReadMemStats(&after)

			require.ErrorIs(t, err, ErrParsing)
			require.ErrorContains(t, err, "row 2 has 16384 cells where the header has 2")
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(100<<20),
				"the rows after the first wide one were padded as well")
		})
	}
}

// A header can end in numbers whose format draws nothing. They are columns, so
// a row that fills them is not too wide.
func TestReadSheetCountsHiddenHeaderCells(t *testing.T) {
	t.Parallel()
	data := hiddenWorkbook(t, []string{"a"}, [][]any{{1}}, 1)
	book, err := excelize.OpenReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer func() { require.NoError(t, book.Close()) }()
	name := book.GetSheetList()[0]
	draw := ";;;"
	style, err := book.NewStyle(&excelize.Style{CustomNumFmt: &draw})
	require.NoError(t, err)
	require.NoError(t, book.SetCellValue(name, "B1", 2026))
	require.NoError(t, book.SetCellStyle(name, "B1", "B1", style))
	require.NoError(t, book.SetCellValue(name, "B2", "x"))
	buf, err := book.WriteToBuffer()
	require.NoError(t, err)

	result, records, err := readSheet(t, buf.Bytes())
	require.NoError(t, err)
	require.Equal(t, []string{"a", "2026"}, result.Header)
	require.Equal(t, [][]string{{"1", "x"}}, records)
}

func TestSheetCellOnASheet(t *testing.T) {
	t.Parallel()
	for cell, want := range map[sheetCell]bool{
		{1, 1}: true,
		{excelize.TotalRows, excelize.MaxColumns}: true,
		{0, 1}:                       false,
		{1, 0}:                       false,
		{excelize.TotalRows + 1, 1}:  false,
		{1, excelize.MaxColumns + 1}: false,
	} {
		require.Equal(t, want, cell.onASheet(), "%+v", cell)
	}
}

// There is no workbook here, so a pass over the stored cells would panic.
func TestSheetWidthAdmitReadsStoredCellsOnlyForAWiderRow(t *testing.T) {
	t.Parallel()
	width := &sheetWidth{header: 1, columns: 2}
	require.NoError(t, width.admit(2, 1))
	require.NoError(t, width.admit(3, 2))

	width.stored = true
	require.ErrorContains(t, width.admit(4, 3), "row 4 has 3 cells where the header has 2")
}

func TestSheetWidthAdmitStoredNamesTheFirstRowTooWide(t *testing.T) {
	t.Parallel()
	// The order of a map varies, and the answer must not.
	for range 100 {
		width := &sheetWidth{header: 1, columns: 2}
		err := width.admitStored(map[sheetCell]string{{5, 9}: "", {4, 3}: "", {4, 5}: "", {4, 4}: "", {3, 2}: ""})
		require.ErrorContains(t, err, "row 4 has 5 cells where the header has 2")
	}
}

func TestSheetWidthCount(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		width           sheetWidth
		cells           map[sheetCell]string
		header, columns int
	}{
		"no header yet":           {sheetWidth{}, map[sheetCell]string{{2, 3}: ""}, 2, 3},
		"a cell above the header": {sheetWidth{header: 3, columns: 4}, map[sheetCell]string{{2, 1}: ""}, 2, 1},
		"a cell in the header":    {sheetWidth{header: 3, columns: 4}, map[sheetCell]string{{3, 1}: ""}, 3, 4},
		"a cell past the header":  {sheetWidth{header: 3, columns: 4}, map[sheetCell]string{{3, 6}: ""}, 3, 6},
	} {
		require.NoError(t, tt.width.count(tt.cells), name)
		require.Equal(t, []int{tt.header, tt.columns}, []int{tt.width.header, tt.width.columns}, name)
	}
}
