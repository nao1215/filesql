package reader

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/xuri/excelize/v2"
)

// workbookArchive checks sizes before Excelize converts them to signed values
// (GHSA-fw94-4wwp-w8pw).
// It also rejects non-ZIP input before the encrypted OLE/CFB parser can allocate
// from untrusted directory entries. This API has no password option and cannot
// open encrypted workbooks.
func workbookArchive(data []byte) (*zip.Reader, error) {
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	var total uint64
	seen := make(map[string]bool, len(archive.File))
	// Match Excelize's default limit, but compare in unsigned space before
	// reading any XML or allowing a size to wrap through an int64 conversion.
	const unzipLimit = 1000 << 24
	for _, file := range archive.File {
		name := normalizePartName(file.Name)
		if seen[name] {
			return nil, fmt.Errorf("duplicate XLSX package part %q", name)
		}
		seen[name] = true
		if file.UncompressedSize64 > unzipLimit-total {
			return nil, errors.New("XLSX uncompressed size exceeds the supported range")
		}
		total += file.UncompressedSize64
	}
	for _, file := range archive.File {
		// Excelize reads styles from this fixed package path.
		if normalizePartName(file.Name) == "xl/styles.xml" {
			if err := checkXMLAttributes(file, checkStyleIndices); err != nil {
				return nil, err
			}
		}
	}
	return archive, nil
}

// checkSheetRowLimits runs before GetRows, whose look-ahead can otherwise set
// an unchecked row number and iterate once per missing row (GHSA-jw42-f3rr-4cc3).
func checkSheetRowLimits(data []byte, sheet string) (err error) {
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
	part, ok := sheetPart(archive, sheet)
	if !ok {
		return fmt.Errorf("cannot locate worksheet %q", sheet)
	}
	return checkXMLAttributes(part, checkRowNumber)
}

const worksheetRowElement = "row"

func checkRowNumber(element xml.StartElement) error {
	if element.Name.Local != worksheetRowElement {
		return nil
	}
	for _, attr := range element.Attr {
		if attr.Name.Local != "r" {
			continue
		}
		row, err := strconv.ParseUint(attr.Value, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid worksheet row %q: %w", attr.Value, err)
		}
		if row > excelize.TotalRows {
			return fmt.Errorf("worksheet row %d exceeds %d", row, excelize.TotalRows)
		}
	}
	return nil
}

// sheetWidth holds the rows of a sheet to the width of its header while they are
// read. A row arrives padded with an empty string for every column in front of
// its last cell, so forty bytes of XML naming the last column cost 256 KB, and a
// check made once every row was in memory came too late.
type sheetWidth struct {
	workbook *Workbook
	sheet    string
	header   int // the sheet's own number of the header row, 0 before one is found
	columns  int
	stored   bool // the cells the library did not draw are counted in columns
	// filled, when set, counts the empty cells the library puts in front of the
	// ones a row stores.
	filled *fillBudget
}

// admit refuses a row reaching past the header. The first row it is given is the
// header.
func (s *sheetWidth) admit(row, columns int) error {
	if s.header == 0 {
		s.header, s.columns = row, columns
		return ValidateColumnCount(columns)
	}
	if columns > s.columns && !s.stored {
		// The header can end in numbers whose format draws nothing. Finding
		// them is a pass over the sheet, so it waits for a row that needs it.
		styles, _, complete := numberFormatStyleIDs(s.workbook.file)
		values, ok := s.workbook.cellValues(s.sheet, styles)
		if !ok || !complete {
			s.columns, s.stored = MaxColumns, true
		} else if err := s.count(values); err != nil {
			return err
		}
	}
	if columns > s.columns {
		return parseError(nil, "row %d has %d cells where the header has %d", row, columns, s.columns)
	}
	return nil
}

// admitStored refuses a sheet with a stored value past the header, before
// placeCell pads a row to reach it.
func (s *sheetWidth) admitStored(values map[sheetCell]string) error {
	if err := s.count(values); err != nil {
		return err
	}
	var widest sheetCell
	for cell := range values {
		if cell.onASheet() && cell.col > s.columns && (widest.row == 0 || cell.row < widest.row ||
			(cell.row == widest.row && cell.col > widest.col)) {
			widest = cell
		}
	}
	if widest.row != 0 {
		return parseError(nil, "row %d has %d cells where the header has %d", widest.row, widest.col, s.columns)
	}
	return nil
}

// count widens the header by the values stored in it, and moves it up to a row
// that holds nothing else.
func (s *sheetWidth) count(values map[sheetCell]string) error {
	if s.stored {
		return nil
	}
	s.stored = true
	for cell := range values {
		if cell.onASheet() && (s.header == 0 || cell.row < s.header) {
			s.header, s.columns = cell.row, 0
		}
	}
	for cell := range values {
		if cell.onASheet() && cell.row == s.header {
			s.columns = max(s.columns, cell.col)
		}
	}
	return ValidateColumnCount(s.columns)
}

// rowsWithin is excelize's GetRows, stopping at the first row width refuses.
func rowsWithin(file *excelize.File, sheet string, width *sheetWidth) ([][]string, error) {
	sheetRows, err := file.Rows(sheet)
	if err != nil {
		return nil, err
	}
	var rows [][]string
	for number := 1; sheetRows.Next(); number++ {
		row, err := sheetRows.Columns()
		if err != nil {
			break // Close reports it
		}
		if len(row) == 0 {
			continue
		}
		if err := width.admit(number, len(row)); err != nil {
			return nil, errors.Join(err, sheetRows.Close())
		}
		// The library fills in the cells in front of the one a row stores, and
		// the row is kept from here on, so those are counted before it is.
		if width.filled != nil {
			if err := width.filled.spend(len(row)-heldCells(row), number); err != nil {
				return nil, errors.Join(err, sheetRows.Close())
			}
		}
		for len(rows) < number-1 {
			rows = append(rows, nil)
		}
		rows = append(rows, row)
	}
	return rows, sheetRows.Close()
}

// checkStyleIndices blocks negative indices before number-format lookup reaches
// GetStyle, which only bounds their upper end (GHSA-5h23-36rv-pm65).
func checkStyleIndices(element xml.StartElement) error {
	if element.Name.Local != "xf" {
		return nil
	}
	for _, attr := range element.Attr {
		switch attr.Name.Local {
		case "fillId", "borderId", "fontId":
			if _, err := strconv.ParseUint(attr.Value, 10, 32); err != nil {
				return fmt.Errorf("invalid style %s %q: %w", attr.Name.Local, attr.Value, err)
			}
		}
	}
	return nil
}

func checkXMLAttributes(part *zip.File, check func(xml.StartElement) error) (err error) {
	body, err := part.Open()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, body.Close()) }()
	decoder := xml.NewDecoder(body)
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if element, ok := token.(xml.StartElement); ok {
			if err := check(element); err != nil {
				return err
			}
		}
	}
}
