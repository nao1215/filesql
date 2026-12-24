package reader

import (
	"archive/zip"
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/xuri/excelize/v2"
)

// Workbook is an open Excel workbook.
//
// A workbook holds several sheets and a table holds one, so opening and reading
// are separate: a caller that maps every sheet onto its own table opens once and
// reads each sheet, and one that wants a single table reads the first sheet its
// policy admits.
type Workbook struct {
	file *excelize.File
	// data is the workbook as it arrived. It is what lets the date
	// normalization read the sheet's own XML instead of asking the library
	// about one cell at a time, which is the difference between 422 MB and
	// 1939 MB on an 18.5 MB workbook of 200,000 rows.
	data []byte
}

// OpenWorkbook reads a workbook from src.
//
// The bytes are buffered whole because the format is a zip archive that is read
// by random access, which a stream cannot provide.
func OpenWorkbook(src io.Reader) (*Workbook, error) {
	data, err := io.ReadAll(src)
	if err != nil {
		return nil, parseError(err, "failed to read XLSX data")
	}
	if len(data) == 0 {
		return nil, emptyError("empty XLSX file")
	}
	if _, err := workbookArchive(data); err != nil {
		return nil, parseError(err, "failed to open XLSX file")
	}
	file, err := excelize.OpenReader(bytes.NewReader(data))
	if err != nil {
		return nil, parseError(err, "failed to open XLSX file")
	}
	return &Workbook{file: file, data: data}, nil
}

// Rows returns the cells of one sheet as the library draws them.
//
// A panic inside the library is returned as a parse error. The library
// checks a cell's shared-string index against the table it holds in memory,
// but a table larger than its in-memory limit is spilled to a temporary file
// and looked up there with only the upper bound checked, so a cell pointing
// at string -1 was an index out of range (GO-2026-6452). The workbook is
// input anyone can hand over, and a malformed one is a file to refuse, not a
// reason for the program reading it to stop.
func (w *Workbook) Rows(name string) ([][]string, error) {
	return w.rows(name, nil)
}

// rows is Rows, stopping at the first row width refuses when there is one.
func (w *Workbook) rows(name string, width *sheetWidth) (rows [][]string, err error) {
	if err := checkSheetRowLimits(w.data, name); err != nil {
		return nil, parseError(err, "failed to read sheet %s", name)
	}
	defer func() {
		if r := recover(); r != nil {
			rows, err = nil, parseError(fmt.Errorf("%v", r), "failed to read sheet %s", name)
		}
	}()
	if width == nil {
		rows, err = w.file.GetRows(name)
	} else {
		rows, err = rowsWithin(w.file, name, width)
	}
	if refused := (*Error)(nil); errors.As(err, &refused) {
		return nil, err
	}
	if err != nil {
		return nil, parseError(err, "failed to read sheet %s", name)
	}
	if err := checkSharedStringRefs(w.data, name); err != nil {
		return nil, parseError(err, "failed to read sheet %s", name)
	}
	return rows, nil
}

// checkSharedStringRefs refuses a sheet holding a cell that points at a shared
// string the workbook does not have. The library's row reader cannot be asked:
// from a table in memory it drops the error and the cell loads as empty, and
// from a table spilled to a temporary file it answers the index itself, so the
// cell loads as a number nobody wrote. Either way a broken file would load as
// data.
//
// It reads the sheet's bytes the way rowsHoldingCellsFromXML does, and says
// nothing when the workbook's parts do not say where the sheet is.
func checkSharedStringRefs(data []byte, sheet string) error {
	if len(data) == 0 {
		return nil
	}
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil
	}
	part, ok := sheetPart(archive, sheet)
	if !ok {
		return nil
	}
	file, err := part.Open()
	if err != nil {
		return nil
	}
	defer file.Close()

	count := -1
	scan := newTagScanner(file)
	shared := false
	var ref []byte
	for {
		name, attrs, selfClosing, err := scan.next()
		if err != nil {
			// The end of the sheet, or a part the library has just read and
			// this read cannot: either way there is nothing more to say.
			return nil
		}
		switch string(name) {
		case "c":
			kind, _ := attrValue(attrs, "t")
			shared = string(kind) == "s" && !selfClosing
			if shared {
				r, _ := attrValue(attrs, "r")
				ref = append(ref[:0], r...)
			}
		case "v":
			if !shared || selfClosing {
				continue
			}
			shared = false
			// A value the stream ends inside is still checked: the library
			// reads what it got and says nothing about the rest.
			text, long, err := scan.text()
			// The library trims the value and reads it as a decimal integer,
			// so an empty one is no lookup at all and anything else it cannot
			// read would silently be string 0.
			value := bytes.TrimSpace(text)
			if len(value) == 0 && !long {
				if err != nil {
					return nil
				}
				continue
			}
			if count < 0 {
				count = sharedStringCount(archive)
			}
			if index, ok := sharedStringIndex(value); long || !ok || index >= count {
				cell := string(ref)
				if cell == "" {
					cell = "without a reference"
				}
				if long {
					value = append(value[:min(len(value), 32)], "..."...)
				}
				return fmt.Errorf("cell %s points at shared string %q, and the workbook holds %d", cell, value, count)
			}
			if err != nil {
				return nil
			}
		}
	}
}

// sharedStringIndex reads a shared-string index the way the library does, as a
// decimal integer with an optional sign, answering false for one that is
// negative or is not a number at all.
func sharedStringIndex(value []byte) (int, bool) {
	if len(value) > 0 && value[0] == '+' {
		value = value[1:]
	}
	if len(value) == 0 {
		return 0, false
	}
	value = bytes.TrimLeft(value, "0")
	if len(value) > 18 {
		return 0, false
	}
	n := 0
	for _, c := range value {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}

// sharedStringCount is the number of strings in the workbook's shared-string
// table, which the library always reads from the same part whatever the
// relationships say.
func sharedStringCount(archive *zip.Reader) int {
	for _, file := range archive.File {
		if !strings.EqualFold(normalizePartName(file.Name), "xl/sharedStrings.xml") {
			continue
		}
		body, err := file.Open()
		if err != nil {
			return 0
		}
		defer body.Close()
		count := 0
		scan := newTagScanner(body)
		for {
			name, _, _, err := scan.next()
			if err != nil {
				return count
			}
			if string(name) == "si" {
				count++
			}
		}
	}
	return 0
}

// tagScanner walks the start tags of an XML stream by bytes, for a question
// that an XML parser would answer at several times the cost of the read it
// checks. A comment is passed over whole, as scanRowWindow passes it.
type tagScanner struct {
	src   *bufio.Reader
	tag   []byte
	chars []byte
	atTag bool
}

// maxScannedTag bounds how much of a tag is kept. The tags asked about are a
// cell's and a value's, which are short; a longer one is read past, not kept.
const maxScannedTag = 4 << 10

func newTagScanner(src io.Reader) *tagScanner {
	return &tagScanner{src: bufio.NewReaderSize(src, 64<<10)}
}

// next answers the local name and the attributes of the next start tag, and
// whether it closes itself. It answers io.EOF at the end of the stream.
func (s *tagScanner) next() (name, attrs []byte, selfClosing bool, err error) {
	for {
		if !s.atTag {
			if err := s.skipPast('<'); err != nil {
				return nil, nil, false, err
			}
		}
		s.atTag = false
		s.tag = append(s.tag[:0], '<')
		if err := s.readTag(); err != nil {
			return nil, nil, false, err
		}
		body := bytes.TrimSuffix(s.tag, []byte(">"))
		if bytes.HasPrefix(body, []byte("<!--")) {
			if err := s.passComment(); err != nil {
				return nil, nil, false, err
			}
			continue
		}
		name, attrs := startTag(body)
		if name == nil {
			continue
		}
		return name, attrs, bytes.HasSuffix(body, []byte("/")), nil
	}
}

// skipPast reads up to and including the next occurrence of delim.
func (s *tagScanner) skipPast(delim byte) error {
	for {
		_, err := s.src.ReadSlice(delim)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
	}
}

// readTag appends the rest of a tag, through its '>', keeping at most
// maxScannedTag bytes of it.
func (s *tagScanner) readTag() error {
	for {
		chunk, err := s.src.ReadSlice('>')
		if room := maxScannedTag - len(s.tag); room > 0 {
			s.tag = append(s.tag, chunk[:min(room, len(chunk))]...)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
	}
}

// passComment reads past the end of a comment whose opening the scanner has
// just read. A comment may hold a '>' before its end, so the end is found by
// the two bytes in front of each '>' that follows.
func (s *tagScanner) passComment() error {
	const closing = "--"
	body := s.tag[len("<!--") : len(s.tag)-1]
	if bytes.HasSuffix(body, []byte(closing)) {
		return nil
	}
	tail := append([]byte(nil), body[max(0, len(body)-2):]...)
	for {
		chunk, err := s.src.ReadSlice('>')
		tail = append(tail, chunk...)
		if err == nil && bytes.HasSuffix(tail[:len(tail)-1], []byte(closing)) {
			return nil
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
		tail = append(tail[:0], tail[max(0, len(tail)-2):]...)
	}
}

// text reads the character data that follows the tag just read, up to the
// next tag or the end of the stream. Whitespace in front of it is dropped and a
// run of zeros kept as one, so no amount of either hides what follows, and at most
// maxScannedTag bytes after that are kept; long reports more than that, which
// is no index.
func (s *tagScanner) text() (chars []byte, long bool, err error) {
	buf := s.chars[:0]
	zeros := false
	defer func() { s.chars = buf }()
	for {
		chunk, err := s.src.ReadSlice('<')
		if err == nil {
			chunk = chunk[:len(chunk)-1]
			s.atTag = true
		}
		// A run of leading zeros is kept as one, which reads as the same
		// number and still lets what follows it, a sign or a space, make the
		// value no number at all.
		if len(buf) == 0 {
			chunk = bytes.TrimLeft(chunk, " \t\r\n")
		}
		if len(buf) == 0 || (zeros && len(buf) == 1) {
			if digits := bytes.TrimLeft(chunk, "0"); len(digits) < len(chunk) {
				if len(buf) == 0 {
					buf = append(buf, '0')
				}
				zeros, chunk = true, digits
			}
		}
		room := maxScannedTag - len(buf)
		if len(chunk) > room {
			long = long || len(bytes.TrimRight(chunk[room:], " \t\r\n")) > 0
			chunk = chunk[:room]
		}
		buf = append(buf, chunk...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return buf, long, err
		}
	}
}

// Close releases the workbook.
func (w *Workbook) Close() error {
	return w.file.Close()
}

// Select returns the sheets policy admits, in workbook order, and the names it
// left out.
func (w *Workbook) Select(policy ExcelSheetPolicy) (loaded, skipped []string, err error) {
	return SelectExcelSheets(w.file, policy)
}

// Source is the workbook as sheet selection sees it, for a caller that reports
// on the sheets rather than reading them.
func (w *Workbook) Source() ExcelSheetSource {
	return w.file
}

// File is the open workbook itself, for a save writing onto the file it is
// replacing.
func (w *Workbook) File() *excelize.File {
	return w.file
}

// NoExcelSheetsError explains a workbook that contributed nothing. It separates
// one with no sheets at all from one whose sheets were all left out by the
// policy, because the two need different things done about them: the first file
// is broken, the second is a setting the caller chose.
func NoExcelSheetsError(f ExcelSheetSource, policy ExcelSheetPolicy) error {
	if policy == ExcelSheetPolicyVisibleOnly && len(f.GetSheetList()) > 0 {
		return emptyError("no visible sheets found in XLSX file")
	}
	return emptyError("no sheets found in XLSX file")
}

// extendToHeldRows appends the rows a sheet holds past the last one the library
// returned. The library stops at the last row whose cells are not all empty, so
// a sheet ending in rows of empty cells comes back short by exactly those rows,
// which are records.
func extendToHeldRows(rows [][]string, holdsCells *rowSet) [][]string {
	for last := holdsCells.lastRow(); len(rows) < last; {
		rows = append(rows, nil)
	}
	return rows
}

// heldRows answers which rows of a sheet hold a cell, reading the sheet's own
// XML the first time it is asked. Most sheets are never asked: the question
// comes up only for a row the library returned empty and for a sheet whose
// declared extent reaches past what it returned, and a sheet of ordinary rows
// has neither.
type heldRows struct {
	workbook *Workbook
	sheet    string
	rows     *rowSet
	read     bool
}

// set is the rows the sheet holds a cell in, or nil when the workbook's bytes
// do not say. A nil set keeps the reading that came before, where a row of
// empty cells is passed over with the space under the sheet's data.
func (h *heldRows) set() *rowSet {
	if h.read {
		return h.rows
	}
	h.read = true
	if len(h.workbook.data) == 0 {
		return nil
	}
	if rows, ok := rowsHoldingCellsFromXML(h.workbook.data, h.sheet); ok {
		h.rows = rows
	}
	return h.rows
}

// has reports whether a sheet holds a cell in a row.
func (h *heldRows) has(row int) bool {
	return h.set().has(row)
}

// SheetLayout is where on a sheet the table this package reads from it sits:
// the sheet's own number for the row the header came from, and for the row each
// record came from, in the order the records are read.
//
// A save writing that table back needs it. The rows a table is made of are not
// the rows from the top of the sheet whenever the sheet holds a row with no cell
// in it, so a save that writes the header at row 1 and the records under it
// lands every cell on a row belonging to a different record.
type SheetLayout struct {
	// HeaderRow is zero for a sheet holding no table.
	HeaderRow  int
	RecordRows []int
}

// LayoutOf answers where on a sheet the table sits, given the rows the library
// returned for that sheet. It takes them rather than reading them because
// reading a sheet is the expensive part of a save, and the caller that asks
// this has read it already.
func (w *Workbook) LayoutOf(name string, rows [][]string) SheetLayout {
	holdsCells := &heldRows{workbook: w, sheet: name}
	rows = extendToHeldRows(rows, holdsCells.set())
	headerRow, recordRows := tableRows(rows, holdsCells)
	return SheetLayout{HeaderRow: headerRow, RecordRows: recordRows}
}

// tableRows picks the rows of a sheet the table on it is made of, answering the
// sheet's own number for the header and for each record.
//
// A row holding no cell at all is not a record, the way a blank line is not one
// in any other format read here. It is also what a sheet is made of between its
// last written row and a stray cell further down: those rows arrive by the
// million from a file of a few kilobytes, and padding each one to the header's
// width was the whole cost of loading such a workbook. A row whose cells are
// present and empty is a different thing and stays a record, the way a CSV line
// reading "," is one -- and the library cannot tell the two apart, because it
// drops a cell whose value is the empty string, so the sheet's own XML is what
// says which is which.
//
// The same rule decides where the header is: a sheet may begin with rows holding
// no cell at all, which name no column.
func tableRows(rows [][]string, holdsCells *heldRows) (headerRow int, recordRows []int) {
	// A row with no cell holding anything names no column, whether the sheet
	// stores those cells or not: a cleared or formatted top row leaves cells
	// that hold the empty string, and reading one as the header made a sheet
	// full of rows load as no table at all. The header is the first row that
	// holds something, which is what a blank line at the top of a text file
	// already means.
	at := 0
	for at < len(rows) && len(rows[at]) == 0 {
		at++
	}
	if at >= len(rows) {
		return 0, nil
	}
	headerRow = at + 1
	for i := at + 1; i < len(rows); i++ {
		if len(rows[i]) == 0 && !holdsCells.has(i+1) {
			continue
		}
		recordRows = append(recordRows, i+1)
	}
	return headerRow, recordRows
}

// ReadSheet reads one sheet of the workbook in chunks.
//
// A sheet holding nothing a table can be made from -- no rows, or no row that
// names any column -- is reported with Kind KindEmpty, so a caller loading every
// sheet can pass over it while one loading a single sheet can refuse.
func (w *Workbook) ReadSheet(name string, opts Options, emit Emit) (Result, error) {
	width := &sheetWidth{workbook: w, sheet: name}
	rows, err := w.rows(name, width)
	if err != nil {
		return Result{}, err
	}
	// A sheet draws a number the way its format says, and the drawing is not the
	// value: the numeric cells are rewritten into the numbers the file stores,
	// and the ones a date format draws into the ISO 8601 the datetime inference
	// recognizes. Without the second a column of dates is text in whatever shape
	// the sheet was formatted, and ORDER BY sorts it lexically.
	rows, err = w.normalizeCells(name, rows, width)
	if err != nil {
		return Result{}, err
	}

	if len(rows) == 0 {
		return Result{}, emptyError("empty XLSX sheet")
	}

	// The library stops at the last row whose cells are not all empty, so a
	// sheet ending in rows of empty cells arrives without them. They are records
	// and the sheet says so, which is what holdsCells reads out of it.
	holdsCells := &heldRows{workbook: w, sheet: name}
	rows = extendToHeldRows(rows, holdsCells.set())

	headerRow, recordRows := tableRows(rows, holdsCells)
	if headerRow == 0 || len(rows[headerRow-1]) == 0 {
		return Result{}, emptyError("no headers found in XLSX")
	}

	header := NameBlankColumns(rows[headerRow-1])
	if err := ValidateColumnNames(header); err != nil {
		return Result{}, err
	}

	result := Result{Header: header}
	records := newChunker(header, opts, emit)
	filled := newFillBudget(opts)
	for _, sheetRow := range recordRows {
		row := rows[sheetRow-1]
		// A workbook stores no cell for a trailing empty one, so a row ending in
		// blanks arrives short and means what the padding says. More cells than
		// the header has means the opposite -- there is data in a column the
		// header does not name -- and truncating it dropped that data with no
		// error and no count to say it had happened.
		if len(row) > len(header) {
			return Result{}, parseError(nil, "row %d has %d cells where the header has %d",
				sheetRow, len(row), len(header))
		}
		// A row of one cell under a header of two thousand costs the file a few
		// bytes and the table two thousand cells, so the cells filled in are
		// counted. The cells in front of the one a row stores are filled in
		// before the row gets here, so every empty cell counts, whichever side
		// of the stored one it is on.
		if err := filled.spend(len(header)-heldCells(row), sheetRow); err != nil {
			return Result{}, err
		}
		record := make([]string, len(header))
		copy(record, row)

		result.Total++
		if err := records.add(record); err != nil {
			return Result{}, err
		}
	}

	if err := records.finish(); err != nil {
		return Result{}, err
	}
	result.Rows = records.rows
	result.Types = records.types()
	return result, nil
}

// heldCells is how many cells of a row hold anything.
func heldCells(row []string) int {
	held := 0
	for _, cell := range row {
		if cell != "" {
			held++
		}
	}
	return held
}

// readXLSX reads the first sheet the policy admits, which is the one table a
// caller with no way to name a sheet can mean.
func readXLSX(src io.Reader, opts Options, emit Emit) (result Result, err error) {
	workbook, err := OpenWorkbook(src)
	if err != nil {
		return Result{}, err
	}
	defer func() {
		if closeErr := workbook.Close(); closeErr != nil && err == nil {
			err = parseError(closeErr, "failed to close XLSX")
		}
	}()

	sheets, _, err := workbook.Select(opts.ExcelSheetPolicy)
	if err != nil {
		return Result{}, err
	}
	if len(sheets) == 0 {
		return Result{}, NoExcelSheetsError(workbook.Source(), opts.ExcelSheetPolicy)
	}
	return workbook.ReadSheet(sheets[0], opts, emit)
}

// NormalizeCells rewrites the cells of a sheet whose drawing is not the value
// behind them, reading the sheet's own XML rather than asking the library cell
// by cell.
//
// A numeric cell becomes the number the file stores, since a number format says
// how a spreadsheet paints a number and not what the number is, and a cell a
// date format draws becomes ISO 8601, which is the form the datetime inference
// recognizes. A number drawn as a time of day or an elapsed duration keeps its
// drawing, and so does everything that does not store a number.
//
// The two ways of reaching a cell's style agree on all of that; they differ in
// what finding out costs. Asking the library makes it unmarshal the whole
// worksheet into its object model, which for an 18.5 MB workbook of 200,000
// rows is 1470 MB on top of the 267 MB the rows themselves cost. Reading the
// XML costs what the rewritten cells cost. The asking way is what this falls
// back to when the workbook arrived without its bytes or its parts do not say
// where the sheet is -- a sheet missing its dates would be worse than a slow
// one.
func (w *Workbook) NormalizeCells(sheet string, rows [][]string) [][]string {
	normalized, err := w.normalizeCells(sheet, rows, nil)
	if err != nil { // only a width refuses, and there is none
		return rows
	}
	return normalized
}

// normalizeCells is NormalizeCells, refusing a sheet with a cell outside width
// when there is one.
func (w *Workbook) normalizeCells(sheet string, rows [][]string, width *sheetWidth) ([][]string, error) {
	styles, formats, complete := numberFormatStyleIDs(w.file)
	// A workbook that formats nothing draws every number as the number it
	// stores, so there is nothing to rewrite unless a drawing carries the mark
	// of one that did not fit fifteen digits, or the mark of a boolean, which is
	// drawn as a word whatever the workbook formats.
	if complete && !formats && !anyDrawnShort(rows) && !anyDrawnBoolean(rows) {
		return rows, nil
	}
	if len(w.data) == 0 || !complete {
		return normalizeXLSXDates(w.file, sheet, normalizeXLSXNumbers(w.file, sheet, rows)), nil
	}

	values, ok := w.cellValues(sheet, styles)
	if !ok {
		return normalizeXLSXDates(w.file, sheet, normalizeXLSXNumbers(w.file, sheet, rows)), nil
	}
	if width != nil {
		if err := width.admitStored(values); err != nil {
			return nil, err
		}
	}
	for cell, text := range values {
		rows = placeCell(rows, cell, text)
	}
	return rows, nil
}

// cellValues is cellValuesFromXML for a sheet of this workbook.
func (w *Workbook) cellValues(sheet string, styles numberFormatStyles) (map[sheetCell]string, bool) {
	// A file written on a Mac before 2016 counts from 1904, and reading every
	// serial against 1900 would put every date in such a file four years and a
	// day early.
	date1904 := false
	if props, err := w.file.GetWorkbookProps(); err == nil && props.Date1904 != nil {
		date1904 = *props.Date1904
	}
	return cellValuesFromXML(w.data, sheet, styles, date1904)
}

// placeCell writes what a cell loads as into rows, at the row and column the
// sheet holds it in.
//
// A cell the library returned is overwritten where it is. One the library
// dropped is put back: it returns no cell for a number whose format draws
// nothing, which is how a spreadsheet hides a column while keeping its values,
// so a row ending in such cells arrives short of them and a row made of them
// arrives as no row at all. Before this, only the cells after a dropped one
// padded it back into the row, which is why a hidden number loaded in a middle
// column and vanished in the last. The reach is bounded by what a sheet can
// hold, so a damaged reference cannot ask for a row of its own digits.
func placeCell(rows [][]string, cell sheetCell, text string) [][]string {
	if !cell.onASheet() {
		return rows
	}
	r, c := cell.row-1, cell.col-1
	for len(rows) <= r {
		rows = append(rows, nil)
	}
	for len(rows[r]) <= c {
		rows[r] = append(rows[r], "")
	}
	rows[r][c] = text
	return rows
}
