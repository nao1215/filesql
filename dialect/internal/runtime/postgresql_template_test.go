package runtime

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/nao1215/filesql/dialect/internal/dialects"
)

// TestToCharDateTemplate pins TO_CHAR's date/time template against PostgreSQL
// 17.10, one pattern at a time. Every want was read from that engine rather
// than derived.
//
// The template used to be translated into a Go layout string and handed to
// time.Format, which could not express any of this: a Go layout has one
// spelling per field, so MONTH, Month and month were one answer instead of
// three and a name could not be padded to a fixed width, and a pattern with no
// Go equivalent was copied out as literal text -- which is how DDD came to
// answer "05D" and IYYY "I24Y". The prefix collisions below are that class of
// mistake, and the three case spellings of each name pattern are the other.
func TestToCharDateTemplate(t *testing.T) {
	t.Parallel()

	tm := time.Date(2024, 3, 5, 13, 4, 5, 123456789, time.UTC)
	for _, tt := range []struct {
		format string
		want   string
	}{
		{"YYYY-MM-DD", "2024-03-05"},
		{"YYYY", "2024"},
		{"YYY", "024"},
		{"YY", "24"},
		{"Y", "4"},
		{"Y,YYY", "2,024"},
		{"IYYY", "2024"},
		{"IYY", "024"},
		{"IY", "24"},
		{"I", "4"},

		// Each name pattern in its three case spellings.
		{"MONTH", "MARCH    "},
		{"Month", "March    "},
		{"month", "march    "},
		{"MON", "MAR"},
		{"Mon", "Mar"},
		{"mon", "mar"},
		{"DAY", "TUESDAY  "},
		{"Day", "Tuesday  "},
		{"day", "tuesday  "},
		{"DY", "TUE"},
		{"Dy", "Tue"},
		{"dy", "tue"},
		{"RM", "III "},
		{"rm", "iii "},

		// FM suppresses the padding of a name, and it binds to the one pattern
		// that follows it rather than to the whole template.
		{"FMDay", "Tuesday"},
		{"FMMonth", "March"},
		{"FMDD", "5"},
		{"FMMM", "3"},
		{"FMDDD", "65"},
		{"FMDay, DD FMMonth YYYY", "Tuesday, 05 March 2024"},
		{"DD FMDD", "05 5"},
		{"FMDD DD", "5 05"},

		// The prefix collisions: each of these shares its first characters with
		// a shorter pattern, and the shorter one used to win.
		{"DDD", "065"},
		{"DD", "05"},
		{"D", "3"},
		{"IDDD", "065"},
		{"ID", "2"},
		{"HH24", "13"},
		{"HH12", "01"},
		{"HH", "01"},
		{"SSSS", "47045"},
		{"SS", "05"},
		{"MI", "04"},
		{"MS", "123"},
		{"US", "123456"},

		{"W", "1"},
		{"WW", "10"},
		{"IW", "10"},
		{"Q", "1"},
		{"CC", "21"},
		{"J", "2460375"},
		{"AM", "PM"},
		{"am", "pm"},
		{"A.M.", "P.M."},
		{"BC", "AD"},
		{"DDTH", "05TH"},
		{"DDth", "05th"},

		// Double-quoted text is literal, including a letter that would
		// otherwise be read as a pattern.
		{`"Year:" YYYY`, "Year: 2024"},
		{`"a"YYYY"b"`, "a2024b"},
		{`"DD"DD`, "DD05"},
	} {
		t.Run(tt.format, func(t *testing.T) {
			t.Parallel()

			if got := pgFormatTime(tt.format, tm); got != tt.want {
				t.Errorf("TO_CHAR(ts, %q) = %q, want %q", tt.format, got, tt.want)
			}
		})
	}
}

// TestToCharDateTemplateOnAMorningHour covers the halves of the day and the era
// that the afternoon timestamp above cannot show.
func TestToCharDateTemplateOnAMorningHour(t *testing.T) {
	t.Parallel()

	tm := time.Date(2024, 3, 5, 1, 4, 5, 0, time.UTC)
	for _, tt := range []struct {
		format string
		want   string
	}{
		{"HH12:MI:SS AM", "01:04:05 AM"},
		{"HH12:MI:SS am", "01:04:05 am"},
		{"A.M.", "A.M."},
		{"a.m.", "a.m."},
		{"HH24", "01"},
		{"MS", "000"},
	} {
		t.Run(tt.format, func(t *testing.T) {
			t.Parallel()

			if got := pgFormatTime(tt.format, tm); got != tt.want {
				t.Errorf("TO_CHAR(ts, %q) = %q, want %q", tt.format, got, tt.want)
			}
		})
	}
}

// TestToCharNumericTemplate pins the numeric template against PostgreSQL
// 17.10. The template used to be read as digit positions and a decimal point
// alone, so FM, the group and decimal locale patterns, every sign spelling and
// the "#" overflow fill all did nothing: FM999999.00 kept the padding it was
// written to remove, 999G999G999 grouped nothing, 999D99 dropped the fraction
// it asked for, and a value too wide for its template printed in full.
func TestToCharNumericTemplate(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		value  float64
		format string
		want   string
	}{
		// Digit positions and padding.
		{12, "999", "  12"},
		{0, "999", "   0"},
		{-12, "999", " -12"},
		{12, "0999", " 0012"},
		{-12, "0999", "-0012"},
		{1234.567, "999.99", " ###.##"},
		{12.5, "999.99", "  12.50"},
		{0.5, "9.9", "  .5"},
		{0.5, "0.9", " 0.5"},

		// A value too wide for its positions.
		{100, "99", " ##"},
		{-1234, "999", "-###"},
		{1234.56, "999D99", " ###.##"},

		// FM removes the padding, and with it the column reserved for a sign
		// that is not there.
		{12345.678, "FM999999.00", "12345.68"},
		{1, "FM9", "1"},
		{0, "FM9", "0"},
		{-12, "FM999", "-12"},
		{0.25, "FM990.99", "0.25"},
		{1234.5, "FM9,999.9", "1,234.5"},
		{12, "FM999.99", "12."},

		// A "0" position in the fraction keeps its digit and every one before
		// it under FM; only the "9" positions after the last "0" are dropped.
		{12, "FM999990.00", "12.00"},
		{12.5, "FM999999990.00", "12.50"},
		{0, "FM0.00", "0.00"},
		{148.5, "FM999.990", "148.500"},
		{485.8, "FM999.009", "485.80"},
		{12.3, "FM999.909", "12.30"},
		{12.34, "FM99.0999", "12.34"},
		{-0.1, "FM99.90", "-.10"},

		// Group and decimal separators, and the locale spellings of both.
		{1234567, "999G999G999", "   1,234,567"},
		{1234, "9,999", " 1,234"},
		{12, "9,999", "    12"},
		{1234.56, "9999D99", " 1234.56"},

		// Every sign spelling, positive and negative.
		{12, "S999", " +12"},
		{-12, "S999", " -12"},
		{12, "999S", " 12+"},
		{-12, "999S", " 12-"},
		{-12, "MI999", "- 12"},
		{12, "MI999", "  12"},
		{12, "999MI", " 12 "},
		{-12, "999MI", " 12-"},
		{12, "PL999", "+  12"},
		{-12, "PL999", "  -12"},
		{12, "999PL", "  12+"},
		{-12, "999PL", " -12 "},
		{12, "SG999", "+ 12"},
		{-12, "SG999", "- 12"},
		{12, "999PR", "  12 "},
		{-12, "999PR", " <12>"},

		// Roman numerals, the digit shift and the ordinal suffix.
		{12, "RN", "            XII"},
		{12, "rn", "            xii"},
		{12, "FMRN", "XII"},
		{0, "RN", "###############"},
		{0.5, "9V99", "  50"},
		{1, "9TH", " 1ST"},
		{1, "9th", " 1st"},
		{-1, "9TH", "-1"},

		// Rounding is away from zero at a half, as SQL rounds and Go's own
		// formatting does not.
		{0.5, "999", "   1"},
		{1.5, "999", "   2"},
		{2.5, "999", "   3"},
		{-0.5, "999", "  -1"},
	} {
		t.Run(tt.format+"/"+trimFloat(tt.value), func(t *testing.T) {
			t.Parallel()

			if got := pgFormatNumber(tt.value, tt.format); got != tt.want {
				t.Errorf("TO_CHAR(%v, %q) = %q, want %q", tt.value, tt.format, got, tt.want)
			}
		})
	}
}

// trimFloat names a value in a subtest name.
func trimFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// TestToCharNumericTemplateUnderFillMode covers the sign spellings under FM,
// where no column is reserved for a sign that is not there. They are a
// separate arm of the layout from the padded one above and were otherwise
// reached only through the default sign.
func TestToCharNumericTemplateUnderFillMode(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		value  float64
		format string
		want   string
	}{
		{12, "FMS999", "+12"},
		{-12, "FMS999", "-12"},
		{12, "FM999S", "12+"},
		{-12, "FM999S", "12-"},
		{12, "FMSG999", "+12"},
		{-12, "FM999SG", "12-"},
		{12, "FMMI999", "12"},
		{-12, "FMMI999", "-12"},
		{-12, "FM999MI", "12-"},
		{12, "FMPL999", "+12"},
		{-12, "FMPL999", "-12"},
		{12, "FM999PL", "12+"},
		{12, "FM999PR", "12"},
		{-12, "FM999PR", "<12>"},
		{-1234, "FM999", "-###"},
	} {
		t.Run(tt.format+"/"+trimFloat(tt.value), func(t *testing.T) {
			t.Parallel()

			if got := pgFormatNumber(tt.value, tt.format); got != tt.want {
				t.Errorf("TO_CHAR(%v, %q) = %q, want %q", tt.value, tt.format, got, tt.want)
			}
		})
	}
}

// TestToCharNumericTemplateKeepsNoFractionOfNonFinite covers the values that
// reach the template with no fraction digits, one of them only because scaling
// it overflows: a "0" position has nothing to keep there and reads as a "9".
func TestToCharNumericTemplateKeepsNoFractionOfNonFinite(t *testing.T) {
	t.Parallel()

	for _, value := range []float64{1e308, math.Inf(1), math.NaN()} {
		got := pgFormatNumber(value, "FM99999999.00")
		if want := pgFormatNumber(value, "FM99999999.99"); got != want {
			t.Errorf("TO_CHAR(%v, 'FM99999999.00') = %q, want %q", value, got, want)
		}
	}
}

// TestToCharDateTemplateAtTheEdges covers the days and eras the two fixed
// timestamps above cannot reach: a Sunday, which is the day ISO numbering and
// PostgreSQL's own D disagree most about, and a year before the common era.
func TestToCharDateTemplateAtTheEdges(t *testing.T) {
	t.Parallel()

	sunday := time.Date(2024, 3, 3, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		format string
		want   string
	}{
		{"D", "1"},
		{"ID", "7"},
		{"DY", "SUN"},
		{"IW", "09"},
	} {
		t.Run("sunday/"+tt.format, func(t *testing.T) {
			t.Parallel()

			if got := pgFormatTime(tt.format, sunday); got != tt.want {
				t.Errorf("TO_CHAR(sunday, %q) = %q, want %q", tt.format, got, tt.want)
			}
		})
	}

	// Go counts 1 BC as year 0 and 44 BC as year -43, and the year patterns
	// print the year of the era rather than the year Go counts, so this is
	// 44 BC and TO_CHAR prints 0044. CC is the one field that keeps the sign.
	beforeTheEra := time.Date(-43, 3, 15, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		format string
		want   string
	}{
		{"BC", "BC"},
		{"bc", "bc"},
		{"B.C.", "B.C."},
		{"YYYY", "0044"},
		{"YYY", "044"},
		{"YYYY-MM-DD BC", "0044-03-15 BC"},
		{"CC", "-01"},
		{"FMYYYY", "44"},
	} {
		t.Run("bc/"+tt.format, func(t *testing.T) {
			t.Parallel()

			if got := pgFormatTime(tt.format, beforeTheEra); got != tt.want {
				t.Errorf("TO_CHAR(bc, %q) = %q, want %q", tt.format, got, tt.want)
			}
		})
	}
}

// TestIsDateTemplateTellsTheTwoApart covers the choice TO_CHAR makes before it
// formats anything: a template with a digit position is numeric, RN is the one
// numeric template with none, and a digit inside double quotes is literal text
// and says nothing about either.
func TestIsDateTemplateTellsTheTwoApart(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		format string
		want   bool
	}{
		{"YYYY-MM-DD", true},
		{"999", false},
		{"0.9", false},
		{"RN", false},
		{"rn", false},
		{`"9" YYYY`, true},
		{`"RN" YYYY`, true},
	} {
		t.Run(tt.format, func(t *testing.T) {
			t.Parallel()

			if got := isDateTemplate(tt.format); got != tt.want {
				t.Errorf("isDateTemplate(%q) = %v, want %v", tt.format, got, tt.want)
			}
		})
	}
}

// TestToDateTemplate pins what to_date and to_timestamp read, against
// PostgreSQL 17.10. Every want was read from that engine rather than derived.
//
// The template used to be translated into a Go layout and handed to time.Parse,
// which cannot express a day of the year beside a year, an ISO week date, a
// Julian day or a number written without its padding. Each of those answered
// NULL, which is also the answer for a value that does not match, so a caller
// could not tell an unimplemented pattern from a bad row -- and to_char
// formatted every one of them, so a value this package wrote could not be read
// back by it.
func TestToDateTemplate(t *testing.T) {
	// Not parallel: castDB touches the process-global driver registration.
	db := castDB(t)

	for _, tt := range []struct {
		query string
		want  string
	}{
		{`SELECT to_date('2024-03-05','YYYY-MM-DD')`, "2024-03-05"},
		{`SELECT to_date('March 5, 2024','Month DD, YYYY')`, "2024-03-05"},
		{`SELECT to_date('mar 5 2024','Mon DD YYYY')`, "2024-03-05"},
		{`SELECT to_date('2024-065','YYYY-DDD')`, "2024-03-05"},
		{`SELECT to_date('2024 W10 2','IYYY "W"IW ID')`, "2024-03-05"},
		{`SELECT to_date('2460375','J')`, "2024-03-05"},
		{`SELECT to_date('2024 III 05','YYYY RM DD')`, "2024-03-05"},
		// A number written without its padding, and a separator that is not
		// the one the template spelled. PostgreSQL reads both.
		{`SELECT to_date('2024-3-5','YYYY-MM-DD')`, "2024-03-05"},
		{`SELECT to_date('2024/03/05','YYYY-MM-DD')`, "2024-03-05"},
		{`SELECT to_date('20240305','YYYYMMDD')`, "2024-03-05"},
		{`SELECT to_date('24-03-05','YY-MM-DD')`, "2024-03-05"},
		{`SELECT to_timestamp('2024-03-05 13:45:56.123','YYYY-MM-DD HH24:MI:SS.MS')`, "2024-03-05 13:45:56.123"},
		{`SELECT to_timestamp('2024-03-05 13:45:56.123456','YYYY-MM-DD HH24:MI:SS.US')`, "2024-03-05 13:45:56.123456"},
		{`SELECT to_timestamp('2024-03-05 01:45 PM','YYYY-MM-DD HH12:MI AM')`, "2024-03-05 13:45:00"},
		{`SELECT to_timestamp('2024-03-05 49500','YYYY-MM-DD SSSSS')`, "2024-03-05 13:45:00"},
		{`SELECT to_timestamp('2024-03-05 01:45 P.M.','YYYY-MM-DD HH12:MI P.M.')`, "2024-03-05 13:45:00"},
		{`SELECT to_timestamp('2024-03-05 13:45:56.123','YYYY-MM-DD HH24:MI:SS.FF3')`, "2024-03-05 13:45:56.123"},
		// The day of the ISO year counts from the Monday its first week begins
		// on, which is not its first of January: ISO 2020 begins on the
		// thirtieth of December 2019.
		{`SELECT to_date('2024 065','IYYY IDDD')`, "2024-03-05"},
		{`SELECT to_date('2020 001','IYYY IDDD')`, "2019-12-30"},
		// A short year is filled out from two thousand, except that two digits
		// from seventy up are the nineteen hundreds.
		{`SELECT to_date('4-03-05','Y-MM-DD')`, "2004-03-05"},
		{`SELECT to_date('024-03-05','YYY-MM-DD')`, "2024-03-05"},
		{`SELECT to_date('99-03-05','YY-MM-DD')`, "1999-03-05"},
		// The weekday name says nothing the date is built from, and PostgreSQL
		// reads past it too.
		{`SELECT to_date('Tuesday 2024-03-05','Day YYYY-MM-DD')`, "2024-03-05"},
		{`SELECT to_date('Tue 2024-03-05','DY YYYY-MM-DD')`, "2024-03-05"},
		// An offset moves the fields to UTC, which is the zone every value is
		// read in here; a zone name is read and ignored, as PostgreSQL does.
		{`SELECT to_timestamp('2024-03-05 13:45 +05','YYYY-MM-DD HH24:MI TZH')`, "2024-03-05 08:45:00"},
		{`SELECT to_timestamp('2024-03-05 13:45 -05','YYYY-MM-DD HH24:MI TZH')`, "2024-03-05 18:45:00"},
		{`SELECT to_timestamp('2024-03-05 13:45 UTC','YYYY-MM-DD HH24:MI TZ')`, "2024-03-05 13:45:00"},
		{`SELECT to_timestamp('2024-03-05 13:45 +05:30','YYYY-MM-DD HH24:MI OF')`, "2024-03-05 08:15:00"},
		{`SELECT to_timestamp('2024-03-05 13:45 05 30','YYYY-MM-DD HH24:MI TZH TZM')`, "2024-03-05 08:15:00"},
		{`SELECT to_timestamp('2024-03-05 13:45 -05 30','YYYY-MM-DD HH24:MI TZH TZM')`, "2024-03-05 19:15:00"},
		{`SELECT to_date('2024 W10 7','IYYY "W"IW ID')`, "2024-03-10"},
		{`SELECT to_date('2023-060','YYYY-DDD')`, "2023-03-01"},
		// A year with its thousands separated, which to_char writes and the
		// reader could not read back.
		{`SELECT to_date('2,024-03-05','Y,YYY-MM-DD')`, "2024-03-05"},
		{`SELECT to_date('12,024-03-05','Y,YYY-MM-DD')`, "12024-03-05"},
		// An ISO year on its own is its first week's Monday.
		{`SELECT to_date('2024','IYYY')`, "2024-01-01"},
		{`SELECT to_date('4','I')`, "2003-12-29"},
	} {
		t.Run(tt.query, func(t *testing.T) {
			got, err := runDialect(t, db, dialects.PostgreSQL, tt.query)
			if err != nil {
				t.Fatalf("%s: %v", tt.query, err)
			}
			if got.String != tt.want {
				t.Errorf("%s = %q, want %q", tt.query, got.String, tt.want)
			}
		})
	}

	// A value PostgreSQL refuses is an error here rather than NULL. NULL is
	// also the answer for a value that is absent, so a query reading a column
	// through to_date to validate it reported success on exactly the rows it
	// was written to reject.
	for _, query := range []string{
		`SELECT to_date('bad','YYYY-MM-DD')`,
		`SELECT to_date('2024-13-05','YYYY-MM-DD')`,
		`SELECT to_date('2024-02-30','YYYY-MM-DD')`,
		`SELECT to_date('2024-400','YYYY-DDD')`,
		`SELECT to_timestamp('2024-03-05 25:00:00','YYYY-MM-DD HH24:MI:SS')`,
		`SELECT to_date('2024 Smarch 05','YYYY Month DD')`,
		`SELECT to_timestamp('2024-03-05 01:45 XM','YYYY-MM-DD HH12:MI AM')`,
		`SELECT to_date('2024 XIV 05','YYYY RM DD')`,
		// A day of the year says nothing without the year it counts from, and
		// the two date conventions do not mix.
		`SELECT to_date('065','DDD')`,
		`SELECT to_date('065','IDDD')`,
		`SELECT to_date('2024 065','YYYY IDDD')`,
		`SELECT to_date('2024 10 2','YYYY IW ID')`,
		// A twelve-hour clock with no hour beside it.
		`SELECT to_timestamp('PM','PM')`,
	} {
		t.Run(query, func(t *testing.T) {
			if _, err := runDialect(t, db, dialects.PostgreSQL, query); err == nil {
				t.Errorf("%s answered a value, want an error", query)
			}
		})
	}
}
