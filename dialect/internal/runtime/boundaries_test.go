package runtime

import (
	"testing"

	"github.com/nao1215/filesql/dialect/internal/dialects"
)

// TestHelpersOnTheirEdges pins what the string and date helpers answer at the
// edges of their arguments: a length equal to the input, a position one past
// its end, a count of zero and of the whole, and the years where a century, a
// millennium or a leap year turns over. Each answer is the one the source
// engine gives.
func TestHelpersOnTheirEdges(t *testing.T) {
	t.Parallel()

	db := castDB(t)
	tests := []struct {
		dialect dialects.Dialect
		query   string
		want    string
	}{
		// Padding to the length the input already has, to less, and to more
		// than one copy of the fill.
		{dialects.PostgreSQL, "SELECT lpad('abc', 3, 'x')", "abc"},
		{dialects.PostgreSQL, "SELECT lpad('abc', 2, 'x')", "ab"},
		{dialects.PostgreSQL, "SELECT lpad('abc', 5, 'xy')", "xyabc"},
		{dialects.PostgreSQL, "SELECT rpad('abc', 6, 'xy')", "abcxyx"},
		{dialects.PostgreSQL, "SELECT lpad('abc', 0, 'x')", ""},
		{dialects.PostgreSQL, "SELECT lpad('abc', -1, 'x')", ""},
		{dialects.PostgreSQL, "SELECT lpad('abc', 4)", " abc"},
		{dialects.MySQL, "SELECT LPAD('abc', 3, 'xy')", "abc"},
		{dialects.MySQL, "SELECT RPAD('abc', 2, 'xy')", "ab"},
		// OVERLAY at the first and last positions, past the end, and with a
		// count that reaches or passes the end.
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 1 for 0)", "xyabcdef"},
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 6)", "abcdexy"},
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 7)", "abcdefxy"},
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 3 for 2)", "abxyef"},
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 5 for 2)", "abcdxy"},
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 3 for 4)", "abxy"},
		{dialects.PostgreSQL, "SELECT overlay('abcdef' placing 'xy' from 3 for 5)", "abxy"},
		// SUBSTR counts its window from the start it was given, before the
		// string begins as well as inside it.
		{dialects.PostgreSQL, "SELECT substr('abcdef', 0, 2)", "a"},
		{dialects.PostgreSQL, "SELECT substr('abcdef', -1, 3)", "a"},
		{dialects.PostgreSQL, "SELECT substr('abcdef', 6)", "f"},
		{dialects.PostgreSQL, "SELECT substr('abcdef', 7)", ""},
		{dialects.PostgreSQL, "SELECT substr('abcdef', 2, 0)", ""},
		{dialects.PostgreSQL, "SELECT substr('abcdef', 1, 6)", "abcdef"},
		{dialects.PostgreSQL, "SELECT substr('abcdef', 2, 5)", "bcdef"},
		{dialects.PostgreSQL, "SELECT substr('abcdef', 2, 4)", "bcde"},
		// SUBSTRING_INDEX with a count of every part, one fewer, one, and zero,
		// from either end.
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', 3)", "a,b,c"},
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', 2)", "a,b"},
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', 1)", "a"},
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', 0)", ""},
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', -1)", "c"},
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', -2)", "b,c"},
		{dialects.MySQL, "SELECT SUBSTRING_INDEX('a,b,c', ',', -3)", "a,b,c"},
		{dialects.MySQL, "SELECT REPEAT('ab', 0)", ""},
		{dialects.MySQL, "SELECT REPEAT('ab', 1)", "ab"},
		{dialects.MySQL, "SELECT REPEAT('ab', -1)", ""},
		// A century and a millennium begin in the year ending in 1.
		{dialects.PostgreSQL, "SELECT extract(century from date '2000-12-31')", "20"},
		{dialects.PostgreSQL, "SELECT extract(century from date '2001-01-01')", "21"},
		{dialects.PostgreSQL, "SELECT extract(century from date '0100-12-31')", "1"},
		{dialects.PostgreSQL, "SELECT extract(century from date '0101-01-01')", "2"},
		{dialects.PostgreSQL, "SELECT extract(millennium from date '2000-12-31')", "2"},
		{dialects.PostgreSQL, "SELECT extract(millennium from date '2001-01-01')", "3"},
		{dialects.PostgreSQL, "SELECT extract(decade from date '2009-12-31')", "200"},
		// The ISO week of the first days of a year, which depends on how long
		// the year before it was: 2004 is a leap year and 1900 and 2100 are not.
		{dialects.PostgreSQL, "SELECT extract(week from date '2005-01-01')", "53"},
		{dialects.PostgreSQL, "SELECT extract(week from date '2010-01-03')", "53"},
		{dialects.PostgreSQL, "SELECT extract(week from date '2101-01-01')", "52"},
		{dialects.PostgreSQL, "SELECT extract(week from date '1900-12-31')", "1"},
		{dialects.PostgreSQL, "SELECT extract(week from date '2000-12-31')", "52"},
		{dialects.PostgreSQL, "SELECT extract(isoyear from date '2005-01-01')", "2004"},
		{dialects.MySQL, "SELECT LAST_DAY('1900-02-01')", "1900-02-28"},
		{dialects.MySQL, "SELECT LAST_DAY('2000-02-01')", "2000-02-29"},
		{dialects.MySQL, "SELECT LAST_DAY('2004-02-01')", "2004-02-29"},
		{dialects.MySQL, "SELECT LAST_DAY('2001-02-01')", "2001-02-28"},
		{dialects.MySQL, "SELECT DAYOFYEAR('2000-12-31')", "366"},
		{dialects.MySQL, "SELECT DAYOFYEAR('1900-12-31')", "365"},
		{dialects.PostgreSQL, "SELECT reverse('ab')", "ba"},
		{dialects.PostgreSQL, "SELECT initcap('hello wORLD')", "Hello World"},
		{dialects.PostgreSQL, "SELECT round(1234.5678, -2)", "1200"},
		{dialects.PostgreSQL, "SELECT round(1234.5678, 2)", "1234.57"},
		{dialects.PostgreSQL, "SELECT trunc(1234.5678, -2)", "1200"},
		{dialects.PostgreSQL, "SELECT trunc(1234.5678, 2)", "1234.56"},
	}
	for _, tt := range tests {
		got, err := runDialect(t, db, tt.dialect, tt.query)
		if err != nil {
			t.Errorf("%s: %v", tt.query, err)
			continue
		}
		if !got.Valid || got.String != tt.want {
			t.Errorf("%s = %q (valid %v), want %q", tt.query, got.String, got.Valid, tt.want)
		}
	}
}
