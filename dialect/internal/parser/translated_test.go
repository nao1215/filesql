package parser_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/nao1215/filesql/dialect"
)

// The tests in this file read a query through the whole pipeline and pin the
// SQL it becomes or the error it stops at. The parser's own tests check the
// shape of the tree; these check that what the parser read is what reaches
// SQLite, which is where a clause read and then dropped, or a dialect's
// spelling accepted in another dialect, would show.

// TestWhatTheParserReadReachesSQLite pins the translation of the clauses and
// spellings the parser reads for one dialect only or reads and drops.
func TestWhatTheParserReadReachesSQLite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		dialect dialect.Dialect
		query   string
		want    string
	}{
		// PostgreSQL's OVERRIDING names the column's own value, which a table
		// without an identity column already uses.
		{dialect.PostgreSQL, "INSERT INTO t (a) OVERRIDING SYSTEM VALUE VALUES (1)", "INSERT INTO t (a) VALUES (1)"},
		{dialect.GoogleSQL, "DELETE FROM t WHERE a = 1 THEN RETURN a", "DELETE FROM t WHERE a = 1 RETURNING a"},
		{dialect.PostgreSQL, "SELECT a INTO u FROM t", "CREATE TABLE u AS SELECT a FROM t"},
		{dialect.MySQL, "SELECT SQL_NO_CACHE DISTINCT a FROM t", "SELECT DISTINCT a FROM t"},
		{dialect.PostgreSQL, "SELECT a FROM t GROUP BY ALL a", "SELECT a FROM t GROUP BY a"},
		{dialect.PostgreSQL, "SELECT 1 AS 'x'", `SELECT 1 AS "x"`},
		{dialect.MySQL, "SELECT 1 'x'", `SELECT 1 AS "x"`},
		{dialect.PostgreSQL, "WITH c (x, y) AS (SELECT 1, 2) SELECT x FROM c", "WITH c (x, y) AS (SELECT 1, 2) SELECT x FROM c"},
		{
			dialect.PostgreSQL,
			"SELECT sum(a) OVER (w PARTITION BY b) FROM t WINDOW w AS (ORDER BY c)",
			"SELECT sum(a) OVER (w PARTITION BY b) FROM t WINDOW w AS (ORDER BY c NULLS LAST)",
		},
		{dialect.PostgreSQL, "SELECT sum(a) OVER (w) FROM t WINDOW w AS ()", "SELECT sum(a) OVER (w) FROM t WINDOW w AS ()"},
		{
			dialect.PostgreSQL,
			"SELECT sum(a) OVER (ORDER BY c GROUPS 1 PRECEDING) AS s FROM t",
			"SELECT sum(a) OVER (ORDER BY c NULLS LAST GROUPS 1 PRECEDING) AS s FROM t",
		},
		// INTERSECT binds tighter than UNION, and a parenthesized operand
		// keeps its own grouping.
		{dialect.PostgreSQL, "SELECT 1 UNION SELECT 2 INTERSECT SELECT 3", "SELECT 1 UNION SELECT * FROM (SELECT 2 INTERSECT SELECT 3)"},
		{dialect.PostgreSQL, "SELECT 1 EXCEPT SELECT 2 EXCEPT SELECT 3", "SELECT 1 EXCEPT SELECT 2 EXCEPT SELECT 3"},
		{dialect.PostgreSQL, "SELECT 1 UNION ALL (SELECT 2 UNION SELECT 3)", "SELECT 1 UNION ALL SELECT * FROM (SELECT 2 UNION SELECT 3)"},
		// The operand of ESCAPE, IS, BETWEEN and the comparisons ends where an
		// operator of lower precedence begins.
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a LIKE 'x' ESCAPE '!' AND b = 1", "SELECT a FROM t WHERE like_sensitive('x', a, '!') AND b = 1"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a LIKE 'x' ESCAPE '!' || ''", "SELECT a FROM t WHERE like_sensitive('x', a, '!' || '')"},
		{dialect.PostgreSQL, "SELECT a IS NOT DISTINCT FROM b + 1 AS x FROM t", "SELECT a IS b + 1 AS x FROM t"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a BETWEEN b + 1 AND c + 1 AND d", "SELECT a FROM t WHERE a BETWEEN b + 1 AND c + 1 AND d"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a BETWEEN 1 AND 2 = TRUE", "SELECT a FROM t WHERE a BETWEEN 1 AND 2 = TRUE"},
		{dialect.PostgreSQL, "SELECT NOT a = b FROM t", "SELECT NOT a = b FROM t"},
		{dialect.PostgreSQL, "SELECT a::text || 'x' AS x FROM t", "SELECT postgresql_cast(a, 'text') || 'x' AS x FROM t"},
		{dialect.PostgreSQL, `SELECT a COLLATE "C" = b AS x FROM t`, "SELECT a COLLATE BINARY = b AS x FROM t"},
		{dialect.PostgreSQL, "SELECT -a::int AS x FROM t", "SELECT -postgresql_cast(a, 'int') AS x FROM t"},
		{dialect.PostgreSQL, "SELECT j IS JSON AS x FROM t", "SELECT json_valid(j) AS x FROM t"},
		{dialect.MySQL, "SELECT j IS JSON FROM t", "SELECT j IS JSON FROM t"},
		// PostgreSQL's inheritance spellings name the table itself here.
		{dialect.PostgreSQL, "SELECT a FROM t*", "SELECT a FROM t"},
		{dialect.PostgreSQL, "SELECT a FROM ONLY t", "SELECT a FROM t"},
		{dialect.PostgreSQL, "SELECT a FROM ONLY (t)", "SELECT a FROM t"},
		{dialect.PostgreSQL, "ALTER TABLE ONLY t ADD COLUMN a INT", "ALTER TABLE t ADD COLUMN a INTEGER"},
		// MySQL's index hints are advice to its planner and are dropped.
		{dialect.MySQL, "SELECT a FROM t USE INDEX (i) WHERE a = 1", "SELECT a FROM t WHERE a = 1"},
		{dialect.MySQL, "SELECT a FROM t FORCE INDEX (i, j) JOIN u USE KEY (k) ON t.a = u.a", "SELECT a FROM t JOIN u ON t.a = u.a"},
		{dialect.PostgreSQL, `SELECT U&'d\0061t\+000061' AS x`, "SELECT 'data' AS x"},
		{dialect.PostgreSQL, "SELECT t . * FROM t", "SELECT t.* FROM t"},
		{dialect.PostgreSQL, "SELECT f(x => 1) AS y FROM t", "SELECT f(1) AS y FROM t"},
		{dialect.PostgreSQL, "SELECT SUBSTRING(a FROM 2 FOR 3) AS x FROM t", "SELECT postgresql_substr(a, 2, 3) AS x FROM t"},
		{dialect.PostgreSQL, "SELECT POSITION('a' IN b) AS x FROM t", "SELECT INSTR(b, 'a') AS x FROM t"},
		{dialect.PostgreSQL, "SELECT TRIM(BOTH 'x' FROM a) AS x, TRIM(LEADING FROM a) AS y FROM t", "SELECT trim(a, 'x') AS x, ltrim(a) AS y FROM t"},
		{dialect.PostgreSQL, "SELECT a SIMILAR TO 'x' ESCAPE '!' AS x FROM t", "SELECT similar_to('x', a, '!') AS x FROM t"},
		{dialect.PostgreSQL, "SELECT count(*) FILTER (WHERE a > 1) FROM t", "SELECT count(*) FILTER (WHERE a > 1) FROM t"},
		{dialect.PostgreSQL, "ALTER TABLE t RENAME COLUMN a TO b", "ALTER TABLE t RENAME COLUMN a TO b"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT REFERENCES u (b) ON DELETE CASCADE)", "CREATE TABLE t (a INTEGER REFERENCES u (b) ON DELETE CASCADE)"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT, FOREIGN KEY (a) REFERENCES u (b))", "CREATE TABLE t (a INTEGER, FOREIGN KEY (a) REFERENCES u (b))"},
		{dialect.PostgreSQL, "SELECT (1, 2) = (1, 2)", "SELECT (1, 2) = (1, 2)"},
		{dialect.PostgreSQL, "SELECT a FROM t FETCH FIRST 3 ROWS ONLY", "SELECT a FROM t LIMIT 3"},
		{dialect.PostgreSQL, "SELECT a FROM t LIMIT ALL", "SELECT a FROM t"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a = ANY (SELECT b FROM u)", "SELECT a FROM t WHERE a IN (SELECT b FROM u)"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE NOT EXISTS (SELECT 1)", "SELECT a FROM t WHERE NOT EXISTS (SELECT 1)"},
		{dialect.MySQL, "SELECT x'41' + 1 AS x, 0x41 + 1 AS y", "SELECT 65 + 1 AS x, 65 + 1 AS y"},
		{dialect.PostgreSQL, "SELECT 0x1", "SELECT 1"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE div = 1", "SELECT a FROM t WHERE div = 1"},
		{dialect.PostgreSQL, "SELECT a # b AS x, a ~ 'x' AS y FROM t", "SELECT postgresql_bit_xor(a, b) AS x, a REGEXP 'x' AS y FROM t"},
		// GoogleSQL concatenates at the level it multiplies at.
		{dialect.GoogleSQL, "SELECT 'a' || 'b' * 2", "SELECT 'a' || 'b' * 2"},
		{dialect.PostgreSQL, "SELECT 'a' || 2 * 3 AS x", "SELECT 'a' || (2 * 3) AS x"},
		{dialect.GoogleSQL, "CREATE TABLE t (a INT64) PRIMARY KEY (a)", "CREATE TABLE t (a INTEGER, PRIMARY KEY (a))"},
		{dialect.PostgreSQL, "ALTER TABLE t* ADD COLUMN a INT", "ALTER TABLE t ADD COLUMN a INTEGER"},
		{dialect.PostgreSQL, `WITH "c" AS (SELECT 1 AS x) SELECT x FROM "c"`, `WITH c AS (SELECT 1 AS x) SELECT x FROM "c"`},
		{dialect.PostgreSQL, `WITH c ("x", y) AS (SELECT 1, 2) SELECT "x" FROM c`, `WITH c (x, y) AS (SELECT 1, 2) SELECT "x" FROM c`},
		{dialect.PostgreSQL, `SELECT sum(a) OVER "w" FROM t WINDOW "w" AS (ORDER BY a)`, "SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY a NULLS LAST)"},
		{dialect.PostgreSQL, `SELECT a FROM s."t"`, `SELECT a FROM s."t"`},
		{dialect.PostgreSQL, "SELECT a.b.c FROM t", "SELECT a.b.c FROM t"},
		{
			dialect.GoogleSQL,
			"SELECT EXTRACT(WEEK(MONDAY) FROM d) AS x, EXTRACT(ISOWEEK FROM d) AS y, DATE_TRUNC(d, ISOWEEK) AS z FROM t",
			"SELECT googlesql_date_part('week_monday', d) AS x, googlesql_date_part('isoweek', d) AS y, date_trunc_part(d, 'isoweek') AS z FROM t",
		},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a IS DISTINCT FROM b AND c", "SELECT a FROM t WHERE a IS NOT b AND c"},
		{dialect.PostgreSQL, "SELECT a IS TRUE = b AS x FROM t", "SELECT a IS (TRUE = b) AS x FROM t"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a LIKE b ESCAPE c = d", "SELECT a FROM t WHERE like_sensitive(b, a, c) = d"},
		{dialect.PostgreSQL, "SELECT NOT a::int AS x FROM t", "SELECT NOT postgresql_cast(a, 'int') AS x FROM t"},
		{dialect.PostgreSQL, "SELECT (NOT a) IS NULL FROM t", "SELECT (NOT a) IS NULL FROM t"},
		{dialect.PostgreSQL, "SELECT a::int::text AS x FROM t", "SELECT postgresql_cast(postgresql_cast(a, 'int'), 'text') AS x FROM t"},
		{dialect.PostgreSQL, `SELECT a COLLATE "C" COLLATE "POSIX" AS x FROM t`, "SELECT a COLLATE BINARY COLLATE BINARY AS x FROM t"},
		{dialect.PostgreSQL, "SELECT a IS NULL IS NULL FROM t", "SELECT a IS NULL IS NULL FROM t"},
		{dialect.PostgreSQL, "SELECT a = b = c FROM t", "SELECT a = b = c FROM t"},
		{dialect.PostgreSQL, "SELECT a < b BETWEEN 1 AND 2 AS x FROM t", "SELECT a < (b BETWEEN 1 AND 2) AS x FROM t"},
		{dialect.PostgreSQL, `SELECT U&'!0041' UESCAPE '!' AS x, U&'\0041' UESCAPE '!' AS y`, `SELECT 'A' AS x, '\0041' AS y`},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a NOT SIMILAR TO 'x' ESCAPE '!'", "SELECT a FROM t WHERE NOT similar_to('x', a, '!')"},
		{dialect.PostgreSQL, "SELECT SUBSTRING(a FOR 2) AS x FROM t", "SELECT postgresql_substr(a, 1, 2) AS x FROM t"},
		{dialect.PostgreSQL, "SELECT OVERLAY(a PLACING 'x' FROM 2 FOR 1) AS x FROM t", "SELECT overlay(a, 'x', 2, 1) AS x FROM t"},
	}
	for _, tt := range tests {
		t.Run(string(tt.dialect)+"/"+tt.query, func(t *testing.T) {
			t.Parallel()
			got, err := dialect.Translate(tt.dialect, tt.query)
			if err != nil {
				t.Fatalf("Translate(%q) error: %v", tt.query, err)
			}
			if got != tt.want {
				t.Errorf("Translate(%q)\n got: %s\nwant: %s", tt.query, got, tt.want)
			}
		})
	}
}

// TestWhereTheParserStops pins the error and the position of a query that is
// cut short, malformed, or written in a spelling of another dialect. A rule
// that let one of these through would hand the next rule a missing node.
func TestWhereTheParserStops(t *testing.T) {
	t.Parallel()

	tests := []struct {
		dialect dialect.Dialect
		query   string
		kind    error
		at      string
	}{
		{dialect.MySQL, "SELECT a FROM t INTO @x", dialect.ErrUnsupportedSyntax, "line 1, column 17"},
		{dialect.PostgreSQL, "SELECT a FROM t INTO x", dialect.ErrInvalidSyntax, "found INTO at line 1, column 17"},
		{dialect.MySQL, "INSERT INTO t (a) OVERRIDING SYSTEM VALUE VALUES (1)", dialect.ErrInvalidSyntax, "found OVERRIDING at line 1, column 19"},
		{dialect.PostgreSQL, "DELETE FROM t WHERE a = 1 THEN RETURN a", dialect.ErrInvalidSyntax, "found THEN at line 1, column 27"},
		{dialect.PostgreSQL, "INSERT INTO t SELECT", dialect.ErrInvalidSyntax, "found end of input at line 1, column 21"},
		{dialect.PostgreSQL, "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 1 WHERE", dialect.ErrInvalidSyntax, "line 1, column 71"},
		{dialect.MySQL, "INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE a =", dialect.ErrInvalidSyntax, "line 1, column 57"},
		{dialect.PostgreSQL, "SELECT DISTINCT ON (a) a, b FROM t", dialect.ErrUnsupportedSyntax, "DISTINCT ON"},
		{dialect.GoogleSQL, "SELECT a FROM t QUALIFY a > 1", dialect.ErrUnsupportedSyntax, "QUALIFY"},
		{dialect.PostgreSQL, "SELECT a FROM t QUALIFY a > 1", dialect.ErrInvalidSyntax, "found QUALIFY at line 1, column 17"},
		{dialect.GoogleSQL, "SELECT a FROM t GROUP BY ALL", dialect.ErrUnsupportedSyntax, "GROUP BY ALL"},
		{dialect.MySQL, "SELECT a FROM t GROUP BY ALL a", dialect.ErrInvalidSyntax, "line 1, column 30"},
		{dialect.PostgreSQL, "SELECT 1 'x'", dialect.ErrInvalidSyntax, "found string literal at line 1, column 10"},
		{dialect.PostgreSQL, "WITH c AS (SELECT 1 SELECT 2", dialect.ErrInvalidSyntax, "expected ), found SELECT at line 1, column 21"},
		{dialect.PostgreSQL, "WITH c (x AS (SELECT 1) SELECT x FROM c", dialect.ErrInvalidSyntax, "expected ), found AS at line 1, column 11"},
		{dialect.PostgreSQL, "SELECT sum(a) OVER (PARTITION BY b ORDER BY c FROM t", dialect.ErrInvalidSyntax, "expected ), found FROM at line 1, column 47"},
		{dialect.MySQL, "SELECT a FROM t*", dialect.ErrInvalidSyntax, "found * at line 1, column 16"},
		{dialect.PostgreSQL, "SELECT 0x", dialect.ErrInvalidSyntax, "no digits after its base prefix at line 1, column 8"},
		{dialect.PostgreSQL, "SELECT a DIV b FROM t", dialect.ErrInvalidSyntax, "found b at line 1, column 14"},
		{dialect.PostgreSQL, `SELECT U&'\+110000'`, dialect.ErrUnsupportedSyntax, "names no character at line 1, column 8"},
		{dialect.PostgreSQL, "SELECT a.b.c.d FROM t", dialect.ErrUnsupportedSyntax, "this one has 4 parts at line 1, column 16"},
		{dialect.PostgreSQL, `SELECT "" FROM t`, dialect.ErrUnsupportedSyntax, "a quoted name cannot be empty at line 1, column 8"},
		{dialect.PostgreSQL, "SELECT f(x := 1) FROM t", dialect.ErrInvalidSyntax, "found := at line 1, column 12"},
		{dialect.PostgreSQL, "SELECT EXTRACT(YEAR d) FROM t", dialect.ErrInvalidSyntax, "expected FROM, found d at line 1, column 21"},
		{dialect.PostgreSQL, "SELECT SUBSTRING(a FROM ) FROM t", dialect.ErrInvalidSyntax, "found ) at line 1, column 25"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a SIMILAR TO 'x' ESCAPE", dialect.ErrInvalidSyntax, "line 1, column 46"},
		{dialect.PostgreSQL, "SELECT count(*) FILTER (a > 1) FROM t", dialect.ErrInvalidSyntax, "expected WHERE, found a at line 1, column 25"},
		{dialect.PostgreSQL, "SELECT CAST(a AS int FROM t", dialect.ErrInvalidSyntax, "expected ), found FROM at line 1, column 22"},
		{dialect.GoogleSQL, "SELECT 1 FROM t, UNNEST(t.a)", dialect.ErrUnsupportedSyntax, "UNNEST is not supported"},
		{dialect.PostgreSQL, "ALTER TABLE t RENAME COLUMN a b", dialect.ErrInvalidSyntax, "expected TO, found b at line 1, column 31"},
		{dialect.MySQL, "ALTER TABLE ONLY t ADD COLUMN a INT", dialect.ErrUnsupportedFeature, "line 1, column 18"},
		{dialect.PostgreSQL, "ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0)", dialect.ErrUnsupportedSyntax, "adding a constraint"},
		{dialect.PostgreSQL, "ALTER TABLE t DROP CONSTRAINT c", dialect.ErrUnsupportedSyntax, "dropping a constraint"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT, FOREIGN KEY a REFERENCES u (b))", dialect.ErrInvalidSyntax, "expected (, found a at line 1, column 36"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT, UNIQUE a)", dialect.ErrInvalidSyntax, "expected (, found a at line 1, column 31"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT, CHECK a > 0)", dialect.ErrInvalidSyntax, "expected (, found a at line 1, column 30"},
		{dialect.PostgreSQL, "CREATE INDEX i ON t a", dialect.ErrInvalidSyntax, "expected (, found a at line 1, column 21"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT DEFAULT (1 + )", dialect.ErrInvalidSyntax, "found ) at line 1, column 36"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a IN (1, 2", dialect.ErrInvalidSyntax, "expected ), found end of input at line 1, column 33"},
		{dialect.PostgreSQL, "SELECT CASE WHEN a THEN 1 FROM t", dialect.ErrInvalidSyntax, "expected END, found FROM at line 1, column 27"},
		{dialect.PostgreSQL, "SELECT a FROM (SELECT 1", dialect.ErrInvalidSyntax, "line 1, column 24"},
		{dialect.PostgreSQL, "SELECT a FROM t JOIN u USING (a", dialect.ErrInvalidSyntax, "line 1, column 32"},
		{dialect.PostgreSQL, "SELECT a FROM t JOIN u ON", dialect.ErrInvalidSyntax, "line 1, column 26"},
		{dialect.PostgreSQL, "SELECT a FROM t AS", dialect.ErrInvalidSyntax, "expected an alias, found end of input at line 1, column 19"},
		{dialect.PostgreSQL, "SELECT a FROM t x(b)", dialect.ErrUnsupportedSyntax, "line 1, column 15"},
		{dialect.PostgreSQL, "SELECT a FROM t ORDER BY a USING <", dialect.ErrUnsupportedSyntax, "line 1, column 26"},
		{dialect.MySQL, "SELECT a FROM t LOCK IN SHARE MODE", dialect.ErrUnsupportedSyntax, "row-locking clause"},
		{dialect.MySQL, "SELECT a FROM t ORDER BY a LIMIT 1 INTO @x", dialect.ErrUnsupportedSyntax, "line 1, column 36"},
		{dialect.PostgreSQL, "SELECT a FROM t ORDER BY a LIMIT 1 INTO x", dialect.ErrInvalidSyntax, "found INTO at line 1, column 36"},
		{dialect.MySQL, "SELECT a FROM t WHERE DIV = 1", dialect.ErrInvalidSyntax, "found DIV at line 1, column 23"},
		{dialect.MySQL, "SELECT a ~ b FROM t", dialect.ErrInvalidSyntax, "found ~ at line 1, column 10"},
		{dialect.PostgreSQL, "CREATE TABLE t (a INT) PRIMARY KEY (a)", dialect.ErrInvalidSyntax, "found ( at line 1, column 36"},
		{dialect.MySQL, "ALTER TABLE t* ADD COLUMN a INT", dialect.ErrUnsupportedFeature, "line 1, column 14"},
		{dialect.PostgreSQL, "SELECT sum(a) OVER (ORDER BY a) FROM t WINDOW 1 AS ()", dialect.ErrInvalidSyntax, "expected a window name, found 1 at line 1, column 47"},
		{dialect.PostgreSQL, "WITH 1 AS (SELECT 1) SELECT 1", dialect.ErrInvalidSyntax, "found 1 at line 1, column 6"},
		{dialect.GoogleSQL, "SELECT EXTRACT(DAY(MONDAY) FROM d) FROM t", dialect.ErrInvalidSyntax, "expected FROM, found ( at line 1, column 19"},
		{dialect.PostgreSQL, "SELECT a BETWEEN b = c AND d FROM t", dialect.ErrInvalidSyntax, "expected AND, found = at line 1, column 20"},
		{dialect.PostgreSQL, `SELECT U&'\D800'`, dialect.ErrUnsupportedSyntax, "half of a surrogate pair at line 1, column 8"},
		{dialect.PostgreSQL, "SELECT t.*, s.t.* FROM t", dialect.ErrUnsupportedSyntax, "this one has 2 parts; SQLite reads only table.* at line 1, column 17"},
		{dialect.PostgreSQL, "SELECT a SIMILAR TO 'x' 'y' FROM t", dialect.ErrInvalidSyntax, "found string literal at line 1, column 25"},
		{dialect.PostgreSQL, "SELECT TRIM(BOTH FROM) FROM t", dialect.ErrInvalidSyntax, "found ) at line 1, column 22"},
		{dialect.PostgreSQL, "SELECT POSITION('a' b) FROM t", dialect.ErrInvalidSyntax, "expected ), found b at line 1, column 21"},
		{dialect.PostgreSQL, "SELECT SUBSTRING(a FROM 1 FOR) FROM t", dialect.ErrInvalidSyntax, "found ) at line 1, column 30"},
		{dialect.PostgreSQL, "SELECT OVERLAY(a PLACING 'x' 2) FROM t", dialect.ErrInvalidSyntax, "expected FROM, found 2 at line 1, column 30"},
		{dialect.MySQL, "SELECT a FROM t USE INDEX (i", dialect.ErrInvalidSyntax, "line 1, column 29"},
		{dialect.MySQL, "SELECT a FROM t USE INDEX i", dialect.ErrInvalidSyntax, "expected (, found i at line 1, column 27"},
		{dialect.PostgreSQL, "SELECT count(*) FILTER (WHERE a > 1 FROM t", dialect.ErrInvalidSyntax, "expected ), found FROM at line 1, column 37"},
		{dialect.PostgreSQL, "SELECT a FROM t GROUP BY ROLLUP (a", dialect.ErrInvalidSyntax, "line 1, column 35"},
		{dialect.PostgreSQL, "SELECT CAST(a AS) FROM t", dialect.ErrInvalidSyntax, "expected a type name, found ) at line 1, column 17"},
		{dialect.PostgreSQL, "SELECT a FROM (VALUES (1) AS v", dialect.ErrInvalidSyntax, "expected ), found AS at line 1, column 27"},
		{dialect.PostgreSQL, "SELECT a FROM t JOIN (u JOIN v ON TRUE ON TRUE", dialect.ErrInvalidSyntax, "expected ), found ON at line 1, column 40"},
		{dialect.PostgreSQL, "SELECT a FROM t ORDER BY", dialect.ErrInvalidSyntax, "line 1, column 25"},
		{dialect.PostgreSQL, "SELECT a FROM t WHERE a IN (SELECT 1", dialect.ErrInvalidSyntax, "line 1, column 37"},
		{dialect.PostgreSQL, "SELECT f(a ORDER BY b FROM t", dialect.ErrInvalidSyntax, "expected ), found FROM at line 1, column 23"},
	}
	for _, tt := range tests {
		t.Run(string(tt.dialect)+"/"+tt.query, func(t *testing.T) {
			t.Parallel()
			got, err := dialect.Translate(tt.dialect, tt.query)
			if !errors.Is(err, tt.kind) {
				t.Fatalf("Translate(%q) = %q, %v; want %v", tt.query, got, err, tt.kind)
			}
			if !strings.Contains(err.Error(), tt.at) {
				t.Errorf("Translate(%q) error = %v, want it to contain %q", tt.query, err, tt.at)
			}
		})
	}
}
