package lower_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/nao1215/filesql/dialect"
)

// TestEveryClauseIsLowered puts a construct that has to be rewritten in each
// place a statement can hold an expression. A clause the walk skipped would be
// written back as the source dialect spelled it, which SQLite either refuses or
// reads with its own meaning; PostgreSQL's "::" cast is the probe because it
// always becomes a call to the cast helper.
func TestEveryClauseIsLowered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "create view",
			input: "CREATE VIEW v AS SELECT '1'::int AS x",
			want:  "CREATE VIEW v AS SELECT postgresql_cast('1', 'int') AS x",
		},
		{
			name:  "create index column and predicate",
			input: "CREATE INDEX i ON t (('1'::int)) WHERE a = '1'::int",
			want:  "CREATE INDEX i ON t ((postgresql_cast('1', 'int'))) WHERE a = postgresql_cast('1', 'int')",
		},
		{
			name:  "explain",
			input: "EXPLAIN SELECT '1'::int AS x",
			want:  "EXPLAIN SELECT postgresql_cast('1', 'int') AS x",
		},
		{
			name:  "alter table column default",
			input: "ALTER TABLE t ADD COLUMN c INT DEFAULT '1'::int",
			want:  "ALTER TABLE t ADD COLUMN c INTEGER DEFAULT (postgresql_cast('1', 'int'))",
		},
		{
			name:  "common table expression",
			input: "WITH c AS (SELECT '1'::int AS x) SELECT x FROM c",
			want:  "WITH c AS (SELECT postgresql_cast('1', 'int') AS x) SELECT x FROM c",
		},
		{
			name:  "limit and offset",
			input: "SELECT a FROM t LIMIT '1'::int OFFSET '2'::int",
			want:  "SELECT a FROM t LIMIT postgresql_cast('1', 'int') OFFSET postgresql_cast('2', 'int')",
		},
		{
			name:  "both sides of a set operation",
			input: "SELECT '1'::int AS x UNION SELECT '2'::int AS x",
			want:  "SELECT postgresql_cast('1', 'int') AS x UNION SELECT postgresql_cast('2', 'int') AS x",
		},
		{
			name:  "values",
			input: "VALUES ('1'::int)",
			want:  "VALUES (postgresql_cast('1', 'int'))",
		},
		{
			name:  "having",
			input: "SELECT a FROM t GROUP BY a HAVING count(*) > '1'::int",
			want:  "SELECT a FROM t GROUP BY a HAVING count(*) > postgresql_cast('1', 'int')",
		},
		{
			name: "named window partition and frame bounds",
			input: "SELECT sum(a) OVER w AS s FROM t WINDOW w AS " +
				"(PARTITION BY '1'::int ORDER BY a ROWS BETWEEN '1'::int PRECEDING AND '2'::int FOLLOWING)",
			want: "SELECT sum(a) OVER w AS s FROM t WINDOW w AS (PARTITION BY postgresql_cast('1', 'int') " +
				"ORDER BY a NULLS LAST ROWS BETWEEN postgresql_cast('1', 'int') PRECEDING AND postgresql_cast('2', 'int') FOLLOWING)",
		},
		{
			name:  "frame with a start only",
			input: "SELECT sum(a) OVER (ORDER BY a ROWS '1'::int PRECEDING) AS s FROM t",
			want:  "SELECT sum(a) OVER (ORDER BY a NULLS LAST ROWS postgresql_cast('1', 'int') PRECEDING) AS s FROM t",
		},
		{
			name:  "join condition",
			input: "SELECT a FROM t JOIN u ON t.a = '1'::int",
			want:  "SELECT a FROM t JOIN u ON t.a = postgresql_cast('1', 'int')",
		},
		{
			name:  "parenthesized join",
			input: "SELECT a FROM (t JOIN u ON t.a = '1'::int)",
			want:  "SELECT a FROM (t JOIN u ON t.a = postgresql_cast('1', 'int'))",
		},
		{
			name:  "like escape",
			input: "SELECT a FROM t WHERE a LIKE 'x!%' ESCAPE '!'::text",
			want:  "SELECT a FROM t WHERE like_sensitive('x!%', a, postgresql_cast('!', 'text'))",
		},
		{
			name:  "case operand and else",
			input: "SELECT CASE '1'::int WHEN 1 THEN 'a' ELSE '1'::text END AS x",
			want:  "SELECT CASE postgresql_cast('1', 'int') WHEN 1 THEN 'a' ELSE postgresql_cast('1', 'text') END AS x",
		},
		{
			name:  "aggregate filter",
			input: "SELECT count(*) FILTER (WHERE a = '1'::int) AS n FROM t",
			want:  "SELECT count(*) FILTER (WHERE a = postgresql_cast('1', 'int')) AS n FROM t",
		},
		{
			name:  "aggregate separator",
			input: "SELECT string_agg(a, '1'::text) AS s FROM t",
			want:  "SELECT group_concat(a, postgresql_cast('1', 'text')) AS s FROM t",
		},
		{
			name:  "upsert target predicate, assignment and predicate",
			input: "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) WHERE a > '1'::int DO UPDATE SET a = '2'::int WHERE t.a > '3'::int",
			want: "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) WHERE a > postgresql_cast('1', 'int') " +
				"DO UPDATE SET a = postgresql_cast('2', 'int') WHERE t.a > postgresql_cast('3', 'int')",
		},
		{
			name:  "insert returning",
			input: "INSERT INTO t (a) VALUES (1) RETURNING '1'::int AS x",
			want:  "INSERT INTO t (a) VALUES (1) RETURNING postgresql_cast('1', 'int') AS x",
		},
		{
			name:  "update assignment and where",
			input: "UPDATE t SET a = '1'::int FROM u WHERE t.b = '2'::int",
			want:  "UPDATE t SET a = postgresql_cast('1', 'int') FROM u WHERE t.b = postgresql_cast('2', 'int')",
		},
		{
			name:  "update returning",
			input: "UPDATE t SET a = 1 RETURNING '1'::int AS x",
			want:  "UPDATE t SET a = 1 RETURNING postgresql_cast('1', 'int') AS x",
		},
		{
			name:  "delete where and returning",
			input: "DELETE FROM t WHERE a = '1'::int RETURNING '2'::int AS x",
			want:  "DELETE FROM t WHERE a = postgresql_cast('1', 'int') RETURNING postgresql_cast('2', 'int') AS x",
		},
		{
			name:  "column and table checks",
			input: "CREATE TABLE t (a INT CHECK (a > '1'::int), CHECK (a < '2'::int))",
			want:  "CREATE TABLE t (a INTEGER CHECK (a > postgresql_cast('1', 'int')), CHECK (a < postgresql_cast('2', 'int')))",
		},
		{
			name:  "subquery in having",
			input: "SELECT a FROM t GROUP BY a HAVING sum(b) > (SELECT '1'::int AS x)",
			want:  "SELECT a FROM t GROUP BY a HAVING sum(b) > (SELECT postgresql_cast('1', 'int') AS x)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := dialect.Translate(dialect.PostgreSQL, tt.input)
			if err != nil {
				t.Fatalf("Translate(%q) error: %v", tt.input, err)
			}
			if got != tt.want {
				t.Errorf("Translate(%q)\n got: %s\nwant: %s", tt.input, got, tt.want)
			}
		})
	}
}

// TestDialectRewritesPinned pins the translation of the dialect rules whose
// conditions decide between two spellings: a boolean cast to text against one
// to a number, a literal against a column, one argument against two.
func TestDialectRewritesPinned(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		dialect dialect.Dialect
		input   string
		want    string
	}{
		{
			name:    "googlesql format prints booleans as words",
			dialect: dialect.GoogleSQL,
			input:   "SELECT FORMAT('%d %5.2f %% %t|%T end', 1, 2.5, TRUE, FALSE) AS s",
			want:    "SELECT googlesql_format('%d %5.2f %% %t|%t end', 1, 2.5, 'true', 'false') AS s",
		},
		{
			name:    "googlesql format counts the arguments before a boolean",
			dialect: dialect.GoogleSQL,
			input:   "SELECT FORMAT('%t %d %T', 1, 2, TRUE) AS s",
			want:    "SELECT googlesql_format('%t %d %t', 1, 2, 'true') AS s",
		},
		{
			name:    "googlesql format with a star width is left alone",
			dialect: dialect.GoogleSQL,
			input:   "SELECT FORMAT('%*d %t', 3, 1, TRUE) AS s",
			want:    "SELECT googlesql_format('%*d %t', 3, 1, TRUE) AS s",
		},
		{
			name:    "googlesql format with a dangling verb",
			dialect: dialect.GoogleSQL,
			input:   "SELECT FORMAT('%t %5', TRUE) AS s",
			want:    "SELECT googlesql_format('%t %5', 'true') AS s",
		},
		{
			name:    "googlesql format of a column format string",
			dialect: dialect.GoogleSQL,
			input:   "SELECT FORMAT(x, TRUE) AS s FROM t",
			want:    "SELECT googlesql_format(x, TRUE) AS s FROM t",
		},
		{
			name:    "googlesql boolean cast to string",
			dialect: dialect.GoogleSQL,
			input:   "SELECT CAST(TRUE AS STRING) AS s",
			want:    "SELECT googlesql_cast('true', 'STRING') AS s",
		},
		{
			name:    "googlesql boolean cast to a number",
			dialect: dialect.GoogleSQL,
			input:   "SELECT CAST(FALSE AS INT64) AS s",
			want:    "SELECT googlesql_cast(FALSE, 'INT64') AS s",
		},
		{
			name:    "googlesql round with places",
			dialect: dialect.GoogleSQL,
			input:   "SELECT ROUND(1.25, 1) AS s",
			want:    "SELECT dialect_round(1.25, 1) AS s",
		},
		{
			name:    "googlesql round without places",
			dialect: dialect.GoogleSQL,
			input:   "SELECT ROUND(1.25) AS s",
			want:    "SELECT ROUND(1.25) AS s",
		},
		{
			name:    "googlesql safe prefix",
			dialect: dialect.GoogleSQL,
			input:   "SELECT SAFE.LOG(10, 2) AS s",
			want:    "SELECT log(2, 10) AS s",
		},
		{
			name:    "googlesql safe divide",
			dialect: dialect.GoogleSQL,
			input:   "SELECT SAFE.DIVIDE(1, 0) AS s",
			want:    "SELECT safe_divide(1, 0) AS s",
		},
		{
			name:    "googlesql week part with a weekday",
			dialect: dialect.GoogleSQL,
			input:   "SELECT DATE_TRUNC(d, WEEK(MONDAY)) AS a, DATE_TRUNC(d, WEEK) AS b, EXTRACT(WEEK(MONDAY) FROM d) AS c FROM t",
			want: "SELECT date_trunc_part(d, 'week_monday') AS a, date_trunc_part(d, 'week') AS b, " +
				"googlesql_date_part('week_monday', d) AS c FROM t",
		},
		{
			name:    "googlesql last day with and without a part",
			dialect: dialect.GoogleSQL,
			input:   "SELECT LAST_DAY(d, WEEK(MONDAY)) AS a, LAST_DAY(d) AS b, DATE_DIFF(d, e, WEEK(MONDAY)) AS c FROM t",
			want: "SELECT googlesql_last_day(d, 'week_monday') AS a, googlesql_last_day(d) AS b, " +
				"date_diff(d, e, 'week_monday') AS c FROM t",
		},
		{
			name:    "mysql boolean cast to json",
			dialect: dialect.MySQL,
			input:   "SELECT CAST(TRUE AS JSON) AS a, CAST(TRUE AS CHAR) AS b",
			want:    "SELECT mysql_cast('true', 'JSON') AS a, mysql_cast(TRUE, 'CHAR') AS b",
		},
		{
			name:    "mysql convert to a type",
			dialect: dialect.MySQL,
			input:   "SELECT CONVERT(a, CHAR(3)) AS s FROM t",
			want:    "SELECT mysql_cast(a, 'CHAR(3)') AS s FROM t",
		},
		{
			name:    "mysql interval written first",
			dialect: dialect.MySQL,
			input:   "SELECT INTERVAL 1 DAY + d AS a, d + INTERVAL 1 DAY AS b FROM t",
			want:    "SELECT mysql_interval_add(d, 1, 'day') AS a, mysql_interval_add(d, 1, 'day') AS b FROM t",
		},
		{
			name:    "mysql date arithmetic calls",
			dialect: dialect.MySQL,
			input:   "SELECT DATE_ADD(d, INTERVAL 1 DAY) AS a, DATE_SUB(d, INTERVAL 1 DAY) AS b FROM t",
			want:    "SELECT mysql_interval_add(d, 1, 'day') AS a, mysql_interval_add(d, -1, 'day') AS b FROM t",
		},
		{
			name:    "mysql hexadecimal under a sign",
			dialect: dialect.MySQL,
			input:   "SELECT -x'0A' AS a, +x'0A' AS b, ~x'0A' AS c, NOT x'0A' AS d",
			want:    "SELECT -10 AS a, +10 AS b, mysql_bit_not(10) AS c, NOT x'0a' AS d",
		},
		{
			name:    "mysql numeric arguments",
			dialect: dialect.MySQL,
			input:   "SELECT ROUND(a) AS w, ROUND(a, b) AS x, TRUNCATE(a, b) AS y, POW(a, 2) AS z FROM t",
			want: "SELECT dialect_round_even(mysql_number(a)) AS w, dialect_round_even(mysql_number(a), b) AS x, " +
				"TRUNCATE(mysql_number(a), mysql_number(b)) AS y, mysql_pow(mysql_number(a), 2) AS z FROM t",
		},
		{
			name:    "mysql text arguments",
			dialect: dialect.MySQL,
			input:   "SELECT LENGTH(a) AS x, LOCATE(a, b, c) AS y, CONCAT_WS(',', a) AS z FROM t",
			want:    "SELECT octet_length(mysql_text(a)) AS x, locate(mysql_text(a), mysql_text(b), c) AS y, CONCAT_WS(',', mysql_text(a)) AS z FROM t",
		},
		{
			name:    "postgresql boolean cast",
			dialect: dialect.PostgreSQL,
			input:   "SELECT CAST(TRUE AS text) AS a, CAST(TRUE AS int) AS b",
			want:    "SELECT postgresql_cast('true', 'text') AS a, postgresql_cast(TRUE, 'int') AS b",
		},
		{
			name:    "postgresql bit string cast",
			dialect: dialect.PostgreSQL,
			input:   "SELECT CAST(B'101' AS int) AS a, CAST(B'101' AS text) AS b",
			want:    "SELECT 5 AS a, postgresql_cast('101', 'text') AS b",
		},
		{
			name:    "postgresql json members that need quoting",
			dialect: dialect.PostgreSQL,
			input:   `SELECT '{"a":1}'::jsonb - 'a.b' AS a, '{"a":1}'::jsonb - '' AS b`,
			want: `SELECT json_remove(postgresql_cast('{"a":1}', 'jsonb'), '$."a.b"') AS a, ` +
				`json_remove(postgresql_cast('{"a":1}', 'jsonb'), '$.""') AS b`,
		},
		{
			name:    "postgresql text array path with spaces",
			dialect: dialect.PostgreSQL,
			input:   `SELECT '{"a":1}'::jsonb #- '{ a , "b c" ,"d" }' AS a`,
			want:    `SELECT json_remove(postgresql_cast('{"a":1}', 'jsonb'), '$.a."b c".d') AS a`,
		},
		{
			name:    "postgresql extract path",
			dialect: dialect.PostgreSQL,
			input:   `SELECT jsonb_extract_path_text('{"a":1}', 'a.b', 'c') AS a, jsonb_extract_path('{"a":1}', 'a', '') AS b`,
			want:    `SELECT json_extract('{"a":1}', '$."a.b".c') AS a, ('{"a":1}' -> '$.a.""') AS b`,
		},
		{
			name:    "postgresql text array elements keep the space inside them",
			dialect: dialect.PostgreSQL,
			input:   `SELECT '{"a":1}'::jsonb #- '{a b}' AS a, '{"a":1}'::jsonb #- '{"a b"}' AS b`,
			want: `SELECT json_remove(postgresql_cast('{"a":1}', 'jsonb'), '$."a b"') AS a, ` +
				`json_remove(postgresql_cast('{"a":1}', 'jsonb'), '$."a b"') AS b`,
		},
		{
			name:    "postgresql extract path with one element",
			dialect: dialect.PostgreSQL,
			input:   `SELECT jsonb_extract_path('{"a":1}', 'a') AS x`,
			want:    `SELECT ('{"a":1}' -> '$.a') AS x`,
		},
		{
			name:    "postgresql bit string into a 32-bit integer keeps the sign",
			dialect: dialect.PostgreSQL,
			input:   "SELECT CAST(B'11111111111111111111111111111111' AS int) AS x, CAST(B'1' AS bigint) AS y",
			want:    "SELECT -1 AS x, 1 AS y",
		},
		{
			name:    "mysql adddate and subdate count days",
			dialect: dialect.MySQL,
			input:   "SELECT ADDDATE(d, 1) AS x, SUBDATE(d, 1) AS y FROM t",
			want:    "SELECT mysql_interval_add(d, 1, 'day') AS x, mysql_interval_add(d, -1, 'day') AS y FROM t",
		},
		{
			name:    "mysql unit written as a string",
			dialect: dialect.MySQL,
			input:   "SELECT TIMESTAMPDIFF(DAY, a, b) AS x, TIMESTAMPDIFF('day', a, b) AS y FROM t",
			want:    "SELECT mysql_date_diff(b, a, 'day') AS x, mysql_date_diff(b, a, 'day') AS y FROM t",
		},
		{
			name:    "googlesql format with flags before a boolean verb",
			dialect: dialect.GoogleSQL,
			input:   "SELECT FORMAT('%-5t', TRUE) AS a, FORMAT('%%t', TRUE) AS b",
			want:    "SELECT googlesql_format('%-5t', 'true') AS a, googlesql_format('%%t', TRUE) AS b",
		},
		{
			name:    "postgresql date part",
			dialect: dialect.PostgreSQL,
			input:   "SELECT extract(week FROM d) AS a, date_part(x, d) AS b FROM t",
			want:    "SELECT DATE_PART('week', d) AS a, DATE_PART(x, d) AS b FROM t",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := dialect.Translate(tt.dialect, tt.input)
			if err != nil {
				t.Fatalf("Translate(%q) error: %v", tt.input, err)
			}
			if got != tt.want {
				t.Errorf("Translate(%q)\n got: %s\nwant: %s", tt.input, got, tt.want)
			}
		})
	}
}

// TestGroupedSelectBoundaries pins which select lists the grouping check
// accepts and which it refuses: a window function is not an aggregate, min and
// max with two arguments are scalars, a column grouped by position or by alias
// is grouped wherever it is selected, and an aggregate inside a CASE makes the
// query an aggregate query.
func TestGroupedSelectBoundaries(t *testing.T) {
	t.Parallel()

	accepted := []string{
		"SELECT a, count(*) OVER () FROM t",
		"SELECT a, max(b, c) FROM t",
		"SELECT a, min(b, c) FROM t",
		"SELECT a, count(*)",
		"SELECT a, a AS x FROM g GROUP BY 1",
		"SELECT a AS x, a FROM g GROUP BY x",
		"SELECT a, CASE WHEN a > 0 THEN 1 ELSE 2 END FROM t GROUP BY a",
	}
	for _, query := range accepted {
		t.Run(query, func(t *testing.T) {
			t.Parallel()
			got, err := dialect.Translate(dialect.PostgreSQL, query)
			if err != nil {
				t.Fatalf("Translate(%q) error: %v", query, err)
			}
			if got != query {
				t.Errorf("Translate(%q) = %q, want it unchanged", query, got)
			}
		})
	}

	refused := []struct {
		query  string
		column string
	}{
		{query: "SELECT a, max(b) FROM t", column: "a"},
		{query: "SELECT a, min(b) FROM t", column: "a"},
		{query: "SELECT b, count(*), a FROM g GROUP BY 1", column: "a"},
		{query: "SELECT a, CASE sum(b) WHEN 1 THEN 'x' END FROM t", column: "a"},
		{query: "SELECT a, CASE WHEN a > 0 THEN 1 ELSE sum(b) END FROM t", column: "a"},
		{query: "SELECT a, coalesce(sum(b), 0) FROM t", column: "a"},
	}
	for _, tt := range refused {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			_, err := dialect.Translate(dialect.PostgreSQL, tt.query)
			if !errors.Is(err, dialect.ErrUnsupportedSyntax) {
				t.Fatalf("Translate(%q) error = %v, want ErrUnsupportedSyntax", tt.query, err)
			}
			if want := tt.column + " is neither grouped nor aggregated"; !strings.Contains(err.Error(), want) {
				t.Errorf("Translate(%q) error = %v, want it to contain %q", tt.query, err, want)
			}
		})
	}
}

// TestCallShapeRefusals pins the refusals of a call with the wrong number or
// kind of arguments, including the count the message spells, and of a function
// name qualified in a dialect that has no such prefix.
func TestCallShapeRefusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		dialect dialect.Dialect
		query   string
		want    string
	}{
		{dialect.MySQL, "SELECT ROUND() FROM t", "ROUND takes a value and an optional number of decimal places"},
		{dialect.MySQL, "SELECT ROUND(a, b, c) FROM t", "ROUND takes a value and an optional number of decimal places"},
		{dialect.GoogleSQL, "SELECT DATE_DIFF(d, e) FROM t", "DATE_DIFF takes two values and a unit"},
		{dialect.MySQL, "SELECT DATE_ADD(d, 1) FROM t", "DATE_ADD takes an INTERVAL"},
		{dialect.MySQL, "SELECT DATE_SUB(d, 1) FROM t", "DATE_SUB takes an INTERVAL"},
		{dialect.PostgreSQL, `SELECT jsonb_extract_path('{"a":1}') AS x`, "JSONB_EXTRACT_PATH takes a document and at least one path element"},
		{dialect.MySQL, "SELECT SAFE.LOG(10, 2) AS x", "a qualified function name is not supported"},
		{dialect.PostgreSQL, "SELECT upper() FROM t", "UPPER takes 1 argument and the call has 0"},
		{dialect.PostgreSQL, "SELECT upper(a, b) FROM t", "UPPER takes 1 argument and the call has 2"},
		{dialect.PostgreSQL, "SELECT count(a, b) FROM t", "COUNT takes 0 or 1 arguments and the call has 2"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			_, err := dialect.Translate(tt.dialect, tt.query)
			if !errors.Is(err, dialect.ErrUnsupportedSyntax) {
				t.Fatalf("Translate(%q) error = %v, want ErrUnsupportedSyntax", tt.query, err)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Translate(%q) error = %v, want it to contain %q", tt.query, err, tt.want)
			}
		})
	}
}
