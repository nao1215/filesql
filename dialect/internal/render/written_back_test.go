package render_test

import (
	"testing"

	"github.com/nao1215/filesql/dialect/internal/dialects"
	"github.com/nao1215/filesql/dialect/internal/parser"
	"github.com/nao1215/filesql/dialect/internal/render"
)

// TestRenderWritesEveryClauseBack pins the text the renderer writes for each
// clause it knows. Rendering twice and comparing, as the reparse test does,
// cannot see a clause that is dropped both times, so each query here is held to
// an exact rendering: the input itself where SQLite spells it the same way.
func TestRenderWritesEveryClauseBack(t *testing.T) {
	t.Parallel()

	tests := []struct {
		dialect dialects.Dialect
		query   string
		want    string // empty when the rendering is the query itself
	}{
		{dialects.PostgreSQL, "INSERT INTO t AS x (a, b) VALUES (1, 2), (3, 4)", ""},
		{dialects.PostgreSQL, "INSERT INTO t AS x (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = 2, b = 3 WHERE x.a > 1", ""},
		{dialects.PostgreSQL, "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET (a, b) = (2, 3)", ""},
		{dialects.PostgreSQL, "UPDATE t AS x SET a = 1, b = 2 FROM u WHERE x.a = u.a", ""},
		{dialects.MySQL, "UPDATE t SET a = 1 WHERE b = 2 ORDER BY a LIMIT 3", ""},
		{dialects.MySQL, "DELETE FROM t WHERE b = 2 ORDER BY a LIMIT 3", ""},
		{dialects.PostgreSQL, "DELETE FROM t AS x WHERE x.a = 1", ""},
		{dialects.PostgreSQL, "CREATE TABLE t (a INTEGER CONSTRAINT pk PRIMARY KEY, b TEXT CONSTRAINT nn NOT NULL)", ""},
		{dialects.PostgreSQL, "SELECT a FROM t WHERE a = 1 GROUP BY a, b HAVING count(*) > 1", ""},
		{dialects.PostgreSQL, "SELECT 1 UNION SELECT 2 UNION SELECT 3", ""},
		{dialects.PostgreSQL, "SELECT sum(a) OVER w, sum(a) OVER (w ORDER BY b) FROM t WINDOW w AS (PARTITION BY c)", ""},
		{dialects.PostgreSQL, "SELECT sum(a) OVER (PARTITION BY b, c ORDER BY d, e ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t", ""},
		{dialects.PostgreSQL, "SELECT sum(a) OVER (ORDER BY d) FROM t", ""},
		{dialects.PostgreSQL, "SELECT a FROM t ORDER BY a, b DESC LIMIT 1 OFFSET 2", ""},
		{dialects.PostgreSQL, "SELECT a FROM t LIMIT 5", ""},
		// SQLite has no OFFSET without a LIMIT in front of it.
		{dialects.PostgreSQL, "SELECT a FROM t OFFSET 2", "SELECT a FROM t LIMIT -1 OFFSET 2"},
		{dialects.PostgreSQL, "SELECT a FROM s.t AS x JOIN u ON x.a = u.a JOIN v ON v.a = u.a", ""},
		{dialects.PostgreSQL, "SELECT NOT a, -a, NOT NOT a, -(-a), -(a + 1), NOT (a = 1) FROM t", ""},
		{dialects.PostgreSQL, "SELECT (NOT a) = b FROM t", ""},
		{dialects.PostgreSQL, "SELECT a - (b - c), a - b - c, a * (b + c), (a + b) * c, a / (b / c) FROM t", ""},
		{dialects.PostgreSQL, "SELECT a FROM t WHERE (a OR b) AND c", ""},
		{dialects.PostgreSQL, "SELECT -a * b, -(a * b) FROM t", ""},
		{dialects.PostgreSQL, "SELECT a <> b, a != b FROM t", ""},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()

			stmt, err := parser.Parse(tt.dialect, tt.query)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tt.query, err)
			}
			got, err := render.Render(stmt)
			if err != nil {
				t.Fatalf("Render(%q): %v", tt.query, err)
			}
			want := tt.want
			if want == "" {
				want = tt.query
			}
			if got != want {
				t.Errorf("Render(%q)\n got: %s\nwant: %s", tt.query, got, want)
			}
		})
	}
}

// TestRenderRefusesAThreePartTableName holds the renderer to refusing a name
// SQLite cannot address rather than writing part of it.
func TestRenderRefusesAThreePartTableName(t *testing.T) {
	t.Parallel()

	stmt, err := parser.Parse(dialects.PostgreSQL, "SELECT a FROM c.s.t")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got, err := render.Render(stmt); err == nil {
		t.Errorf("Render() = %q, want an error", got)
	}
}
