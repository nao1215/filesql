package lower

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/nao1215/filesql/dialect/internal/ast"
	"github.com/nao1215/filesql/dialect/internal/dialects"
)

// mysqlRules lowers MySQL's meaning onto SQLite's. Where MySQL computes
// something SQLite computes differently -- division, the remainder, case
// folding, the shifts -- the operator becomes a call to a helper rather than
// SQLite's own operator, because the operator would answer a different number.
type mysqlRules struct{ baseRules }

func (*mysqlRules) Dialect() dialects.Dialect { return dialects.MySQL }

// Pre catches the calls that have to be read before their arguments are
// lowered. CONVERT writes a type where an argument goes, and lowering it as an
// expression turns CHAR(3) into a call to the CHAR helper.
func (r *mysqlRules) Pre(e ast.Expr) (ast.Expr, bool, error) {
	// A hexadecimal literal is a number where it stands beside an arithmetic
	// or a bitwise operator and a byte string everywhere else, and only the
	// unlowered node still says which of the two this one is.
	if err := numericHexOperands(e); err != nil {
		return nil, false, err
	}
	call, ok := e.(*ast.FuncCall)
	if !ok || callName(call) != fnNameConvert || call.Syntax == ast.CallConvertUsing {
		return e, false, nil
	}
	replaced, err := mysqlConvert(call)
	if err != nil {
		return nil, false, err
	}
	return replaced, replaced != ast.Expr(call), nil
}

func (r *mysqlRules) Binary(b *ast.BinaryExpr) (ast.Expr, error) {
	switch b.Op {
	case ast.Div:
		// MySQL's "/" is floating-point division, so 5/2 is 2.5 rather than the
		// 2 SQLite gives for two integers.
		return helper("mysql_divide", b.Span, b.Left, b.Right), nil
	case ast.Mod:
		// SQLite truncates both operands to integers before taking the
		// remainder, so "7 % 2.5" answered 1 where MySQL answers 2.0.
		return helper("mysql_mod", b.Span, b.Left, b.Right), nil
	case ast.IntDiv:
		// DIV divides the way MySQL's "/" divides and truncates the quotient,
		// which is not what SQLite's integer division does with two integers.
		return &ast.CastExpr{
			Expr: helper("mysql_divide", b.Span, b.Left, b.Right),
			Type: ast.TypeName{Name: typeNameInteger, Written: typeNameInteger, Span: b.Span},
			Span: b.Span,
		}, nil
	case ast.BitXor:
		// A bitwise XOR, which SQLite has no operator for. Writing it as
		// (a|b)&~(a&b) would evaluate each operand twice.
		return helper("mysql_bit_xor", b.Span, b.Left, b.Right), nil
	case ast.BitAnd:
		// MySQL applies these bytewise to a binary string, where SQLite reads a
		// BLOB in an arithmetic context as the integer 0.
		return helper("mysql_bit_and", b.Span, b.Left, b.Right), nil
	case ast.BitOr:
		return helper("mysql_bit_or", b.Span, b.Left, b.Right), nil
	case ast.ShiftLeft:
		// MySQL shifts an unsigned 64-bit value where SQLite shifts a signed
		// one, so ">>" brought the sign bit down instead of zeros.
		return helper("mysql_shift_left", b.Span, b.Left, b.Right), nil
	case ast.ShiftRight:
		return helper("mysql_shift_right", b.Span, b.Left, b.Right), nil
	case ast.Xor:
		// XOR sits between OR and AND, so its operands are whole
		// AND-expressions rather than the primaries a rewrite can pick out.
		return nil, unsupported(b.Span,
			"XOR is not supported: SQLite has no operator with its precedence; write (a AND NOT b) OR (NOT a AND b)")
	case ast.NullSafeEq:
		return &ast.IsExpr{Expr: b.Left, Right: b.Right, Span: b.Span}, nil
	case ast.Like, ast.NotLike:
		// MySQL's LIKE escapes with a backslash unless an ESCAPE clause says
		// otherwise, and its default collation folds case beyond ASCII.
		return likeHelper(b, "like_insensitive")
	case ast.Regexp, ast.NotRegexp:
		return regexpHelper(b, "mysql_regexp")
	case ast.SoundsLike:
		// "a SOUNDS LIKE b" is SOUNDEX(a) = SOUNDEX(b), which is what MySQL
		// documents it as.
		return binary(
			helper("mysql_soundex", b.Span, b.Left),
			ast.Eq,
			helper("mysql_soundex", b.Span, b.Right),
			b.Span,
		), nil
	case ast.MemberOf:
		return nil, unsupported(b.Span,
			"MEMBER OF is not supported; test membership with json_each in a subquery")
	case ast.Add, ast.Sub:
		return mysqlDateArithmetic(b)
	}
	return b, nil
}

// mysqlDateArithmetic turns "x + INTERVAL n unit" into the helper that adds a
// duration, which is the operator spelling of DATE_ADD.
func mysqlDateArithmetic(b *ast.BinaryExpr) (ast.Expr, error) {
	sign := "+"
	if b.Op == ast.Sub {
		sign = "-"
	}
	if iv, ok := b.Right.(*ast.IntervalExpr); ok {
		return intervalAdd(fnNameMySQLIntervalAdd, b.Left, iv, sign, b.Span)
	}
	// "INTERVAL n unit + x" is the same sum written the other way round, which
	// MySQL accepts for addition only.
	if iv, ok := b.Left.(*ast.IntervalExpr); ok && b.Op == ast.Add {
		return intervalAdd(fnNameMySQLIntervalAdd, b.Right, iv, "+", b.Span)
	}
	return b, nil
}

// The two names the interval helper answers to. They run the same arithmetic
// and differ in how they write a fraction of a second: MySQL writes all six
// digits of one and GoogleSQL writes the significant ones, and the dialect is
// known here rather than where the helper runs.
const (
	fnNameIntervalAdd      = "interval_add"
	fnNameMySQLIntervalAdd = "mysql_interval_add"
)

// intervalAdd builds the call that adds a duration to a datetime. A compound
// MySQL unit carries several fields in one value and reaches a helper of its
// own; a unit no helper knows is refused rather than passed on, because the
// helper would answer NULL and a NULL cannot be told from one in the data.
func intervalAdd(name string, value ast.Expr, iv *ast.IntervalExpr, sign string, span ast.Span) (ast.Expr, error) {
	amount := iv.Value
	if sign == "-" {
		// Negate the whole amount, which may be an expression rather than a
		// literal: MySQL accepts DATE_SUB(d, INTERVAL n DAY) with a column n.
		amount = &ast.UnaryExpr{Op: ast.UnaryMinus, Expr: paren(amount), Span: span}
	}
	if mysqlCompositeUnits[strings.ToUpper(iv.Unit)] {
		// A compound value carries its fields in one string, so the direction is
		// a separate argument rather than a negation of the amount. The helper
		// reads the minus of the value itself.
		direction := int64(1)
		if sign == "-" {
			direction = -1
		}
		return helper("mysql_interval_compound", span, value, iv.Value,
			text(strings.ToLower(iv.Unit), span), number(direction, span)), nil
	}
	unit, ok := intervalUnitName(iv.Unit)
	if !ok {
		return nil, unsupported(span, "%s is not an interval unit this package knows", iv.Unit)
	}
	return helper(name, span, value, amount, text(unit, span)), nil
}

func (r *mysqlRules) Unary(u *ast.UnaryExpr) (ast.Expr, error) {
	if u.Op == ast.UnaryBitNot {
		// MySQL complements a binary string byte by byte, where SQLite reads a
		// BLOB as the integer 0 and answers the complement of that.
		return helper("mysql_bit_not", u.Span, u.Expr), nil
	}
	return u, nil
}

func (r *mysqlRules) Literal(lit *ast.Literal) (ast.Expr, error) {
	switch lit.Kind {
	case ast.LitHex:
		// What is left here stands where MySQL reads a hexadecimal literal as
		// its bytes; the numeric places were rewritten before the children were
		// lowered. MySQL pads an odd number of digits on the left, so 0x4 is
		// the byte 0x04.
		digits := strings.TrimPrefix(lit.Value, "0x")
		if len(digits)%2 == 1 {
			digits = "0" + digits
		}
		return &ast.Literal{Kind: ast.LitBlob, Value: strings.ToLower(digits), Span: lit.Span}, nil
	case ast.LitBit:
		return nil, unsupported(lit.Span,
			"a bit literal is not supported: MySQL reads it as a number in an arithmetic context and as bytes "+
				"elsewhere; write the decimal value")
	default:
		return lit, nil
	}
}

func (r *mysqlRules) TypedLiteral(lit *ast.TypedLiteral) (ast.Expr, error) {
	// MySQL's typed literals name the type of a string that is already written
	// the way SQLite stores it.
	return text(lit.Value, lit.Span), nil
}

func (r *mysqlRules) Cast(c *ast.CastExpr) (ast.Expr, error) {
	// A boolean is the JSON boolean rather than the number SQLite stores it as,
	// and only in JSON: MySQL casts TRUE to CHAR as "1".
	if v, ok := boolLiteral(c.Expr); ok && c.Type.Name == jsonTypeName {
		c.Expr = text(boolWord(v), c.Span)
	}
	return castHelper(dialects.MySQL, c, "mysql_cast")
}

func (r *mysqlRules) Call(call *ast.FuncCall) (ast.Expr, error) {
	jsonBooleanArguments(call)
	if lowered, ok, err := commonCall(call, "mysql"); ok || err != nil {
		return lowered, err
	}
	if err := refuseUnsupportedFunction(dialects.MySQL, call); err != nil {
		return nil, err
	}
	name := callName(call)
	switch name {
	case fnNameExtract, fnNameDatePart:
		return datePartCall(call, "mysql_date_part"), nil
	case fnNameDateAdd, "ADDDATE":
		return dateArith(fnNameMySQLIntervalAdd, call, "+")
	case fnNameDateSub, "SUBDATE":
		return dateArith(fnNameMySQLIntervalAdd, call, "-")
	case typeNameDate:
		// SQLite has a date() of its own that means something else by the
		// name: it rolls an impossible day forward, reads "now" and takes
		// modifiers. MySQL's takes one value and reads it the way the rest of
		// the date helpers here read it.
		return rename(call, "mysql_date"), nil
	case "VALUES":
		// MySQL names the row an INSERT would have written with VALUES(col),
		// and only inside ON DUPLICATE KEY UPDATE, which this package already
		// translates into ON CONFLICT DO UPDATE. SQLite names the same row
		// "excluded", so the call becomes excluded.col. Written anywhere else
		// it is an error in both, MySQL by its grammar and SQLite by there
		// being no such row.
		return upsertExcluded(call)
	case "TIMESTAMPADD":
		return timestampAdd(fnNameMySQLIntervalAdd, call)
	case "TIMESTAMPDIFF":
		return timestampDiff(call)
	case "GROUP_CONCAT":
		return groupConcat(mysqlTextArgs(call))
	case "TIMEDIFF":
		// SQLite has its own timediff() since 3.43, which answers in SQLite's
		// interval spelling; MySQL's answers a TIME.
		return rename(call, "mysql_timediff"), nil
	case "WEEK", "WEEKOFYEAR", "YEARWEEK":
		// MySQL numbers weeks its own way, by a mode that decides which day
		// starts a week and which week is week 1.
		return rename(call, "mysql_"+strings.ToLower(name)), nil
	case fnNamePosition, "LOCATE", fnNameInstr:
		return mysqlPosition(call)
	case fnNameSubstring, fnNameSubstr, "MID":
		return rename(call, "mysql_substr"), nil
	case "GREATEST", "LEAST", "LEFT", "RIGHT", fnNameLpad, fnNameRpad:
		return rename(call, "mysql_"+strings.ToLower(name)), nil
	case "JSON_TYPE":
		return rename(call, "mysql_json_type"), nil
	case typeNameTimestamp:
		return rename(call, "mysql_timestamp"), nil
	case typeNameTime:
		return rename(call, "mysql_time_of_day"), nil
	case "CEIL", "CEILING", "FLOOR", "SIGN", "SQRT", "EXP", "LN", "LOG2", "LOG10":
		return rename(call, mysqlMathHelper(name)), nil
	case typeNameInterval:
		return rename(call, "mysql_interval"), nil
	case fnNameReplace:
		// SQLite answers the subject for an empty search string without looking
		// at the replacement, so a NULL replacement did not reach the result.
		return rename(call, "dialect_replace"), nil
	case typeNameChar:
		return mysqlChar(call)
	case fnNameConvert:
		return mysqlConvert(call)
	case typeNameBinary:
		// MySQL writes its cast to a byte string two ways, "BINARY x" and
		// "BINARY(x)", and only the operator was lowered: the call reached
		// SQLite, which has no BINARY, and the caller was told the spelling
		// MySQL documents does not exist.
		if len(call.Args) != 1 {
			return nil, unsupported(call.Span, "BINARY takes one value, written BINARY x or BINARY(x)")
		}
		return castHelper(dialects.MySQL, &ast.CastExpr{
			Expr: call.Args[0],
			Type: ast.TypeName{Name: typeNameBinary},
			Span: call.Span,
		}, "mysql_cast")
	case "SOUNDEX":
		return rename(call, "mysql_soundex"), nil
	case "NULLIF":
		// SQLite's own compares by storage class, so a string is never equal to
		// a number there and NULLIF('abc', 0) answers the string where MySQL
		// answers NULL.
		return rename(call, "mysql_nullif"), nil
	case fnNameRound:
		return roundEven(mysqlNumberArgs(call, 0))
	case "TRUNCATE":
		// SQLite spells this the same way and answers the same thing, so only
		// the conversion in front of it differs.
		return mysqlNumberArgs(call), nil
	case "POW", "POWER":
		// MySQL refuses a result outside the range of a double where SQLite
		// answers an infinity.
		return rename(mysqlNumberArgs(call), "mysql_pow"), nil
	case fnNameMod:
		return rename(call, "mysql_mod"), nil
	case "LENGTH", "OCTET_LENGTH":
		return rename(mysqlTextArgs(call, 0), "octet_length"), nil
	case fnNameCharLength, fnNameCharLen:
		return rename(mysqlTextArgs(call, 0), "length"), nil
	case "CONCAT_WS", "LTRIM", "RTRIM":
		// SQLite spells these the same way and answers the same thing, so only
		// the conversion in front of them differs.
		return mysqlTextArgs(call), nil
	case fnNameLog:
		if len(call.Args) == 1 {
			return rename(call, "ln"), nil
		}
		return call, nil
	case fnNameFormat:
		if len(call.Args) > 2 {
			return nil, unsupported(call.Span,
				"FORMAT takes a value and a number of decimal places; its locale argument is not supported")
		}
		return rename(call, "mysql_format"), nil
	case "REGEXP_REPLACE":
		return rename(call, "mysql_regexp_replace"), nil
	case "IS_UUID":
		return rename(call, "is_uuid"), nil
	case "JSON_ARRAY_APPEND":
		return mysqlJSONArrayAppend(call)
	case "JSON_VALUE":
		// SQLite's json_extract unquotes a scalar, which is what JSON_VALUE
		// answers where JSON_EXTRACT keeps the quotes.
		return rename(call, "json_extract"), nil
	case "JSON_MERGE_PATCH":
		// SQLite's json_patch is the same merge and takes two documents, where
		// MySQL folds any number of them left to right.
		if len(call.Args) != 2 {
			return nil, unsupported(call.Span,
				"JSON_MERGE_PATCH is supported for two documents; SQLite's json_patch merges two at a time")
		}
		return rename(call, "json_patch"), nil
	case "ORD", "HEX", "QUOTE", "ASCII", "UNHEX", "INSERT":
		return rename(call, "mysql_"+strings.ToLower(name)), nil
	case "ISNULL":
		if len(call.Args) != 1 {
			return call, nil
		}
		return paren(isNull(call.Args[0], false, call.Span)), nil
	case "ATAN":
		if len(call.Args) == 2 {
			return rename(call, "atan2"), nil
		}
		return call, nil
	case fnNameConcat:
		// MySQL's CONCAT is NULL when any argument is; SQLite's concat() skips
		// a NULL argument instead.
		return rename(call, "strict_concat"), nil
	case fnNameTrim:
		return mysqlTrim(call)
	case fnNameUpper, "UCASE":
		return rename(call, "unicode_upper"), nil
	case fnNameLower, "LCASE":
		return rename(call, "unicode_lower"), nil
	}
	return call, nil
}

// mysqlMathHelper names the helper for a numeric function whose MySQL reading
// of its argument differs from SQLite's.
func mysqlMathHelper(name string) string {
	if name == "CEILING" {
		// The two spellings are one function.
		name = "CEIL"
	}
	return "mysql_" + strings.ToLower(name)
}

// mysqlPosition normalizes the three spellings of "where does a substring
// start": POSITION(a IN b), LOCATE(a, b[, n]) and INSTR(b, a).
func mysqlPosition(call *ast.FuncCall) (ast.Expr, error) {
	// Every spelling reaches this package's own locate(), which writes the
	// needle first, reads a REAL the way MySQL does and folds case the way
	// MySQL's default collation does. SQLite's own instr() does none of the
	// three, so a needle differing only in case was not found.
	switch callName(call) {
	case fnNamePosition:
		if call.Syntax == ast.CallPositionIn && len(call.Args) == 2 {
			return rename(mysqlTextArgs(call, 0, 1), "locate"), nil
		}
		return position(mysqlTextArgs(call, 0, 1))
	case "LOCATE":
		return rename(mysqlTextArgs(call, 0, 1), "locate"), nil
	default:
		// INSTR writes the haystack first, which is the other order.
		if len(call.Args) == 2 {
			call.Args[0], call.Args[1] = call.Args[1], call.Args[0]
		}
		return rename(mysqlTextArgs(call, 0, 1), "locate"), nil
	}
}

// mysqlText wraps an argument this dialect reads as text in the conversion that
// writes a REAL the way MySQL writes one. It is needed only where the call
// stays on a function SQLite answers itself: SQLite converts a REAL to text
// with its own rules, so trim() over a column holding 1e15 would answer
// "1000000000000000.0" where MySQL answers "1e15". A string literal is already
// text and is left alone, so the translated SQL carries the call only where the
// value could be a number.
func mysqlText(e ast.Expr) ast.Expr {
	if _, ok := literalText(e); ok {
		return e
	}
	return helper("mysql_text", e.At(), e)
}

// mysqlNumber wraps an argument this dialect reads as a number in the
// conversion that reads one the way MySQL does. It is the counterpart of
// mysqlText and is needed for the same reason: where a call stays on a function
// SQLite or this package answers for every dialect, a string that spells no
// number reaches it as no number at all and the call answers NULL, where MySQL
// reads such a string as zero. A numeric literal is already a number and is
// left alone.
func mysqlNumber(e ast.Expr) ast.Expr {
	if lit, ok := e.(*ast.Literal); ok && lit.Kind == ast.LitNumber {
		return e
	}
	return helper("mysql_number", e.At(), e)
}

// mysqlNumberArgs wraps the arguments at the given positions, or every argument
// when none are named.
func mysqlNumberArgs(call *ast.FuncCall, positions ...int) *ast.FuncCall {
	if len(positions) == 0 {
		for i, arg := range call.Args {
			call.Args[i] = mysqlNumber(arg)
		}
		return call
	}
	for _, i := range positions {
		if i >= 0 && i < len(call.Args) {
			call.Args[i] = mysqlNumber(call.Args[i])
		}
	}
	return call
}

// mysqlTextArgs wraps the arguments at the given positions, or every argument
// when none are named.
func mysqlTextArgs(call *ast.FuncCall, positions ...int) *ast.FuncCall {
	if len(positions) == 0 {
		for i, arg := range call.Args {
			call.Args[i] = mysqlText(arg)
		}
		return call
	}
	for _, i := range positions {
		if i >= 0 && i < len(call.Args) {
			call.Args[i] = mysqlText(call.Args[i])
		}
	}
	return call
}

// mysqlTrim reads the SQL-standard TRIM into the SQLite function that trims the
// same side. SQLite reads the second argument as a set of characters and MySQL
// as one string to remove, which are the same thing for a single character. Any
// other operand goes to a helper that removes the string.
func mysqlTrim(call *ast.FuncCall) (ast.Expr, error) {
	if len(call.Args) == 2 {
		if remove, ok := literalText(call.Args[1]); !ok || utf8.RuneCountInString(remove) != 1 {
			switch call.Syntax {
			case ast.CallTrimLeading:
				return rename(call, "mysql_trim_leading"), nil
			case ast.CallTrimTrailing:
				return rename(call, "mysql_trim_trailing"), nil
			default:
				return rename(call, "mysql_trim_both"), nil
			}
		}
	}
	switch call.Syntax {
	case ast.CallTrimLeading:
		return rename(mysqlTextArgs(call), "ltrim"), nil
	case ast.CallTrimTrailing:
		return rename(mysqlTextArgs(call), "rtrim"), nil
	case ast.CallTrimBoth:
		return rename(mysqlTextArgs(call), "trim"), nil
	default:
		return mysqlTextArgs(call), nil
	}
}

// mysqlChar builds bytes from code points, and refuses a charset whose bytes
// would differ from UTF-8.
func mysqlChar(call *ast.FuncCall) (ast.Expr, error) {
	if call.Syntax == ast.CallCharUsing {
		charset, _ := literalText(call.Args[len(call.Args)-1])
		if !utf8CharsetName(charset) {
			return nil, unsupported(call.Span,
				"CHAR ... USING %s is not supported; SQLite holds text as UTF-8", charset)
		}
		call.Args = call.Args[:len(call.Args)-1]
	}
	return rename(call, "mysql_char"), nil
}

// mysqlConvert is MySQL's other spelling of a cast, and of a charset
// conversion.
func mysqlConvert(call *ast.FuncCall) (ast.Expr, error) {
	if call.Syntax == ast.CallConvertUsing {
		charset, _ := literalText(call.Args[len(call.Args)-1])
		if !utf8CharsetName(charset) {
			return nil, unsupported(call.Span,
				"CONVERT ... USING %s is not supported; SQLite holds text as UTF-8", charset)
		}
		return paren(call.Args[0]), nil
	}
	if len(call.Args) != 2 {
		// MySQL takes CONVERT(value, type) or CONVERT(value USING charset) and
		// nothing else, so a call of any other shape is a query MySQL refuses
		// too. Leaving it alone sent the name to a SQLite that has no CONVERT.
		return nil, unsupported(call.Span,
			fnNameConvert+" takes a value and a type, written CONVERT(value, type) or CONVERT(value USING charset)")
	}
	// The target is a type written where an argument goes, so the parser read
	// it as a name, or as a call when it carries a length.
	target, ok := typeArgumentText(call.Args[1])
	if !ok {
		return call, nil
	}
	// CONVERT is the cast by another spelling, so a hexadecimal literal
	// standing where it converts to a number is read as one, as it is under
	// CAST. The rewrite has already happened by the time Pre is offered the
	// result, which is why this asks here rather than there.
	if numericCastTargets[sqliteTypeNames[normalizeCastTarget(ast.TypeName{Name: target}).Name]] {
		converted, err := hexAsNumber(call.Args[0])
		if err != nil {
			return nil, err
		}
		call.Args[0] = converted
	}
	call.Args[1] = text(target, call.Span)
	return rename(call, "mysql_cast"), nil
}

// typeArgumentText reads a type written where an argument belongs: a bare name,
// or a name with a length in parentheses.
func typeArgumentText(e ast.Expr) (string, bool) {
	switch n := e.(type) {
	case *ast.ColumnRef:
		if len(n.Parts) == 1 {
			return strings.ToUpper(n.Parts[0].Name), true
		}
	case *ast.FuncCall:
		if len(n.Name) != 1 {
			return "", false
		}
		params := make([]string, 0, len(n.Args))
		for _, arg := range n.Args {
			lit, ok := arg.(*ast.Literal)
			if !ok || lit.Kind != ast.LitNumber {
				return "", false
			}
			params = append(params, lit.Value)
		}
		return strings.ToUpper(n.Name[0].Name) + "(" + strings.Join(params, ",") + ")", true
	}
	return "", false
}

// utf8CharsetName reports whether a charset names the encoding a string in
// SQLite already is, which is the only case where dropping the conversion
// answers what the conversion would have. utf8mb4 is that encoding. MySQL's
// utf8 and utf8mb3 are three bytes at most and cannot hold a character outside
// the basic plane, so converting an emoji to one of them is a different value
// or an error; ucs2, utf16 and utf32 change the bytes; and binary changes how
// the value compares and sorts.
func utf8CharsetName(name string) bool {
	switch strings.ToLower(name) {
	case "utf8mb4", "":
		return true
	default:
		return false
	}
}

func (r *mysqlRules) Core(core *ast.SelectCore) error {
	return coreCommon(core)
}

// numericCastTargets are the SQLite storage classes a MySQL cast to a number
// lands on, which is what makes the cast a numeric context for a hexadecimal
// literal: MySQL answers 65 for CAST(x'41' AS SIGNED), AS DECIMAL and AS
// DOUBLE alike.
var numericCastTargets = map[string]bool{ //nolint:gochecknoglobals // a fixed table
	typeNameInteger: true, typeNameNumeric: true, typeNameReal: true,
}

// numericContextOps are the operators whose operands MySQL reads as numbers, so
// a hexadecimal literal standing beside one is the number its digits spell
// rather than the bytes they name.
var numericContextOps = map[ast.BinaryOp]bool{ //nolint:gochecknoglobals // a fixed table
	ast.Add: true, ast.Sub: true, ast.Mul: true, ast.Div: true, ast.Mod: true,
	ast.IntDiv: true, ast.Power: true,
	ast.BitAnd: true, ast.BitOr: true, ast.BitXor: true,
	ast.ShiftLeft: true, ast.ShiftRight: true,
}

// numericHexOperands rewrites the hexadecimal literals of an arithmetic or
// bitwise node into the numbers MySQL reads them as, in place. It runs before
// the children are lowered, which is the only moment the literal is still
// distinguishable from the byte string it becomes.
func numericHexOperands(e ast.Expr) error {
	switch n := e.(type) {
	case *ast.BinaryExpr:
		if !numericContextOps[n.Op] {
			return nil
		}
		left, err := hexAsNumber(n.Left)
		if err != nil {
			return err
		}
		right, err := hexAsNumber(n.Right)
		if err != nil {
			return err
		}
		n.Left, n.Right = left, right
	case *ast.UnaryExpr:
		if n.Op != ast.UnaryMinus && n.Op != ast.UnaryPlus && n.Op != ast.UnaryBitNot {
			return nil
		}
		inner, err := hexAsNumber(n.Expr)
		if err != nil {
			return err
		}
		n.Expr = inner
	case *ast.CastExpr:
		// A cast to a number is a numeric context too: MySQL answers 24930 for
		// CAST(x'6162' AS UNSIGNED), where reading the operand as bytes gave
		// the 0 its leading-digit rule makes of the text "ab".
		if !numericCastTargets[sqliteTypeNames[normalizeCastTarget(n.Type).Name]] {
			return nil
		}
		inner, err := hexAsNumber(n.Expr)
		if err != nil {
			return err
		}
		n.Expr = inner
	}
	return nil
}

// hexAsNumber replaces a hexadecimal literal with the decimal one holding the
// same 64 bits. MySQL reads such a literal as an unsigned BIGINT and SQLite has
// no unsigned integer, so a literal with its top bit set becomes the negative
// number carrying those bits -- the same compromise the bitwise helpers make.
func hexAsNumber(e ast.Expr) (ast.Expr, error) {
	lit, ok := e.(*ast.Literal)
	if !ok || lit.Kind != ast.LitHex {
		return e, nil
	}
	digits := strings.TrimPrefix(lit.Value, "0x")
	n, err := strconv.ParseUint(digits, 16, 64)
	if err != nil {
		return nil, unsupported(lit.Span,
			"a hexadecimal literal of %d digits is not supported here; MySQL reads one in an arithmetic context "+
				"as an unsigned 64-bit number, and this one does not fit", len(digits))
	}
	return number(int64(n), lit.Span), nil // #nosec G115 -- the bits are the value; SQLite has no unsigned integer
}

// jsonValueArguments says which arguments of a JSON constructor are values
// rather than keys or paths: the first index one stands at, and how far apart
// they are.
var jsonValueArguments = map[string][2]int{ //nolint:gochecknoglobals // a fixed table
	"JSON_ARRAY": {0, 1}, "JSON_OBJECT": {1, 2},
	"JSON_SET": {2, 2}, "JSON_INSERT": {2, 2}, "JSON_REPLACE": {2, 2},
}

// jsonBooleanArguments rewrites a boolean literal standing where a JSON
// constructor takes a value, so the document holds the JSON boolean rather than
// the 1 SQLite stores a boolean as. SQLite's json() marks the text as JSON,
// which is what keeps it from being written as the string "true".
func jsonBooleanArguments(call *ast.FuncCall) {
	positions, ok := jsonValueArguments[callName(call)]
	if !ok {
		return
	}
	for i := positions[0]; i < len(call.Args); i += positions[1] {
		if v, isBool := boolLiteral(call.Args[i]); isBool {
			call.Args[i] = helper("json", call.Span, text(boolWord(v), call.Span))
		}
	}
}

// mysqlJSONArrayAppend lowers JSON_ARRAY_APPEND, which adds a value to the end
// of the array a path names. SQLite has no function of its own for it, but
// json_insert does it: the index "#" is one past the last element, so a path
// with "[#]" on the end appends there.
//
// The path has to be a string literal, since the "[#]" is written into it. The
// value is left alone: MySQL converts a SQL value to JSON the way SQLite's own
// json_insert does, so a string is appended as a JSON string and a number as a
// number in both.
func mysqlJSONArrayAppend(call *ast.FuncCall) (ast.Expr, error) {
	if len(call.Args) < 3 || len(call.Args)%2 == 0 {
		return nil, unsupported(call.Span,
			"JSON_ARRAY_APPEND takes a document and then a path and a value for each append")
	}
	for i := 1; i+1 < len(call.Args); i += 2 {
		path, ok := literalText(call.Args[i])
		if !ok {
			return nil, unsupported(call.Span,
				"JSON_ARRAY_APPEND is supported for a path written as a string literal")
		}
		call.Args[i] = text(path+"[#]", call.Span)
	}
	return rename(call, "json_insert"), nil
}

// upsertExcluded rewrites MySQL's VALUES(col) as SQLite's excluded.col.
func upsertExcluded(call *ast.FuncCall) (ast.Expr, error) {
	if len(call.Args) != 1 {
		return nil, unsupported(call.Span, "VALUES names one column of the row an insert would have written")
	}
	ref, ok := call.Args[0].(*ast.ColumnRef)
	if !ok || len(ref.Parts) != 1 {
		return nil, unsupported(call.Span, "VALUES names a column of the row an insert would have written")
	}
	return &ast.ColumnRef{
		Parts: []ast.Ident{{Name: "excluded"}, ref.Parts[0]},
		Span:  call.Span,
	}, nil
}
