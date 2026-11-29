package wire

import (
	"strings"
	"testing"
)

// widthInner is a record a tag keeps its value in, the way Originator keeps
// its name in Personal.
type widthInner struct {
	Name string
}

// widthRecord holds one formatter of every shape validateFieldWidths reads:
// one that truncates, one that keeps its value whole, one whose value sits one
// level down, one with nothing to check, and three methods named like a
// formatter that are not one.
type widthRecord struct {
	Code     string
	Whole    string
	Personal widthInner
	Empty    string
	Arg      string
	Pair     string
	Number   string
	Count    int
}

func (r *widthRecord) CodeField() string  { return r.Code[:2] }
func (r *widthRecord) WholeField() string { return r.Whole }
func (r *widthRecord) NameField() string  { return r.Personal.Name[:1] }
func (r *widthRecord) EmptyField() string { return "" }
func (r *widthRecord) CountField() string { return "1" }

// ArgField, PairField and NumberField have a formatter's name and not its
// signature, so calling them as one would panic.
func (r *widthRecord) ArgField(int) string         { return r.Arg[:1] }
func (r *widthRecord) PairField() (string, string) { return r.Pair[:1], "" }
func (r *widthRecord) NumberField() int            { return len(r.Number) }

func newWidthRecord(code string) *widthRecord {
	return &widthRecord{
		Code: code, Whole: "whole", Personal: widthInner{Name: "Ann"},
		Arg: "abc", Pair: "abc", Number: "abc", Count: 12,
	}
}

// widthMessage reaches records through a pointer, a struct held by value and
// a slice, the three ways a Fedwire message holds its tags.
type widthMessage struct {
	Head  *widthRecord
	Body  widthRecord
	Items []*widthRecord
	Note  *string
	Skip  *widthRecord
	// inner is unexported, so the walk does not reach it.
	inner *widthRecord
}

// TestValidateFieldWidthsReportsTruncationWhereverItSits pins the checks the
// width validation runs on every record a message reaches: a formatter that
// cuts its value short is reported with the path to it and both lengths, one
// that keeps its value whole or has none is not, and a method that only has a
// formatter's name is not called.
func TestValidateFieldWidthsReportsTruncationWhereverItSits(t *testing.T) {
	t.Parallel()

	note := "note"
	message := &widthMessage{
		Head:  newWidthRecord("HEAD"),
		Body:  *newWidthRecord("BODY"),
		Items: []*widthRecord{newWidthRecord("ITEM")},
		Note:  &note,
		inner: newWidthRecord("HIDDEN"),
	}
	err := validateFieldWidths(message)
	if err == nil {
		t.Fatal("validateFieldWidths() = nil, want the truncated fields reported")
	}
	got := err.Error()
	for _, want := range []string{
		`Head.Code is 4 characters, but the Fedwire record holds 2: "HEAD" would be written as "HE"`,
		`Head.Name is 3 characters, but the Fedwire record holds 1: "Ann" would be written as "A"`,
		`Body.Code is 4 characters, but the Fedwire record holds 2: "BODY" would be written as "BO"`,
		`Items[0].Code is 4 characters, but the Fedwire record holds 2: "ITEM" would be written as "IT"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("validateFieldWidths() = %q, want it to contain %q", got, want)
		}
	}
	for _, unwanted := range []string{"Whole", "Empty", "Count", "Arg", "Pair", "Number", "HIDDEN"} {
		if strings.Contains(got, unwanted) {
			t.Errorf("validateFieldWidths() = %q, want nothing about %s", got, unwanted)
		}
	}
	if lines := strings.Count(got, "\n") + 1; lines != 6 {
		t.Errorf("validateFieldWidths() reported %d fields, want 6:\n%s", lines, got)
	}
}
