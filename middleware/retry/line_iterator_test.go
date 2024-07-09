package retry

import (
	"reflect"
	"strings"
	"testing"
)

// compatLines retains terminating newlines and omits a trailing empty item,
// the shape the package's tests rely on.
func compatLines(s string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for len(s) > 0 {
			line := s
			if at := strings.IndexByte(s, '\n'); at >= 0 {
				line, s = s[:at+1], s[at+1:]
			} else {
				s = ""
			}
			if !yield(line) {
				return
			}
		}
	}
}

// The helper is single-use: a consumed iterator yields nothing more, keeps
// terminators and stops at a false yield.
func TestCompatLines(t *testing.T) {
	cases := []struct {
		input string
		want  []string
	}{
		{"", nil}, {"a", []string{"a"}}, {"a\n", []string{"a\n"}},
		{"a\nb", []string{"a\n", "b"}}, {"\n\n", []string{"\n", "\n"}},
		{"a\r\nb\n", []string{"a\r\n", "b\n"}},
	}
	for _, c := range cases {
		var got []string
		seq := compatLines(c.input)
		seq(func(line string) bool { got = append(got, line); return true })
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("lines(%q)=%q, want %q", c.input, got, c.want)
		}
		again := 0
		seq(func(string) bool { again++; return true })
		if again != 0 {
			t.Errorf("a consumed iterator yielded %d more lines", again)
		}
	}
	calls := 0
	compatLines("a\nb\nc")(func(string) bool { calls++; return false })
	if calls != 1 {
		t.Errorf("early stop yielded %d lines", calls)
	}
}
