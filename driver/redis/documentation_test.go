package redis

import (
	"os"
	"strings"
	"testing"
)

// TestTheDocumentationCountsTheProbeAnswersTheCodeHas is a number in the
// package documentation held to the code it counts.
//
// It once said three while there were four, which is the ordinary way
// documentation goes wrong: a fourth answer was added because an operator whose
// access control list refuses a diagnostic needs different advice from one who
// never probed, the refusals were written, and the sentence that counts them was
// not. the driver report's fourteenth item is decided by reading this file, so a number
// in it that nobody checks is a number that will be wrong again.
//
// The count is taken from the outcomes rather than from the constants, because
// what a caller experiences is the refusals: four answers that produced three
// distinct outcomes would be a driver with a distinction it does not make.
func TestTheDocumentationCountsTheProbeAnswersTheCodeHas(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	outcomes := map[string]bool{}
	for _, answer := range []casAnswer{casAnswerUnknown, casAnswerYes, casAnswerNo, casAnswerDenied, casAnswerOutdated} {
		store.cfg.CAS = CASFunction
		store.casProbe.setFunctionAnswer(answer)
		_, err := newCASStrategy(store)
		if err == nil {
			outcomes["the mode opens"] = true
			continue
		}
		outcomes[err.Error()] = true
	}
	if len(outcomes) != 5 {
		t.Fatalf("the five probe answers produce %d distinct outcomes, so one of them is a distinction this driver does not make: %v",
			len(outcomes), outcomes)
	}

	stated, ok := numberBefore(t, "answers are possible")
	if !ok {
		t.Fatal("the package documentation no longer says how many answers a diagnostic can have, and item 14 is decided by reading it")
	}
	if want := numberWord(len(outcomes)); stated != want {
		t.Errorf("the documentation says %s answers are possible and the code has %d, which is %s", stated, len(outcomes), want)
	}
}

// numberBefore returns the word immediately before a phrase in the package
// documentation.
func numberBefore(tb testing.TB, phrase string) (string, bool) {
	tb.Helper()
	return numberBeforeIn(tb, "doc.go", phrase)
}

// numberBeforeIn returns the word immediately before a phrase in a file.
func numberBeforeIn(tb testing.TB, path, phrase string) (string, bool) {
	tb.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("reading %s: %v", path, err)
	}
	// A comment is rewrapped by gofmt, so the phrase can be split across
	// lines with a comment marker in the middle of it. Reading it as one run of
	// words is what makes this survive a rewrap.
	text := strings.Join(strings.Fields(strings.ReplaceAll(string(data), "//", " ")), " ")
	before, _, found := strings.Cut(text, phrase)
	if !found {
		return "", false
	}
	words := strings.Fields(before)
	if len(words) == 0 {
		return "", false
	}
	return strings.ToLower(words[len(words)-1]), true
}

// numberWord spells a small number the way the documentation does.
func numberWord(n int) string {
	words := []string{"no", "one", "two", "three", "four", "five", "six", "seven", "eight"}
	if n < 0 || n >= len(words) {
		return itoa(uint64(n))
	}
	return words[n]
}

// TestEveryConstructorIsInThePackageDocumentation holds the documentation to
// the ways a caller can open a store.
//
// This driver has five, because the capabilities that depend on the server or
// on a strategy are separate stores rather than flags: a caller who reads the
// package documentation and finds four of them has no way to discover the
// fifth, and a constructor nobody can find is a capability nobody has.
func TestEveryConstructorIsInThePackageDocumentation(t *testing.T) {
	data, err := os.ReadFile("doc.go")
	if err != nil {
		t.Fatalf("reading the package documentation: %v", err)
	}
	text := string(data)
	for _, constructor := range []string{"Open", "New", "OpenCAS", "NewCAS", "OpenWatching", "NewWatching"} {
		if !strings.Contains(text, "["+constructor+"]") {
			t.Errorf("the package documentation does not link [%s], so a caller reading it cannot find that store", constructor)
		}
	}
}

// TestTheMappingCountsTheWatchRefusalsTheCodeHas is the same rule for the same
// kind of sentence, one document along.
//
// The mapping document tells an operator what to do about a store that would
// not open, and it does that by counting: four refusals, four things to do. A
// count like that is wrong the moment a fifth case is added and nobody rereads
// the paragraph, which is how the package documentation came to say three when
// there were four.
func TestTheMappingCountsTheWatchRefusalsTheCodeHas(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.open(t)

	refusals := map[string]bool{}
	for _, answer := range []struct {
		state   notifyState
		classes notifyClasses
	}{
		{notifyUnasked, 0},
		{notifyRefused, 0},
		{notifyUnreadable, 0},
		// Answered, and what it answered is not enough to deliver anything.
		{notifyAnswered, notifyKeyspace},
		// Answered with enough, which is the outcome that is not a refusal.
		{notifyAnswered, notifyKeyspace | notifyString},
	} {
		store.notify.record(answer.state, answer.classes)
		watching, err := watchingStoreFor(store)
		if err == nil {
			if watching == nil {
				t.Fatal("a store was neither built nor refused")
			}
			continue
		}
		refusals[err.Error()] = true
	}
	if len(refusals) != 4 {
		t.Fatalf("the four answers a caller can get produce %d distinct refusals: %v", len(refusals), refusals)
	}

	stated, ok := numberBeforeIn(t, "MAPPING.md", "different refusals")
	if !ok {
		t.Fatal("the mapping document no longer counts the refusals, and an operator reads it to find out what to do")
	}
	if want := numberWord(len(refusals)); stated != want {
		t.Errorf("the document says there are %s different refusals and the code has %d, which is %s", stated, len(refusals), want)
	}
}
