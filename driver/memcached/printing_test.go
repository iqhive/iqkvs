package memcached

import (
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// describedAs is a value whose every verb goes through the same redaction
// [store.Format] sends its verbs through.
//
// It is the oracle the test below compares against, and it is why that test is
// not a copy of the implementation it checks. What it asserts is a routing
// claim rather than a formatting one: whatever [driverutil.FormatRedacted]
// decides a verb should print, the store prints that and not a walk of its own
// fields. The shared function has its own tests in the package that declares it.
type describedAs string

// Format sends the verb where the store sends it.
func (d describedAs) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, string(d))
}

// TestEveryVerbRendersTheDescription holds this driver's stores to describing
// themselves under every verb rather than under six of them.
//
// It exists because nothing did. A reader renamed [store.Format] away and every
// suite in this package still passed, including the driver report printing report,
// which made the comment on that method a claim about a method nothing needed.
// The comment now says what the method is actually for, and this is what fails
// when it goes: without it the verbs outside the six String and GoString answer
// print the store's descriptor, its transport, its pool and the addresses of
// what they hold, which is neither the description a caller asked for nor
// anything a log should carry.
//
// Every protocol, because the four variants are four types: the two the
// compare-and-swap pair and the meta reads add wrap the same store in another
// struct, and the shape a printer walks is not the same shape in all four.
func TestEveryVerbRendersTheDescription(t *testing.T) {
	t.Parallel()

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, protocol)
			st, err := Open(t.Context(), h.config())
			if err != nil {
				t.Fatalf("opening: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })

			described, ok := st.(fmt.Stringer)
			if !ok {
				t.Fatal("the store cannot describe itself at all, so there is nothing for the verbs to render")
			}
			oracle := describedAs(described.String())

			for _, verb := range printingVerbs() {
				got := fmt.Sprintf(verb, st)
				want := fmt.Sprintf(verb, oracle)
				if got != want {
					// The verb and the two lengths, and neither rendering.
					// This fires exactly when the store printed something
					// other than its description, and what it printed then is
					// a walk of the store: a store of this driver can be
					// holding key material, because it keeps a [*Config] and a
					// Config carries a client key. The reason such a walk does
					// not reach that key is the depth argument [store.Format]
					// states, which is an argument about the shape [Open]
					// returns rather than a guarantee this failure could rest
					// on. A test log is read by more people than a production
					// log, so the renderings are described rather than quoted
					// and the verb is what reproduces them.
					t.Errorf("the store rendered %s as %d bytes rather than as its description, which is %d bytes; neither is printed here, because a rendering that is not the description is a walk of a store that may be holding key material",
						verb, len(got), len(want))
				}
			}
		})
	}
}

// printingVerbs is every verb package fmt defines for an operand except the two
// it answers before it consults any method.
//
// It is the toolkit's own list, restated here because the toolkit does not
// export it and because a driver checking its own Format method needs the same
// list the driver report drives. %T is left out because package fmt answers
// it from the type, and %p because it answers that from the address, so neither
// reaches a Formatter and neither says anything about this method.
//
// It is a function rather than a table because this repository keeps no
// package-level state.
func printingVerbs() []string {
	verbs := []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't'}
	out := make([]string, 0, 3*len(verbs))
	for _, verb := range verbs {
		out = append(out, "%"+string(verb), "%+"+string(verb), "%#"+string(verb))
	}
	return out
}

// TestTheDescriptionIsTheWholeOfWhatAVerbPrints decides the other half of the
// claim, which is that the description is a description and not a dump.
//
// A Format method that printed the store's fields under every verb would pass
// the test above, because the oracle would be handed the same text. What makes
// that impossible is that the description comes from Config.String, and this is
// what says so: the notes the descriptor carries are the longest thing a walk of
// this store reaches, and none of them is in any rendering.
func TestTheDescriptionIsTheWholeOfWhatAVerbPrints(t *testing.T) {
	t.Parallel()
	h := newHarness(t, ProtocolMeta)
	st, err := Open(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	notes := st.Descriptor().Notes
	if len(notes) == 0 {
		t.Fatal("the descriptor carries no notes, so there is nothing here that only a walk of the store would reach")
	}
	for _, verb := range printingVerbs() {
		rendered := fmt.Sprintf(verb, st)
		for i, note := range notes {
			if strings.Contains(rendered, note) {
				t.Errorf("the store rendered %s by walking itself: descriptor note %d is in what it printed", verb, i)
			}
		}
	}
}
