package iqkvs

import (
	"reflect"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// Within has to cover every field of FeatureSet. A field added to the type and
// forgotten there would be offered by every wrapper over every store, refusing
// on each call, and nothing else in the repository would see it: the descriptor
// check compares capability bits, and one bit covers several interfaces.
//
// The list is held to the type by running it: each field is filled in on one
// side and left empty on the other, and Within must clear exactly that field.
// Reading unexported fields by reflection is allowed and setting them is not,
// so the filling is done by the package itself through FeatureSetOf over a
// store that implements everything, and the emptying by taking one field out of
// a copy with the list itself, which is what makes the count meaningful.
func TestWithinCoversEveryFeature(t *testing.T) {
	full := FeatureSetOf(everyInterface{})
	fields := goutil.TypeFor[FeatureSet]().NumField()

	present := 0
	v := reflect.ValueOf(full)

	count := fields
	for i := 0; i < count; i++ {

		if !v.Field(i).IsNil() {
			present++
		}

	}

	if present != fields {
		t.Fatalf("the store in this test implements %d of FeatureSet's %d interfaces, so the "+
			"restriction below would not be about all of them", present, fields)
	}

	table := featureFields()
	if len(table) != fields {
		t.Fatalf("featureFields has %d entries and FeatureSet has %d fields: a field nothing "+
			"restricts is offered by every wrapper over every store and refuses on every call",
			len(table), fields)
	}

	// Each restriction must clear its own field and no other, which is what
	// makes the count above more than a count.
	cleared := map[int]bool{}
	for n, field := range table {
		out := full
		field.clear(&out)
		after := reflect.ValueOf(out)
		touched := -1

		count2 := fields
		for i := 0; i < count2; i++ {

			if after.Field(i).IsNil() {
				if touched >= 0 {
					t.Fatalf("the entry for %s cleared both %s and %s", field.name, goutil.TypeFor[FeatureSet]().Field(touched).Name, goutil.TypeFor[FeatureSet]().Field(i).Name)
				}
				touched = i
			}

		}

		if touched < 0 {
			t.Fatalf("the entry for %s cleared nothing", field.name)
		}
		if name := goutil.TypeFor[FeatureSet]().Field(touched).Name; name != field.name {
			t.Errorf("the entry named %s clears %s instead", field.name, name)
		}
		if cleared[touched] {
			t.Errorf("two entries clear %s, so some other field has none", goutil.TypeFor[FeatureSet]().Field(touched).Name)
		}
		_ = n
		cleared[touched] = true
	}

	// And nothing is removed when the store beneath serves everything.
	if kept := full.Within(full, 0); !reflect.DeepEqual(kept, full) {
		t.Error("a store that serves every interface had features taken away from it")
	}
	if empty := full.Within(FeatureSet{}, 0); empty != (FeatureSet{}) {
		t.Error("a store that serves nothing left features behind")
	}
}

// everyInterface implements every optional interface a [FeatureSet] holds, by
// embedding them rather than by writing out their methods.
//
// Embedding gives the type each method set without a body, which is what this
// test needs and all it needs: nothing here calls one. Writing them out would
// be a second copy of the portable interfaces that could fall behind the first,
// which is the failure this test exists to catch in the restriction list.
//
// [ManagedStore] rather than [Store], because it embeds Store and adds Close,
// and embedding both would make Get, Set and Delete ambiguous rather than
// promoted.
type everyInterface struct {
	ManagedStore
	AppendReader
	ImmutableReader
	StringWriter
	Viewer
	TTLWriter
	Toucher
	Persister
	GetToucher
	ExpirationReader
	ConditionalWriter
	VersionedReader
	CompareAndSwapper
	ValueCompareAndSwapper
	NumericVersion
	BatchReader
	BatchWriter
	AtomicBatcher
	Scanner
	IteratorScanner
	Watcher
	Exister
	Counter
	Swapper
	Pinger
	Sizer
	Clearer
	Flusher
	Statser
	Transactor
	Imager
	PrefixDeleter
	PrefixCounter
}
