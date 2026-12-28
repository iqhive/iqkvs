package machine_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/machine"
)

// fill sets every field v has, so that a field added later is one the test
// below asks about without being told of it.
func fill(t *testing.T, v reflect.Value) {
	t.Helper()
	switch v.Kind() {
	case reflect.Struct:
		for _, field := range v.Fields() {
			fill(t, field)
		}
	case reflect.String:
		v.SetString("filled")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int64:
		v.SetInt(7)
	default:
		t.Fatalf("a profile holds a %s, which this test cannot fill", v.Kind())
	}
}

func fieldsOf(t *testing.T, p machine.Profile) map[string]any {
	t.Helper()
	raw, err := p.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

// What a run publishes about its machine is a list somebody decided on.
func TestAPublicProfileKeepsOnlyWhatMayBePublished(t *testing.T) {
	var whole machine.Profile
	fill(t, reflect.ValueOf(&whole).Elem())
	allowed := map[string]bool{
		"name": true, "role": true, "provisional": true, "caveat": true,
		"status": true, "shared_host": true, "go": true, "collected": true,
	}
	kept := fieldsOf(t, machine.Public(whole))
	for field := range fieldsOf(t, whole) {
		if _, published := kept[field]; published != allowed[field] {
			t.Errorf("%q: published %v, want %v", field, published, allowed[field])
		}
	}
	for field := range kept {
		if !allowed[field] {
			t.Errorf("%q is published and is not a field that may be", field)
		}
	}
}

// The names of the programs a run shared its machine with are published by
// nothing, whichever processors the run is judged on.
func TestAWindowDoesNotNameTheNeighbours(t *testing.T) {
	neighbours := []machine.Neighbour{{Command: "someoneelse", CPU: 240}}
	job := &machine.JobLoad{CPUs: "0-23", Count: 24, Measured: true}
	for _, c := range []struct {
		name string
		job  *machine.JobLoad
	}{{"the whole machine", nil}, {"a job's processors", job}} {
		t.Run(c.name, func(t *testing.T) {
			load := machine.Load{CPUs: 64, Busy: 60, Other: 60, Neighbours: neighbours, Job: c.job}
			raw, err := json.Marshal(machine.NewWindowAt(load, load, harness.MaxProcs))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "someoneelse") {
				t.Errorf("the record names a neighbour: %s", raw)
			}
			if !strings.Contains(string(raw), `"busy_cpus":60`) {
				t.Errorf("the record lost how busy the neighbours were: %s", raw)
			}
			if !strings.Contains(load.Describe(), "someoneelse") {
				t.Errorf("the log no longer names the neighbour: %s", load.Describe())
			}
		})
	}
}
