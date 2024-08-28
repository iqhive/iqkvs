package driverutil

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// borrowedSample stands in for a driver's configuration.
//
// It is a stand-in rather than a real one because what this decides is the rule
// and not one driver's list: a synthetic struct can gain a field inside a test,
// which is the case the rule exists for and which no test over a real Config
// can reach without editing that Config.
type borrowedSample struct {
	Addrs     []string
	Password  string
	Timeout   time.Duration
	Name      string
	Transport borrowedTransport
	Logger    *int
}

// borrowedTransport is the nested struct whose sub-fields the refusal must name
// one at a time. It is the shape that produced the finding: a check naming the
// struct refuses nothing under it.
type borrowedTransport struct {
	Enabled bool
	RootCA  string
	Skip    bool
}

// borrowedRead is what a store over a borrowed client reads out of the sample.
func borrowedRead() []string { return []string{"Name", "Logger"} }

// TestEveryFieldNotNamedAsReadIsRefused decides the rule the shape exists for.
func TestEveryFieldNotNamedAsReadIsRefused(t *testing.T) {
	for _, row := range []struct {
		name  string
		cfg   borrowedSample
		field string
	}{
		{"Addresses", borrowedSample{Addrs: []string{"a:1"}}, "Addrs"},
		{"Credential", borrowedSample{Password: "p"}, "Password"},
		{"Timeout", borrowedSample{Timeout: time.Second}, "Timeout"},
		{"TheNestedStructIsNamedOneFieldAtATime", borrowedSample{Transport: borrowedTransport{Enabled: true}}, "Transport.Enabled"},
		{"ANestedFieldNobodyListed", borrowedSample{Transport: borrowedTransport{RootCA: "/ca.pem"}}, "Transport.RootCA"},
		{"ANestedBoolNobodyListed", borrowedSample{Transport: borrowedTransport{Skip: true}}, "Transport.Skip"},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := RefuseUnreadFields("sample", row.cfg, borrowedRead())
			if err == nil {
				t.Fatalf("a field that reaches nothing was accepted")
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("the refusal is not a structured invalid-argument error: %v", err)
			}
			// The field's own path, because an operator reading the refusal has
			// to know which of their settings was the one being ignored.
			if !strings.Contains(err.Error(), row.field) {
				t.Errorf("the refusal does not name %s: %v", row.field, err)
			}
		})
	}
}

// TestAFieldNamedAsReadIsAccepted is the other half: a list that refused
// everything would pass the test above and be useless.
func TestAFieldNamedAsReadIsAccepted(t *testing.T) {
	logger := 1
	cfg := borrowedSample{Name: "store", Logger: &logger}
	if err := RefuseUnreadFields("sample", cfg, borrowedRead()); err != nil {
		t.Fatalf("a field the store reads was refused: %v", err)
	}
}

// TestNothingSetIsAccepted decides that the zero value passes, and that the
// three kinds with a length are judged by it.
//
// An empty slice is a caller saying nothing rather than a caller configuring a
// dial, and a refusal there would be a refusal nobody could act on.
func TestNothingSetIsAccepted(t *testing.T) {
	for _, row := range []struct {
		name string
		cfg  borrowedSample
	}{
		{"TheZeroValue", borrowedSample{}},
		{"AnEmptySlice", borrowedSample{Addrs: []string{}}},
		{"AnEmptyString", borrowedSample{Password: ""}},
		{"ANilPointer", borrowedSample{Logger: nil}},
	} {
		t.Run(row.name, func(t *testing.T) {
			if err := RefuseUnreadFields("sample", row.cfg, borrowedRead()); err != nil {
				t.Errorf("a configuration that set nothing was refused: %v", err)
			}
		})
	}
}

// borrowedGrown is the sample with one field added, which is the case the whole
// shape exists for.
//
// Nobody has edited borrowedRead to mention it, which is the point: the rule is
// that a field added later does nothing at all until somebody says it is read.
type borrowedGrown struct {
	borrowedSample
	ProxyAddr string
}

// TestAFieldAddedLaterIsRefusedWithNoListEdit is the finding's own mutation, as
// a test rather than as a scratch copy.
func TestAFieldAddedLaterIsRefusedWithNoListEdit(t *testing.T) {
	cfg := borrowedGrown{ProxyAddr: "proxy.example:6379"}
	err := RefuseUnreadFields("sample", cfg, borrowedRead())
	if err == nil {
		t.Fatal("a field added after the list was written was accepted, so the list is a list somebody has to remember")
	}
	if !strings.Contains(err.Error(), "ProxyAddr") {
		t.Errorf("the refusal does not name the new field: %v", err)
	}
}

// TestANamedStructIsAcceptedWholeis the escape the shape has to offer: a driver
// that really does read the whole of a nested struct says so by naming it.
func TestANamedStructIsAcceptedWhole(t *testing.T) {
	cfg := borrowedSample{Transport: borrowedTransport{Enabled: true, RootCA: "/ca.pem"}}
	read := append(borrowedRead(), "Transport")
	if err := RefuseUnreadFields("sample", cfg, read); err != nil {
		t.Fatalf("a struct the driver named as read was refused: %v", err)
	}
}
