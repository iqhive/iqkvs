package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// descriptorsDir holds the committed descriptor snapshots the capability
// matrix is rendered from.
//
// A snapshot is here because of what section 4 makes of a remote driver's
// descriptor: several of its fields are answers the server gave, so the only
// way to have them is to have asked a server. The generated tables are checked
// by `go run ./dev/tools/cmd/benchtables --check`, which runs with nothing started, so a matrix that
// opened a store at render time would either render nothing or render the
// answers of whatever happened to be listening. What is committed here instead
// is the answer a named backend gave on a named day, and the cost of that is
// recorded in the snapshot for readers of the matrix to inspect.
const descriptorsDir = "dev/bench/tables/descriptors"

// snapshotSchema is the version of the snapshot file format. A renderer
// refuses a version it does not know rather than rendering a table from fields
// it cannot see.
const snapshotSchema = 1

// snapshot is one store's description of itself, with everything a reader
// needs in order to say how old it is and what it was taken against.
//
// The provenance is half the file because a snapshot with none is a claim
// nobody can date. What is deliberately not here is the address the capture
// dialled: an operator who points a capture at a deployment of their own has
// put their own host, and possibly a credential, into the command, and a file
// in this repository is read by more people than a production log. The
// environment variable is named instead, and the backend is identified by the
// image the integration stack pins, which is the only backend a snapshot may
// be committed from.
type snapshot struct {
	Schema int `json:"schema"`
	// Key names the column this snapshot fills, and is the file's own name.
	Key string `json:"key"`
	// Heading is what the matrix calls the column.
	Heading string `json:"heading"`
	// ConformanceCriteria names the column of the design's the conformance criteria that this
	// one is the driver for, which is what the comparison in matrix_test.go
	// lines the two tables up by.
	ConformanceCriteria string `json:"notes_b"`
	// NoTarget is why the column has no the conformance criteria column to be compared
	// with, for a driver the notes was not written for.
	NoTarget string `json:"no_target,omitempty"`
	// Service is the integration stack's service this was captured against and
	// Image is the digest that stack pins for it, which together are the
	// backend a reader can reproduce.
	Service string `json:"service"`
	Image   string `json:"image"`
	// AddressFrom names the environment variable the capture read the address
	// from, so that the address itself need not be recorded.
	AddressFrom string `json:"address_from"`
	// CapturedAt is when the capture ran, in RFC 3339, and Dirty says whether
	// the tree it ran from had uncommitted changes.
	CapturedAt string `json:"captured_at"`
	Dirty      bool   `json:"dirty"`
	// SourceCommit identifies the committed baseline of a new capture.
	SourceCommit string `json:"source_commit"`
	// Descriptor is what the store said about itself.
	Descriptor descriptorDoc `json:"descriptor"`
	// Optional records the two reads of the conformance criteria's row that no capability
	// bit stands for, which a descriptor cannot carry and only a store can
	// answer.
	Optional optionalDoc `json:"optional"`
}

// descriptorDoc is [iqkvs.Descriptor] in a shape that survives being written
// down.
//
// The capability map is keyed by name rather than by bit, and every enumerated
// field is its own word rather than its number, because a file committed for
// years must not change meaning when a constant is inserted above another one.
// It is also what makes a diff of two captures readable, which is the whole
// point of keeping them.
// Sharing a representation keeps inspection tools and documentation from
// assigning different meanings to the same fields. Keeping capture metadata
// separate prevents format changes from erasing how a snapshot was recorded.
type descriptorDoc = kvtest.DescriptorDoc

// describe renders a live descriptor into the shape that is written down.
func describe(d iqkvs.Descriptor) descriptorDoc { return kvtest.Describe(d) }

// loadSnapshot reads one committed snapshot.
func loadSnapshot(key string) (snapshot, error) {
	path := filepath.Join(descriptorsDir, key+".json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return snapshot{}, err
	}
	var s snapshot
	if uerr := json.Unmarshal(raw, &s); uerr != nil {
		return snapshot{}, fmt.Errorf("%s: %w", path, uerr)
	}
	if s.Schema != snapshotSchema {
		return snapshot{}, fmt.Errorf("%s: schema %d, this build reads %d", path, s.Schema, snapshotSchema)
	}
	return s, nil
}

// writeSnapshot writes one snapshot as indented JSON, so that two captures
// differ in a diff by what the store said and by nothing else.
func writeSnapshot(s snapshot) (string, error) {
	if err := os.MkdirAll(descriptorsDir, 0o755); err != nil {
		return "", err
	}
	body, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return "", err
	}
	path := filepath.Join(descriptorsDir, s.Key+".json")
	return path, os.WriteFile(path, append(body, '\n'), 0o644)
}

// composeImage reports the image the integration stack pins for one service.
//
// It is read from the compose file rather than from the running container
// because the pin is what another person can reproduce: a digest in a file
// under review is a fact about this repository, and whatever is running on the
// machine that took the capture is not.
func composeImage(composePath, service string) (string, error) {
	raw, err := os.ReadFile(composePath)
	if err != nil {
		return "", err
	}
	inService := false
	for line := range strings.SplitSeq(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   ") && strings.HasSuffix(trimmed, ":") {
			inService = strings.TrimSuffix(trimmed, ":") == service
			continue
		}
		if inService && strings.HasPrefix(trimmed, "image:") {
			return strings.TrimSpace(strings.TrimPrefix(trimmed, "image:")), nil
		}
	}
	return "", fmt.Errorf("%s pins no image for service %q", composePath, service)
}

// snapshotKeys lists the snapshots on disk, so that a capture that leaves one
// behind and a matrix that asks for one that was never taken are both visible.
func snapshotKeys() ([]string, error) {
	entries, err := os.ReadDir(descriptorsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var keys []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		keys = append(keys, strings.TrimSuffix(e.Name(), ".json"))
	}
	sort.Strings(keys)
	return keys, nil
}
