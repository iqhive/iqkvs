package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// backend is one container a suite's cells talk to, as the compose file pins
// it.
//
// What this records is the pin rather than the process: the digest the compose
// file names for the service, and the tag the pin was resolved from, which is
// the human-readable version. It is not a proof that the container answering
// the cells was started from that image. Making that claim would mean asking
// the container runtime at run time, and a run that could only record its
// backend where a daemon was reachable would record nothing on a machine that
// runs its stack another way.
type backend struct {
	// Service is the name the compose file gives the container, which is also
	// what a suite's registration names.
	Service string `json:"service"`
	// Image is the whole reference, which is what a reader pulls to reproduce.
	Image string `json:"image"`
	// Digest is the content address alone, so that two records can be compared
	// without parsing a reference.
	Digest string `json:"digest"`
	// Version is the tag the digest was resolved from, which is where the
	// server's own version number is written down.
	Version string `json:"version,omitempty"`
	// PinnedIn is the file the two above were read from.
	PinnedIn string `json:"pinned_in"`
}

// composeFile is where the images are pinned, relative to the development
// module. It is [dev/integration]'s file, read here rather than imported,
// because what this needs is the text of the pin and that package deliberately
// keeps the compose file's contents out of its own answers.
const composeFile = "integration/compose.yml"

// imageMarker and digestMarker are how a pinned image is written.
const (
	imageMarker  = "image: "
	digestMarker = "@sha256:"
)

// stack reads every service the compose file pins.
//
// A service with no pinned digest is not recorded at all, because the point of
// the record is the digest: a service pinned by a mutable tag is one whose
// image nobody can name afterwards, and recording its tag as though it were a
// pin would say the opposite.
func stack(path string) (map[string]backend, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]backend{}
	service, version := "", ""
	services := false
	for line := range strings.SplitSeq(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case trimmed == "":
			// A blank line separates the services and says nothing about
			// where in the document the reading is.
			continue
		case !strings.HasPrefix(line, "  "):
			// Anything at the left margin is the document's own structure and
			// ends whichever service was being read. Only what is under the
			// services key is a service, so that a network or a volume with a
			// name and an image of its own could not be read as one.
			services = trimmed == "services:"
			service, version = "", ""
		case !services:
			continue
		case strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   ") && strings.HasSuffix(trimmed, ":"):
			service, version = strings.TrimSuffix(trimmed, ":"), ""
		case strings.HasPrefix(trimmed, "#"):
			// The tag the digest was resolved from is the comment above the
			// image, which is the convention 'go run ./dev/tools/cmd/imagepin dev/integration/compose.yml' relies on
			// to refresh a pin at all.
			version = strings.TrimSpace(strings.TrimPrefix(trimmed, "#"))
		case strings.HasPrefix(trimmed, imageMarker) && service != "":
			image := strings.TrimSpace(strings.TrimPrefix(trimmed, imageMarker))
			_, digest, pinned := strings.Cut(image, digestMarker)
			if !pinned {
				continue
			}
			out[service] = backend{
				Service:  service,
				Image:    image,
				Digest:   "sha256:" + digest,
				Version:  version,
				PinnedIn: inTheRepository(path),
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s pins no image by digest, and a result that cannot name the server it was measured against is not reproducible", path)
	}
	return out, nil
}

// inTheRepository renders where the pin was read from as a path inside the
// repository rather than as this machine's own.
//
// A manifest is read on another machine, by somebody who has the repository
// and not this one's directory layout, and an absolute path from a build
// machine tells them nothing they can follow. The development module's name is
// the anchor, and a path that does not contain it is recorded as it was given,
// because inventing a repository-relative form for a file outside the
// repository would be worse than saying where it actually was.
func inTheRepository(path string) string {
	slashed := filepath.ToSlash(path)
	if _, rest, ok := strings.Cut(slashed, "/dev/"); ok {
		return "dev/" + rest
	}
	return slashed
}

// stackEnabledVar is the variable that says the container stack is meant to be
// up, which is [dev/integration]'s own EnabledVar.
//
// It is spelled here rather than imported, for the reason the compose file is
// read as text rather than through that package: this program is a binary and
// that package is built on testing, so importing it to learn one name would
// link a test framework into the runner. What keeps the spelling honest is
// TestTheStackVariableIsTheOneTheIntegrationPackageDefines, whose file may
// import it.
const stackEnabledVar = "IQKVS_IT"

// stackIsUp reports whether the container stack is meant to be running, which
// is the condition the cells of every suite that dials one read.
func stackIsUp() bool { return os.Getenv(stackEnabledVar) != "" }

// backendsOf returns the services the suite's registration says its cells open,
// with the pin for each.
//
// It is an error rather than an empty record when a service cannot be found. A
// suite that names one is a suite whose figures belong to a server, and a run
// that could not say which server would produce exactly the artifact this
// exists to stop.
//
// Two rules rather than one, because the registration's two fields answer two
// questions. The backend is the service the suite cannot run without and is
// recorded whenever the suite runs. The rest are the servers a sweep reaches
// beside it, and they are recorded only where the stack is meant to be up,
// because a suite may name them and still have cells that fall back to a server
// of their own making where it is not: the two etcd suites of the etcd lease strategy prepare
// against an etcd inside the benchmark process on a machine with no container,
// and recording the cluster's digests for such a run would name three servers
// the run never spoke to.
//
// This used to return the backend alone, and the artifact it produced is why it
// no longer does: the Redis comparison recorded one server for a sweep half of
// whose cells ran on a three-node cluster, and the two etcd suites recorded
// nothing for rows taken on a three-member one.
func backendsOf(s suites.Suite, pinned map[string]backend, stackUp bool) ([]backend, error) {
	services := s.Services()
	if !stackUp {
		services = nil
		if s.Backend != "" {
			services = []string{s.Backend}
		}
	}
	out := make([]backend, 0, len(services))
	for _, service := range services {
		b, ok := pinned[service]
		if !ok {
			return nil, fmt.Errorf("the %s suite's cells open the %s service and %s pins no image for it, "+
				"so this run could not record the backend its figures came from",
				s.Name, service, composeFile)
		}
		out = append(out, b)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// backendsIn returns the stack as a list, ordered by service so that two
// manifests of the same stack read the same way.
func backendsIn(pinned map[string]backend) []backend {
	out := make([]backend, 0, len(pinned))
	for _, b := range pinned {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Service < out[j].Service })
	return out
}

// backendRecord is what the manifest says about the servers a directory's runs
// were measured against.
type backendRecord struct {
	// Declared is every service each run's suite says its cells open, which is
	// the record that ties a suite's rows to the servers that produced them.
	Declared []backend `json:"declared"`
	// Stack is every service the compose file pins. It is here because a run
	// records what its registration declares, so a cell that reached a server
	// no registration names would otherwise leave a reader without any digest
	// at all rather than without the right one.
	Stack []backend `json:"stack,omitempty"`
	// Note says in words what the two lists are and are not.
	Note string `json:"note"`
}

// backendsFor gathers what a directory's runs say about their backends.
//
// Nothing is recorded for a directory whose runs touched no container: a
// campaign of the memory engines has no backend, and listing the stack beside
// its figures would invite a reader to think one of them was measured against
// a server.
func backendsFor(runs []manifestRun, pinned map[string]backend) *backendRecord {
	seen := map[string]bool{}
	var declared []backend
	for _, r := range runs {
		for _, b := range r.Backends {
			if seen[b.Service] && sameBackend(declared, b) {
				continue
			}
			seen[b.Service] = true
			declared = append(declared, b)
		}
	}
	if len(declared) == 0 {
		return nil
	}
	sort.Slice(declared, func(i, j int) bool {
		if declared[i].Service != declared[j].Service {
			return declared[i].Service < declared[j].Service
		}
		return declared[i].Digest < declared[j].Digest
	})
	return &backendRecord{
		Declared: declared,
		Stack:    backendsIn(pinned),
		Note: "Each digest is what " + composeFile + " pins for the service, read when the suite ran, " +
			"and not a reading taken from the container that answered. The declared list is every service the " +
			"suites of this directory say their cells open, the one a suite cannot start without and the rest of " +
			"what its sweep reaches, so a row named for a cluster is tied to the members of that cluster. The " +
			"stack below is every service the file pins, which is where a cell that reached a server no " +
			"registration names would be looked up.",
	}
}

// sameBackend reports whether a service is already recorded with this digest,
// so that a directory whose runs met two different images of one service keeps
// both rather than reporting whichever ran first.
func sameBackend(have []backend, b backend) bool {
	for _, h := range have {
		if h.Service == b.Service && h.Digest == b.Digest {
			return true
		}
	}
	return false
}
