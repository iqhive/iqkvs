# iqkvs task runner.
#
# `make verify` is the invariant: it must pass before every commit. Every other
# target is either a component of verify or an explicitly long-running job that
# verify never blocks on.

SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := verify

# .SHELLFLAGS arrived in GNU make 3.82. The recipes here that loop over the
# modules or the tag sets without keeping a status of their own, test, vet,
# lint and race-long among them, rely on its -e to stop at the first failure,
# as test-race did until it kept a status of its own. Make 3.81, which is the
# make Xcode puts on macOS, ignores the variable and runs each recipe under a
# plain bash -c, where only the last command's status counts: make test-race
# then passed with the root module's tests failing under all three tag sets,
# because the module it ran last passed. So an older make is refused. 3.82 is
# told from 3.81 by the undefine directive, which arrived with .SHELLFLAGS and
# which 3.82's NEWS says to detect in .FEATURES; oneshell, which arrived in the
# same release, is not listed there until 4.0.
ifeq ($(filter undefine,$(.FEATURES)),)
$(error GNU make $(MAKE_VERSION) ignores .SHELLFLAGS, so a failed command inside the loop of a recipe such as vet or race-long would not fail the target; use GNU make 3.82 or later, which on macOS is brew install make, run as gmake)
endif

# Every module in the repository except the synthetic consumer, which is
# deliberately outside the workspace so it can be built with GOWORK=off.
#
# The directory is cut from the path with sed rather than printed by find's
# -printf, which is GNU's alone. The BSD find on macOS refuses it, the list came
# out empty, and every target that walks the modules then walked none: the macOS
# legs of the test matrix ran make test-race over no module at all and passed.
# An empty list is refused below for the same reason, whatever empties it.
#
# Hidden directories are excluded to match the go command's "./..." walk.
# Nested checkouts and caches must not add modules to this build.
MODULES := $(shell find . -name go.mod -not -path './dev/consumer/*' -not -path '*/.*/*' | sed 's|/go.mod$$||' | sort)
ifeq ($(strip $(MODULES)),)
$(error no go.mod found under $(CURDIR), so every target that walks the modules would walk none)
endif

# Build tag matrix. The safe and unsafe builds must both always compile and
# both always pass -race (criterion 1).
TAGSETS := "" iqkvs_safe iqkvs_unsafe

GO      ?= go
TESTFLAGS ?= -shuffle=on -count=1

# The branch a pull request is opened against, which is what bench-ab compares
# a working tree with. It is a variable because a fork's default branch may be
# named something else, and because a branch is sometimes opened against
# something other than the default, and the person running the target is the
# one who knows which.
DEFAULT_BRANCH ?= main

# Everything make runs shares at most IQKVS_MAXPROCS processors: 16 unless it
# is set, and no limit when it is 0. The machines this repository is built and
# measured on are shared, and a race pass, a compiler or a fuzz worker takes
# every processor it can see, so make pins itself when it starts to the
# processors of its own that were least busy, and every command it runs
# inherits them. dev/tools/cpucap/cpucap.sh says how, and why not a CPU quota.
# Where nothing can be pinned, as on macOS, GOMAXPROCS is set to the cap, which
# bounds each Go program but not several at once, or to the processors the
# machine has where that is fewer: a macOS or Windows CI runner has a few, and
# sixteen there would have every test binary schedule sixteen threads' worth of
# work onto them. The count is nproc's where there is one, getconf's where
# there is not, and the NUMBER_OF_PROCESSORS Windows sets where neither answers.
#
IQKVS_MAXPROCS ?= 16
export IQKVS_MAXPROCS
CPUCAP := $(shell bash "$(CURDIR)/dev/tools/cpucap/cpucap.sh" --pid $$PPID 2>&1)
ifeq ($(CPUCAP),unpinned)
ifeq ($(origin GOMAXPROCS),undefined)
export GOMAXPROCS := $(shell n=$$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo "$${NUMBER_OF_PROCESSORS:-0}"); if [ "$$n" -ge 1 ] 2>/dev/null && [ "$$n" -lt $(IQKVS_MAXPROCS) ]; then echo "$$n"; else echo $(IQKVS_MAXPROCS); fi)
endif
endif

# How many packages the race pass builds and runs at once. Go's default is
# GOMAXPROCS, and a race-instrumented test binary holds several times the
# memory of a plain one, so on a machine with many cores and other work on it
# the default is sixty-four such binaries at once across three modules: the
# gate passed on an idle sixty-four core box and was killed for memory on the
# same box that evening with nothing changed but its neighbours. Bounding it
# makes verify mean the same thing wherever it runs; the cost is wall clock on
# an idle machine, which is the right side to be wrong on for a gate.
#
# It is never more than the processors this process may use, either. Eight
# race-instrumented binaries on a machine with two processors give each package
# a quarter of one, and the stress tests that are sized for sixteen then run
# into go test's time limit: the Windows legs of the CI matrix ran the memory
# engine packages with -p 8, where four of them took four to seven minutes and
# two were stopped at ten. The count is found as GOMAXPROCS's is above, and
# it is taken here, after make has pinned itself, because nproc counts the
# processors this process may use: taken before the pin, it counted the ones
# make started with, and under IQKVS_MAXPROCS=2 it came to eight for the two
# processors the cap then left make.
ifeq ($(origin RACEP),undefined)
RACEP := $(shell n=$$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo "$${NUMBER_OF_PROCESSORS:-8}"); if [ "$$n" -ge 1 ] 2>/dev/null && [ "$$n" -lt 8 ]; then echo "$$n"; else echo 8; fi)
endif

TOOLDIR := dev/tools/cmd

# A missing check must fail verification.
define run_tool
	$(GO) run ./$(TOOLDIR)/$(1) $(2)
endef

## ---------------------------------------------------------------- formatting

.PHONY: fmt
fmt:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint fmt ./...; \
	else \
		$(GO) fmt ./...; \
	fi

.PHONY: fmt-check
fmt-check:
	@echo "==> fmt-check"
	@if command -v golangci-lint >/dev/null 2>&1; then \
		rc=0; out=$$(golangci-lint fmt --diff ./... 2>&1) || rc=$$?; \
		if [ -n "$$out" ] || [ "$$rc" -ne 0 ]; then echo "$$out"; echo "formatting differences found; run 'make fmt'"; exit 1; fi; \
	else \
		out=$$(gofmt -l .); \
		if [ -n "$$out" ]; then echo "$$out"; echo "formatting differences found; run 'make fmt'"; exit 1; fi; \
	fi

## --------------------------------------------------------------- static checks

.PHONY: vet
vet:
	@echo "==> vet"
	@for m in $(MODULES); do echo "  $$m"; (cd $$m && $(GO) vet ./...); done

.PHONY: lint
# Every module, each from its own directory: a ./... pattern stops at a module
# boundary, so a lint of the root reaches the root module and nothing else, and
# the thirty modules beside it went unlinted until their findings had grown to a
# hundred and fifty. The formatting check walks files rather than packages and
# never had the gap.
lint:
	@echo "==> lint"
	@if command -v golangci-lint >/dev/null 2>&1; then \
		for m in $(MODULES); do \
			echo "  $$m"; \
			(cd $$m && golangci-lint run ./...); \
		done; \
	else \
		echo "  skip: golangci-lint not installed"; \
	fi

.PHONY: unsafe-check
unsafe-check:
	@echo "==> unsafe-check"
	$(call run_tool,unsafecheck,)

.PHONY: actions-check
actions-check:
	@echo "==> actions-check"
	$(call run_tool,actionscheck,)

# The legacy module's quirk register, its markers and its tests agree.
.PHONY: compat-markers
compat-markers:
	@echo "==> compat-markers"
	$(call run_tool,compatcheck,)

# No tracked file is a compiled binary. `go build ./some/cmd` with no -o writes
# its output into the current directory, and five such binaries reached the
# history under names the .gitignore did not have.
.PHONY: artefact-check
artefact-check:
	@echo "==> artefact-check"
	$(call run_tool,artefactcheck,)

.PHONY: deps-check
deps-check:
	@echo "==> deps-check"
	@# depcheck asserts the one-line root graph itself, with GOWORK disabled so
	@# that workspace members are not mistaken for dependencies.
	$(call run_tool,depcheck,)

# A nested module requires the root module by version, with no replace
# directive, so that a consumer resolves it the way anybody else would. Until
# that version is tagged and pushed, the requirement cannot be resolved off the
# network, and this check reports the module as pending rather than failing.
# Every nested module in this repository has always been pending here, so this
# target has never actually tidied one; lockstep-check is where they are
# checked, because it supplies the root by path and tidy then has everything it
# needs. What is left for this target is the root module and the development
# module, which is not nothing. Any failure other than the pending one is still
# a failure.
#
# Pending has two spellings and they mean the same thing. Before the default
# branch was pushed there was no root revision at all, and the go tool said so
# by failing to read the root's go.mod at the revision it wanted. With a branch
# pushed there is a revision, so the tool resolves the root at the newest commit
# on it and then reports that the package a module imports is not in it, which
# is the same fact seen from one step further along: the module needs a root
# this repository has not published yet. A new root package and a new module
# that imports it land in one commit, and until that commit is pushed and tagged
# the second message is what pending looks like.
.PHONY: tidy-check
tidy-check:
	@echo "==> tidy-check"
	@failed=0; \
	for m in $(MODULES); do \
		if out=$$( cd $$m && GOWORK=off $(GO) mod tidy -diff 2>&1 ); then \
			echo "  $$m"; \
		elif echo "$$out" | grep -qE "reading github.com/iqhive/iqkvs/go.mod at revision|but does not contain package github.com/iqhive/iqkvs/"; then \
			echo "  $$m: pending, it requires a root tag that is not published yet"; \
		else \
			echo "  $$m"; echo "$$out"; failed=1; \
		fi; \
	done; \
	exit $$failed

.PHONY: consumer-check
consumer-check:
	@echo "==> consumer-check"
	@# One recipe over every module under dev/consumer/, each with its own
	@# expectation beside it, because the two consumers assert different
	@# things. The memory-only one asserts a two-line module graph, which is
	@# section 2 item 2's own criterion and is the reason this target exists;
	@# the legacy call-site one goes through a module of this repository and is
	@# three lines by construction. A number in the recipe would have had to be
	@# relaxed for the second, which would have quietly relaxed it for the
	@# first.
	@#
	@# MODULES excludes dev/consumer/ with an explicit -not -path, so nothing
	@# else picks these up and every gate they pay is one written down here.
	@set -e; \
	found=0; \
	for dir in dev/consumer/*/; do \
		[ -f "$$dir/go.mod" ] || continue; \
		found=1; \
		name=$$(basename "$$dir"); \
		if [ ! -f "$$dir/consumer.expect" ]; then \
			echo "  $$name has no consumer.expect, so nothing says what to assert about it"; \
			exit 1; \
		fi; \
		want_modules=$$(grep -E '^modules=' "$$dir/consumer.expect" | cut -d= -f2); \
		want_stdlib=$$(grep -E '^stdlib_only=' "$$dir/consumer.expect" | cut -d= -f2); \
		echo "  $$name"; \
		( cd "$$dir" && GOWORK=off $(GO) build -o /dev/null ./... ) || exit 1; \
		lines=$$( cd "$$dir" && GOWORK=off $(GO) list -m all | wc -l ); \
		if [ "$$lines" -ne "$$want_modules" ]; then \
			echo "    $$name reaches $$lines module(s), and consumer.expect says $$want_modules:"; \
			( cd "$$dir" && GOWORK=off $(GO) list -m all ); \
			exit 1; \
		fi; \
		if [ "$$want_stdlib" = "true" ]; then \
			: 'a path outside the standard library has a dot in its first element, which is the domain; matching a dot anywhere catches crypto/internal/entropy/v1.0.0, which is not'; \
			nonstd=$$( cd "$$dir" && GOWORK=off $(GO) list -deps ./... | grep -v '^github.com/iqhive/iqkvs' | grep -v '^vendor/' | grep -E '^[^/]*\.[^/]*/' || true ); \
			if [ -n "$$nonstd" ]; then \
				echo "    $$name imports packages outside the standard library and this repository:"; \
				echo "$$nonstd"; \
				exit 1; \
			fi; \
		fi; \
	done; \
	if [ "$$found" -eq 0 ]; then \
		echo "  skip: no consumer modules under dev/consumer/"; \
	fi

## ---------------------------------------------------------------------- tests

# `./...` is scoped to one module even inside a workspace, so every test target
# iterates the modules explicitly. Forgetting this silently skips whole modules.
.PHONY: test
test:
	@echo "==> test"
	@for m in $(MODULES); do echo "  $$m"; (cd $$m && $(GO) test $(TESTFLAGS) ./...); done

# test-race runs every module's tests under the race detector under every tag
# set. A module whose tests fail does not stop it: it runs to the last module
# under the last tag set, then lists every package that failed with its tag
# set and module, and fails. It used to stop at the first module whose tests
# failed, as a loop under the shell's -e does, and on the operating systems
# only CI runs that cost a push for each failure: a run named one failing
# module, its fix was pushed, and the next run named the next, while the
# modules after it and the other tag sets were never run.
#
# Each module's output is go test's, as it was, with its errors in it, and
# passes through tee so that the FAIL lines naming its packages can be read
# back for the list. A module whose go command failed without naming a package,
# as one that does not load does, is listed with the last lines it printed. The
# status kept is go test's through that pipe, so pipefail is set here as well
# as in .SHELLFLAGS.
#
# An interrupt or a termination, as at the end of a CI job's time, stops the
# whole run, and the list is still printed, of what failed before it, under a
# heading that says the run was stopped. go test exits with a status of its own
# when it is interrupted rather than dying of the signal, so without the traps
# the loop would take an interrupt for a failed module and go on to the next.
.PHONY: test-race
test-race:
	$(if $(strip $(TAGSETS)),,$(error TAGSETS is empty, so test-race would run no test and pass; the default build alone is TAGSETS='""'))
	@echo "==> test-race"
	@set -o pipefail; \
	logs=$$(mktemp -d); ran_all=0; \
	report() { \
		if [ -s "$$logs/failed" ]; then \
			if [ "$$ran_all" = 1 ]; then echo "==> test-race: what failed"; \
			else echo "==> test-race: stopped before every module had run; what failed before then"; fi; \
			cat "$$logs/failed"; \
		fi; \
		rm -rf "$$logs"; \
	}; \
	trap report EXIT; trap 'exit 130' INT; trap 'exit 143' TERM; \
	: > "$$logs/failed"; \
	for t in $(TAGSETS); do \
		if [ -z "$$t" ]; then echo "  tags: (none)"; else echo "  tags: $$t"; fi; \
		for m in $(MODULES); do \
			if (cd $$m && $(GO) test -race -p $(RACEP) $(TESTFLAGS) $${t:+-tags $$t} ./...) 2>&1 | tee -i "$$logs/out"; then continue; fi; \
			where="tags $${t:-(none)}, module $$m"; \
			awk -v where="$$where" 'BEGIN { FS = "\t" } $$1 == "FAIL" && NF > 1 { print "  " where ": " $$2 }' "$$logs/out" > "$$logs/packages"; \
			if [ -s "$$logs/packages" ]; then \
				cat "$$logs/packages" >> "$$logs/failed"; \
			else \
				{ echo "  $$where: go test failed and named no package; the last lines it printed:"; \
				  tail -n 5 "$$logs/out" | sed 's/^/      /'; } >> "$$logs/failed"; \
			fi; \
		done; \
	done; \
	ran_all=1; \
	if [ -s "$$logs/failed" ]; then exit 1; fi

.PHONY: checkptr
checkptr:
	@echo "==> checkptr"
	$(GO) test -tags iqkvs_unsafe -gcflags=all=-d=checkptr -p $(RACEP) $(TESTFLAGS) ./internal/unsafeutil/... ./memory/...

# A module holding a command builds into a temporary directory rather than into
# itself. `go build ./...` writes each main package's executable into the working
# directory under the package directory's own name, which for examples/logging is
# a file called "logging" beside a directory called "logging": the go tool
# refuses, and the refusal is a build failure that says nothing about the code.
# It also left an executable in the tree for every module that has one, which
# nothing wanted. The -o form is used only where there is a main package,
# because with none the go tool refuses that instead.
.PHONY: cgo0
cgo0:
	@echo "==> cgo0"
	@out=$$(mktemp -d); trap 'rm -rf "$$out"' EXIT; \
	for m in $(MODULES); do \
		echo "  $$m"; \
		( cd $$m; \
		  if [ -n "$$($(GO) list -f '{{if eq .Name "main"}}1{{end}}' ./... 2>/dev/null)" ]; then \
			CGO_ENABLED=0 $(GO) build -o "$$out" ./...; \
		  else \
			CGO_ENABLED=0 $(GO) build ./...; \
		  fi ) || exit 1; \
	done

# JSONv2 is the only codec in section 24 the root may hold that the older of
# the two supported Go releases does not have, so it sits behind
# goexperiment.jsonv2 && go1.27 and the older release builds this package by not
# seeing it. CI proves that on a supported Go runner; this target proves the same seam
# on one toolchain, and fails in both directions: if the file is built without
# the experiment the older release would not build, and if it is built with
# neither then nothing tests it.
.PHONY: jsonv2-check
jsonv2-check:
	@echo "==> jsonv2-check"
	@GOEXPERIMENT=none $(GO) build ./...
	@out=$$(GOEXPERIMENT=none $(GO) test $(TESTFLAGS) ./codec/... 2>&1) || { printf '%s\n' "$$out"; exit 1; }
	@if $(GO) list -f '{{.GoFiles}}' ./codec | grep -q jsonv2; then \
		if GOEXPERIMENT=none $(GO) list -f '{{.GoFiles}}' ./codec | grep -q jsonv2; then \
			echo "  codec/jsonv2.go is built without the experiment, so the older release would not build"; \
			exit 1; \
		fi; \
		echo "  codec: JSONv2 is present with the experiment and absent without it"; \
	else \
		echo "  codec: this toolchain has no encoding/json/v2, which is the older release's build"; \
	fi

.PHONY: gates
gates:
	@echo "==> gates (alloc, inline, BCE, layout, escape)"
	@# A passing module prints nothing, and a failing one prints what failed:
	@# the tests' own output was discarded once, so a gate that failed said
	@# only that make had stopped.
	@for m in $(MODULES); do \
		out=$$(cd $$m && $(GO) test $(TESTFLAGS) -run 'TestAlloc|TestInline|TestBCE|TestLayout|TestZeroAlloc' ./... 2>&1) || \
			{ printf '%s\n' "$$out" | grep -Ev '^(ok|\?) ' || true; echo "  gates: $$m failed"; exit 1; }; \
	done
	$(call run_tool,escapediff,--check)
	@# The snapshot takes one package, so every package worth watching needs its
	@# own invocation and its own file. The root is the public surface; codec is
	@# the package every codec module extends, so a change to Codec, Transform
	@# or Chain is a change to all of them and belongs in front of a reviewer
	@# for the same reason a change to TypedStore does.
	$(call run_tool,apisnapshot,--check)
	$(call run_tool,apisnapshot,--check --pkg ./codec --out dev/gates/api-codec.txt)

# Every released package's exported surface against the release it came from.
# The snapshot above is a diff somebody may or may not read; this is apidiff's
# judgement of whether the diff breaks a caller, and a break fails unless
# dev/gates/apidiff.txt lists it, which a deliberate break adds with --update
# in the commit that makes it.
.PHONY: apidiff
apidiff:
	@echo "==> apidiff"
	$(call run_tool,apidiffgate,)

# Coverage in the three groups section 3 sets floors for, written to
# dev/coverage/latest.json and rendered into docs/benchmarks/coverage.md. It
# runs every module's tests again with a profile, so it is not in verify. CI
# runs it, or coverage-integration below where CI brings the container stack
# up, and generate-check holds the page to the data it was rendered from. A
# module whose tests fail does not stop the run, as it does not stop
# test-race: every module's tests run, and the run then fails naming every
# package that failed and writes neither the data nor the page.
#
# COVERFLAGS passes flags through, as COVERFLAGS="--profile merged.out" to
# keep the union of every module's profile for go tool cover, or
# COVERFLAGS="--timeout 90m" to give each test binary longer than the tool's
# 45 minutes. The tool's limit is not go test's ten because the memory
# package's tests ran past ten minutes under coverage with four processors.
.PHONY: coverage
coverage:
	@echo "==> coverage"
	$(call run_tool,coverage,--run $(COVERFLAGS))

# The same measurement with the container stack up, which is how the drivers
# whose conformance needs a backend are counted on what they do rather than on
# what runs without one. It needs what make integration needs, and runs under
# the same addresses. An address exported empty does what it does there: an
# empty IQKVS_REDIS_SERVERS, IQKVS_MEMCACHED_ADDR or IQKVS_ETCD_ENDPOINTS
# fails the run, and any other leaves out the driver modules' own tests that
# need it, the DynamoDB, Consul and Firestore driver modules' conformance suites and the
# Redis and etcd driver modules' own tests against the clusters
# IQKVS_REDIS_CLUSTER and IQKVS_ETCD_CLUSTER name among them. The tool reads
# every address this target exports and, before the tests run, names on
# stderr each empty one that keeps tests off a backend, with a description of
# those tests, and says the run will fail when it is one of those three. When
# the run completes, the data and the page name them too, the page with the
# same description, rather than counting those tests as run against a
# backend. The dev module's tests that reach the stack through
# dev/integration take their addresses from its resolver, which reads its own
# IQKVS_IT_ variables, two of which are among these, and takes the compose
# file's address for any that is unset or empty. So those tests still run
# against the stack, dev/drivers/redis's conformance run of both Redis drivers
# against the cluster, dev/bench's DynamoDB, Consul and Firestore arms and
# dev/integration's wire-fault tests among them, and they are counted when the
# run completes, which it does not with IQKVS_REDIS_SERVERS,
# IQKVS_MEMCACHED_ADDR or IQKVS_ETCD_ENDPOINTS empty.
.PHONY: coverage-integration
coverage-integration:
	@echo "==> coverage-integration"
	@if [ -z "$${IQKVS_IT:-}" ]; then echo "set IQKVS_IT=1 and start dev/integration/compose.yml first"; exit 1; fi
	@$(it_exports) $(GO) run ./$(TOOLDIR)/coverage --run $(COVERFLAGS)

## ------------------------------------------------------- generated artefacts

.PHONY: hero hero-svg hero-check
hero: ## Play the README animation in a terminal
	$(GO) run ./examples/hero

hero-svg: ## Regenerate the README SVG from real iqkvs operations
	$(GO) run ./examples/hero -svg docs/hero.svg

hero-check: ## Validate the hero and its generated SVG
	$(GO) test ./examples/hero

.PHONY: generate-check
generate-check: hero-check
	@echo "==> generate-check"
	$(call run_tool,dsngen,--check)
	$(call run_tool,benchtables,--check)
	$(call run_tool,depstable,--check)
	$(call run_tool,register,--check)
	$(call run_tool,coverage,--check)
	$(call run_tool,apireview,--check)

.PHONY: docs-check
docs-check:
	@echo "==> docs-check"
	$(call run_tool,docscheck,)

.PHONY: readme-check
readme-check:
	@echo "==> readme-check"
	$(call run_tool,readmecheck,)

# crossbuild builds every released module for every platform this repository
# claims, and builds each for linux/386 and linux/arm to hold it to failing
# with the 32-bit refusal and nothing else (the Go version policy: 64-bit only). It is the
# cross-build workflow's own list, held in one place so the two cannot drift,
# and the workflow runs this target. It is not part of verify
# because it builds every platform in turn and takes minutes. Run it when you
# add a module or a dependency.
.PHONY: cross-check
cross-check:
	@echo "==> cross-check"
	$(call run_tool,crossbuild,)

# docsapi holds the Go examples in the documentation to the names this
# repository exports. readmecheck already holds a marked block to a file that
# compiles, and most prose examples carry no marker because they are not whole
# programs, so until this existed nothing read them at all.
# Every Go block in the documentation compiles and vets, and the navigation and
# the docs tree agree. Both are outside verify for the reason site-check is:
# docs-build needs the development module's dependency set, which a contributor
# checking one package should not have to download. They run in CI and in
# `make docs-gates`.
.PHONY: docs-build
docs-build:
	@echo "==> docs-build"
	$(call run_tool,docsbuild,)

.PHONY: nav-check
nav-check:
	@echo "==> nav-check"
	$(call run_tool,navcheck,)

.PHONY: docs-gates
docs-gates: docs-check readme-check docs-api-check docs-build nav-check

.PHONY: docs-api-check
docs-api-check:
	@echo "==> docs-api-check"
	$(call run_tool,docsapi,)

# site-check builds the documentation site the way the docs workflow does,
# which is with --strict, so a link into a directory the site does not publish
# fails here rather than on a push. It is not part of verify: mkdocs is a
# Python tool this repository does not otherwise need, and a check that means
# something different depending on whether a machine happens to have it
# installed is worse than one a contributor runs deliberately. Install it with
# python3 -m pip install -r docs/requirements.txt.
.PHONY: site-check
site-check:
	@echo "==> site-check"
	@if ! command -v mkdocs >/dev/null 2>&1; then \
		echo "mkdocs is not installed: python3 -m pip install -r docs/requirements.txt"; \
		exit 1; \
	fi
	@set -e; \
		out=$$(mktemp -d); \
		trap 'rm -rf "$$out"' EXIT; \
		mkdocs build --strict --site-dir "$$out"

## ------------------------------------------------------------------ benchmarks

.PHONY: bench-smoke
bench-smoke:
	@echo "==> bench-smoke"
	@# The status is go test's, taken before the filter. It used to be the
	@# pipeline's, and the "|| true" that lets grep find nothing to print then
	@# also let a failing benchmark pass.
	@for m in $(MODULES); do \
		out=$$(cd $$m && $(GO) test -short -run '^$$$$' -bench . -benchtime=10x -count=1 ./... 2>&1) && st=0 || st=$$?; \
		printf '%s\n' "$$out" | grep -Ev '^(ok|\?|PASS|goos|goarch|pkg|cpu)' || true; \
		[ "$$st" -eq 0 ] || { echo "  bench-smoke: $$m failed"; exit 1; }; \
	done

# Long-running. Never part of verify.
.PHONY: bench-baseline
bench-baseline:
	@test -n "$(VERSION)" || (echo "usage: make bench-baseline VERSION=vX.Y.Z"; exit 1)
	@$(GO) run ./dev/bench/cmd/iqkvs-bench run -suite release -out dev/bench/results/$(VERSION)/refbox-amd64

.PHONY: bench-suite
bench-suite:
	@test -n "$(SUITE)" || (echo "usage: make bench-suite SUITE=<name>"; exit 1)
	@$(GO) run ./dev/bench/cmd/iqkvs-bench run -suite $(SUITE) -out dev/bench/results/bakeoff-$$(date +%Y%m%d)/refbox-amd64

# soak runs one workload for DURATION and judges it: invariants held, and heap,
# resident memory, goroutines and descriptors flat. OUT, when given, receives
# the whole record as JSON, which is what a record under dev/bench/results is.
# 'go run ./dev/bench/cmd/iqkvs-soak -list' names the workloads.
.PHONY: soak
soak:
	@test -n "$(DURATION)" && test -n "$(WORKLOAD)" || (echo "usage: make soak DURATION=2h WORKLOAD=<name> [OUT=record.json]"; exit 1)
	@$(GO) run ./dev/bench/cmd/iqkvs-soak -duration $(DURATION) -workload $(WORKLOAD) $(if $(OUT),-out $(abspath $(OUT)))

# lincheck-campaign runs the linearizability matrix at its campaign sizes,
# under the race detector, one subject at a time and a new seed each round
# until DURATION is spent, varying GOMAXPROCS and key concentration between
# rounds. REPORT, when given, receives the tally, and START, a count of
# subjects, is where in the sequence it begins, so that consecutive runs do not
# check the same subjects at the same seed. The matrix's own test runs in verify at a size verify
# can afford; this is the run that is entitled to say a search was made.
.PHONY: lincheck-campaign
lincheck-campaign:
	@test -n "$(DURATION)" || (echo "usage: make lincheck-campaign DURATION=2h [REPORT=report.md] [START=n]"; exit 1)
	cd dev && IQKVS_LINCHECK_CAMPAIGN=$(DURATION) IQKVS_LINCHECK_REPORT=$(if $(REPORT),$(abspath $(REPORT))) \
		IQKVS_LINCHECK_START=$(START) \
		$(GO) test -race -count=1 -timeout 0 -run '^TestTheCampaign$$' ./lincheck/

# race-long is the long race run: every module's tests three times over under
# the race detector, for one tag set (TAGS, empty for none). Section 3 asks
# for no race finding on three consecutive long race runs, and this is what
# each of them runs, in the race-long workflow, which the campaigns workflow
# dispatches weekly when main has changed; verify's test-race runs each test
# once.
#
# PART splits the modules so that one run can be spread over several jobs:
# root is the root module alone, nested is every other module, and all, the
# default, is both. The root module holds the memory engines, and at full
# size their stress tests are most of the run.
#
# A test binary is given RACELONG_TIMEOUT rather than go test's ten minutes,
# which is less than one count of the memory package takes under the race
# detector on a machine with two processors, let alone three.
PART ?= all
RACELONG_TIMEOUT ?= 3h
race_long_modules = $(if $(filter root,$(PART)),.,$(if $(filter nested,$(PART)),$(filter-out .,$(MODULES)),$(if $(filter all,$(PART)),$(MODULES),$(error PART is "$(PART)"; want root, nested or all))))

.PHONY: race-long
race-long:
	@echo "==> race-long$(if $(TAGS), tags: $(TAGS)), modules: $(PART)"
	@for m in $(race_long_modules); do \
		(cd $$m && $(GO) test -race -count=3 -shuffle=on -timeout $(RACELONG_TIMEOUT) -p $(RACEP) $(if $(TAGS),-tags $(TAGS)) ./...); \
	done

# bench-ab runs the interleaved A/B the bench-pr workflow runs on a pull
# request, against the same base: the merge base of DEFAULT_BRANCH and this
# tree, which is where the branch left it. It is not part of verify, because it
# runs the sentinel suite eight times and that is a job of its own rather than
# a step in a gate.
#
# It exists because this repository decided, after finding two workflow jobs
# that had been failing unseen, that a CI job with nothing local to run it
# rots. Run it if you touched the A/B runner, the sentinel suite or the
# bench-pr workflow.
#
# The workflow is the authority on which commit that is, because its report is
# the one a pull request actually carries, and this target is worth having only
# while it answers the same question. The commit both of them use is the merge
# base of the base branch and HEAD, computed by the same expression in both
# places, and that is not a coincidence they have to be kept in: on a pull
# request the checkout is the merge of the branch into the base branch's tip,
# so the merge base of the base branch and what is checked out is the pull
# request's own base commit, which is what the event records. Here HEAD is the
# branch itself rather than a merge of it, and the merge base is then where the
# branch left. Both isolate the change and nothing else, which the tip of the
# base branch would not: a branch whose base moved after it forked would be
# measured against work the branch does not contain, and a difference that
# arrived with somebody else's commit would be reported against this one.
#
# The base can be named with BASE=<ref>, which is what to do on a branch that
# has no merge base with the base branch because that branch was never fetched.
# The report goes where the command puts it by default, which is benchstat.md
# at the top of the tree, ignored by git so that the run cannot make a later
# artefact record a dirty tree.
.PHONY: bench-ab
bench-ab:
	@echo "==> bench-ab"
	@base="$(BASE)"; \
		if [ -z "$$base" ]; then \
			base="$$(git merge-base "origin/$(DEFAULT_BRANCH)" HEAD 2>/dev/null || true)"; \
		fi; \
		if [ -z "$$base" ]; then \
			echo "no base to compare against: pass BASE=<ref>, or fetch origin/$(DEFAULT_BRANCH) so a merge base exists"; \
			exit 1; \
		fi; \
		$(GO) run ./dev/bench/cmd/iqkvs-bench ab -base "$$base"

.PHONY: machine-profile
machine-profile:
	@test -n "$(NAME)" || (echo "usage: make machine-profile NAME=<name> ROLE=<role>"; exit 1)
	@$(GO) run ./dev/bench/cmd/iqkvs-bench env -name $(NAME) -role "$(ROLE)" -out dev/bench/machines/$(NAME).json

## ----------------------------------------------------------------- fuzz, integration

.PHONY: fuzz-smoke
fuzz-smoke:
	@echo "==> fuzz-smoke"
	@bash dev/fuzz/smoke.sh 20s

.PHONY: fuzz-campaign
fuzz-campaign:
	@bash dev/fuzz/campaign.sh $(HOURS)

.PHONY: integration-pin
integration-pin:
	@$(GO) run ./dev/tools/cmd/imagepin dev/integration/compose.yml

# Where the backends are.
#
# They are set here for the same reason the four below them are, and the reason
# is not that these addresses are hard to invent: it is that nothing else in a
# run of `make integration` is in a position to set them. The driver suites read
# them straight from the environment, because each driver is a module of its own
# and none of them may require dev/integration's resolver; the compose file
# publishes the ports but hands nothing to a test process; and the jobs that run
# this target exported the flag and stopped. What that left was a target that
# guaranteed IQKVS_IT and no address at all, so a person who started the stack
# and ran the documented command met the etcd conformance run failing for want
# of an endpoint, every Redis table that needs a cluster or an access-control
# server skipping, and the memcached placement comparison reporting that it had
# not run, while the target itself reported success.
#
# The numbers are the compose file's published ports, and
# dev/integration/makefile_test.go reconciles the four places they are written
# with each other, so a port changed in one of them is a failure somebody reads
# rather than a target that quietly dials nothing.
#
# An operator pointing this run at a deployment of their own overrides any of
# them, and one they have no backend for they export empty: make leaves an
# environment variable that is set and empty alone, and a suite whose address is
# empty skips itself and lets the rest of the table run. The exception is the
# three variables a driver treats as required, IQKVS_REDIS_SERVERS,
# IQKVS_MEMCACHED_ADDR and IQKVS_ETCD_ENDPOINTS, which fail rather than skip: a
# run with the flag set and no server to talk to is a run that would otherwise
# pass by doing nothing.
#
# The addresses are this machine's, not the compose network's, because the test
# process runs here. The four proxy variables below are the other way round for
# the reason written there.
IQKVS_REDIS_SERVERS         ?= redis7=127.0.0.1:16379,redis8=127.0.0.1:16380,valkey8=127.0.0.1:16381,valkey9=127.0.0.1:16382
IQKVS_REDIS_CLUSTER         ?= 127.0.0.1:16384,127.0.0.1:16385,127.0.0.1:16386
IQKVS_REDIS_ACL_ADDR        ?= 127.0.0.1:16383
IQKVS_MEMCACHED_ADDR        ?= 127.0.0.1:21211
IQKVS_MEMCACHED_ADDR_SECOND ?= 127.0.0.1:21212
IQKVS_ETCD_ENDPOINTS        ?= 127.0.0.1:22379
IQKVS_ETCD_ENDPOINTS_ALT    ?= 127.0.0.1:22380
IQKVS_ETCD_CLUSTER          ?= 127.0.0.1:22381,127.0.0.1:22382,127.0.0.1:22383
IQKVS_DYNAMODB_ADDR         ?= 127.0.0.1:28000
IQKVS_CONSUL_ADDR           ?= 127.0.0.1:28500
IQKVS_FIRESTORE_ADDR        ?= 127.0.0.1:28080
# The SQL engines, under the compose profile sql (the SQL driver design, accepted). Each
# group of the SQL build adds its addresses inside its own block, here, in
# it_exports and in the integration target's report below.
# --- SQL: postgres-base
IQKVS_POSTGRES15_ADDR       ?= 127.0.0.1:25415
IQKVS_POSTGRES18_ADDR       ?= 127.0.0.1:25418
# --- SQL: mysql-base
IQKVS_MYSQL_ADDR            ?= 127.0.0.1:23384
IQKVS_MARIADB_ADDR          ?= 127.0.0.1:23318
# --- SQL: coverage
IQKVS_MYSQL9_ADDR           ?= 127.0.0.1:23397
IQKVS_MARIADB12_ADDR        ?= 127.0.0.1:23312
IQKVS_POSTGRES_PGBOUNCER_ADDR ?= 127.0.0.1:25440

# What the run says about where it is pointed.
#
# A value this file chose is printed, because a run that does not say which
# stack it reached is the run this whole block is about. A value the operator
# exported is named and not printed: an overridden address is their own
# deployment, it is the one that might carry a credential in it, and a test log
# is read by more people than a production log.
shown = $(if $(filter file,$(origin $(1))),$($(1)),set by the operator)

# Where the fault injector is, and how it reaches the one backend a driver suite
# puts it in front of.
#
# They are set here because nobody else can set them. The addresses of the
# backends themselves are the operator's, who knows which stack they are
# pointing at; these four are the compose network's own names and ports, which
# an operator has no way to invent and which the driver suites cannot read from
# dev/integration's resolver, because that resolver lives in the development
# module and a driver module must never require it. Two of the four names are
# the resolver's, so a job that exports them is setting them for both halves.
#
# Without them the two cases of checkpoint 3.4b that need a wire fault skipped
# themselves, and had skipped since they were written: the names appeared in no
# makefile, no compose file and no script, so `make integration` ran them as
# skips while reporting success. A wrong address here is a failure and not a
# skip, because the suites fail rather than skip once these are present, which
# is what keeps this block honest as the compose file changes.
#
# The proxy pair is a pair because the two numbers differ: a proxy is created
# with the address it listens on inside its container, and the test dials the
# port the compose file publishes on this machine. The first of the three
# published listeners is used, which leaves the other two for the suites that
# come after.
#
# An operator pointing this run at a stack of their own, with no fault injector
# in it, exports one of these empty: make leaves an environment variable that is
# set and empty alone, the suites skip when any of the four is empty, and the
# rest of the integration table still runs.
IQKVS_IT_TOXIPROXY_ADDR         ?= 127.0.0.1:18474
IQKVS_IT_MEMCACHED_UPSTREAM     ?= memcached:11211
IQKVS_IT_TOXIPROXY_PROXY_ADDR   ?= 127.0.0.1:18666
IQKVS_IT_TOXIPROXY_PROXY_LISTEN ?= 0.0.0.0:8666

# The addresses above, exported, which is the environment both the integration
# run and the coverage run with the stack up execute under. It is one list so
# that the two cannot come to point at different stacks.
it_exports = export IQKVS_REDIS_SERVERS="$(IQKVS_REDIS_SERVERS)"; \
	export IQKVS_REDIS_CLUSTER="$(IQKVS_REDIS_CLUSTER)"; \
	export IQKVS_REDIS_ACL_ADDR="$(IQKVS_REDIS_ACL_ADDR)"; \
	export IQKVS_MEMCACHED_ADDR="$(IQKVS_MEMCACHED_ADDR)"; \
	export IQKVS_MEMCACHED_ADDR_SECOND="$(IQKVS_MEMCACHED_ADDR_SECOND)"; \
	export IQKVS_ETCD_ENDPOINTS="$(IQKVS_ETCD_ENDPOINTS)"; \
	export IQKVS_ETCD_ENDPOINTS_ALT="$(IQKVS_ETCD_ENDPOINTS_ALT)"; \
	export IQKVS_ETCD_CLUSTER="$(IQKVS_ETCD_CLUSTER)"; \
	export IQKVS_DYNAMODB_ADDR="$(IQKVS_DYNAMODB_ADDR)"; \
	export IQKVS_CONSUL_ADDR="$(IQKVS_CONSUL_ADDR)"; \
	export IQKVS_FIRESTORE_ADDR="$(IQKVS_FIRESTORE_ADDR)"; \
	: SQL postgres-base; \
	export IQKVS_POSTGRES15_ADDR="$(IQKVS_POSTGRES15_ADDR)"; \
	export IQKVS_POSTGRES18_ADDR="$(IQKVS_POSTGRES18_ADDR)"; \
	: SQL mysql-base; \
	export IQKVS_MYSQL_ADDR="$(IQKVS_MYSQL_ADDR)"; \
	export IQKVS_MARIADB_ADDR="$(IQKVS_MARIADB_ADDR)"; \
	: SQL coverage; \
	export IQKVS_MYSQL9_ADDR="$(IQKVS_MYSQL9_ADDR)"; \
	export IQKVS_MARIADB12_ADDR="$(IQKVS_MARIADB12_ADDR)"; \
	export IQKVS_POSTGRES_PGBOUNCER_ADDR="$(IQKVS_POSTGRES_PGBOUNCER_ADDR)"; \
	export IQKVS_IT_TOXIPROXY_ADDR="$(IQKVS_IT_TOXIPROXY_ADDR)"; \
	export IQKVS_IT_MEMCACHED_UPSTREAM="$(IQKVS_IT_MEMCACHED_UPSTREAM)"; \
	export IQKVS_IT_TOXIPROXY_PROXY_ADDR="$(IQKVS_IT_TOXIPROXY_PROXY_ADDR)"; \
	export IQKVS_IT_TOXIPROXY_PROXY_LISTEN="$(IQKVS_IT_TOXIPROXY_PROXY_LISTEN)";

# The integration run reaches every module, and it has to iterate them the way
# verify does rather than name package patterns from the root. Every remote
# driver is a module of its own, so ./driver/... from here matches only the
# drivers that are packages of the root module, and the pattern reported that it
# matched nothing for ./dev/integration/... as well. A run that reported success
# while executing no test of a nested module is worse than a failing one,
# because it looks like evidence.
#
# Which packages run is decided twice, because one rule is not enough. The
# directory pattern takes the driver suites and this repository's own
# integration package, which is where nearly all of this work is. The second
# rule takes any package whose sources name the flag that gates an integration
# test, whatever directory it sits in, and it exists because a check that can
# only run against the live stack had come to live outside the pattern: the one
# that re-reads every committed driver descriptor from the backends and compares
# it with the snapshot the capability matrix is generated from is in the table
# generator's own package, so the documented command never ran it and the only
# way it ever ran was somebody naming the package by hand. A snapshot nothing
# re-reads is a photograph that ages silently, which is the price the matrix was
# generated at, and the price is only worth paying while the re-reading runs.
.PHONY: integration
integration:
	@echo "==> integration"
	@if [ -z "$${IQKVS_IT:-}" ]; then echo "set IQKVS_IT=1 and start dev/integration/compose.yml first"; exit 1; fi
	@echo "  redis: $(call shown,IQKVS_REDIS_SERVERS)"
	@echo "  redis cluster: $(call shown,IQKVS_REDIS_CLUSTER), access control: $(call shown,IQKVS_REDIS_ACL_ADDR)"
	@echo "  memcached: $(call shown,IQKVS_MEMCACHED_ADDR), $(call shown,IQKVS_MEMCACHED_ADDR_SECOND)"
	@echo "  etcd: $(call shown,IQKVS_ETCD_ENDPOINTS), $(call shown,IQKVS_ETCD_ENDPOINTS_ALT), cluster $(call shown,IQKVS_ETCD_CLUSTER)"
	@echo "  dynamodb: $(call shown,IQKVS_DYNAMODB_ADDR), consul: $(call shown,IQKVS_CONSUL_ADDR), firestore: $(call shown,IQKVS_FIRESTORE_ADDR)"
	@# --- SQL: postgres-base
	@echo "  postgres: $(call shown,IQKVS_POSTGRES15_ADDR), $(call shown,IQKVS_POSTGRES18_ADDR)"
	@# --- SQL: mysql-base
	@echo "  mysql: $(call shown,IQKVS_MYSQL_ADDR), mariadb: $(call shown,IQKVS_MARIADB_ADDR)"
	@# --- SQL: coverage
	@echo "  mysql 9: $(call shown,IQKVS_MYSQL9_ADDR), mariadb 12: $(call shown,IQKVS_MARIADB12_ADDR), pgbouncer: $(call shown,IQKVS_POSTGRES_PGBOUNCER_ADDR)"
	@echo "  fault injection: control $(call shown,IQKVS_IT_TOXIPROXY_ADDR), listener $(call shown,IQKVS_IT_TOXIPROXY_PROXY_ADDR) to $(call shown,IQKVS_IT_MEMCACHED_UPSTREAM)"
	@$(it_exports) \
	failed=0; \
	for m in $(MODULES); do \
		pkgs=$$( cd $$m && $(GO) list -f '{{.ImportPath}} {{.Dir}}' ./... 2>/dev/null | while read -r path dir; do \
			if echo "$$path" | grep -qE '/drivers?/|/dev/integration'; then echo "$$path"; \
			elif grep -q IQKVS_IT "$$dir"/*.go 2>/dev/null; then echo "$$path"; fi; \
		done ); \
		if [ -z "$$pkgs" ]; then continue; fi; \
		echo "  $$m"; \
		( cd $$m && $(GO) test -race -p $(RACEP) $(TESTFLAGS) $$pkgs ) || failed=1; \
	done; \
	exit $$failed

## ---------------------------------------------------------------------- module maintenance

.PHONY: api-update
api-update:
	@$(GO) run ./$(TOOLDIR)/apisnapshot --update
	@$(GO) run ./$(TOOLDIR)/apisnapshot --update --pkg ./codec --out dev/gates/api-codec.txt
	@$(GO) run ./$(TOOLDIR)/escapediff --update

.PHONY: generate
generate:
	@echo "==> generate"
	$(call run_tool,dsngen,)
	$(call run_tool,benchtables,)
	$(call run_tool,depstable,--check)
	$(call run_tool,register,--check)
	$(call run_tool,apireview,)

.PHONY: bump-root
bump-root:
	@test -n "$(VERSION)" || (echo "usage: make bump-root VERSION=vX.Y.Z"; exit 1)
	@for m in $(MODULES); do \
		if [ "$$m" != "." ] && grep -q 'github.com/iqhive/iqkvs ' $$m/go.mod; then \
			echo "  $$m"; (cd $$m && $(GO) mod edit -require=github.com/iqhive/iqkvs@$(VERSION)); \
		fi; \
	done

# A vulnerability scan of each released module on its own terms.
#
# Running govulncheck inside the workspace scans the highest version of every
# dependency across all the modules at once, which is not what a consumer of one
# module resolves: a module carrying a vulnerable requirement is hidden by any
# sibling that requires a newer one. The tool takes no alternate go.mod, so each
# module is copied out of the tree and, if it requires the root, given a
# replacement pointing at this root, which is the only way to resolve a root
# version that is not published yet. The copy is why nothing in the working tree
# is touched.
#
# The development module is left out because it has no terms of its own: it is
# never released, it already replaces the root and the drivers by relative path,
# and the workspace is the only graph it ever builds in. The security workflow
# scans it as part of the workspace, which for that module is the right answer.
.PHONY: vulncheck
vulncheck:
	@echo "==> vulncheck"
	@if ! command -v govulncheck >/dev/null 2>&1; then \
		echo "  skip: govulncheck is not installed"; \
		echo "  go install golang.org/x/vuln/cmd/govulncheck@v1.8.0"; \
		exit 0; \
	fi; \
	status=0; \
	for m in $(MODULES); do \
		case $$m in ./dev|./dev/*) continue;; esac; \
		echo "  $$m"; \
		scratch=$$(mktemp -d); \
		cp -a $$m/. $$scratch/; \
		: 'a replace for every module of this repository the copy requires, not only the root: drivers/standard, cmd/iqkvsctl and examples require siblings, and a scratch copy with only the root replaced cannot resolve them'; \
		for dep in $$(grep -oE 'github\.com/iqhive/iqkvs(/[A-Za-z0-9._/-]+)?' $$m/go.mod | sort -u); do \
			suffix=$${dep#github.com/iqhive/iqkvs}; \
			printf '\nreplace %s => %s%s\n' "$$dep" "$(CURDIR)" "$$suffix" >> $$scratch/go.mod; \
		done; \
		( cd $$scratch && GOWORK=off govulncheck ./... ) || status=1; \
		rm -rf $$scratch; \
	done; \
	exit $$status

# A bill of materials per released module.
#
# It goes under bin/, which is build output this repository already ignores,
# because a bill of materials is generated for a release rather than committed;
# the release workflow generates the one it publishes itself.
#
# It is generated with the workspace switched off, because inside the workspace
# the generator resolves every module at once and writes the same document for
# all of them: the root module's bill came out listing the four drivers and
# everything they depend on, when having no third-party dependency at all is
# what the root module is. With the workspace off, a module whose root tag is
# not published yet cannot be resolved, and that is reported as pending the way
# tidy-check reports it rather than written out wrong.
SBOMDIR ?= $(CURDIR)/bin/sbom

.PHONY: sbom
sbom:
	@echo "==> sbom"
	@if ! command -v cyclonedx-gomod >/dev/null 2>&1; then \
		echo "  skip: cyclonedx-gomod is not installed"; \
		echo "  go install github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod@v1.12.0"; \
		exit 0; \
	fi; \
	mkdir -p $(SBOMDIR); \
	for m in $(MODULES); do \
		case $$m in ./dev|./dev/*) continue;; esac; \
		name=$$(echo "$${m#./}" | tr '/' '-'); \
		if [ "$$name" = "." ]; then name=root; fi; \
		if ! ( cd $$m && GOWORK=off $(GO) list -m -e -f '{{if .Error}}{{.Error}}{{end}}' github.com/iqhive/iqkvs 2>/dev/null | grep -q . ); then \
			( cd $$m && GOWORK=off cyclonedx-gomod mod -json -licenses ) > $(SBOMDIR)/$$name.cdx.json; \
			echo "  $$m -> $(SBOMDIR)/$$name.cdx.json"; \
		else \
			echo "  $$m: pending, it requires a root tag that is not published yet"; \
		fi; \
	done

## ---------------------------------------------------------------------- verify

.PHONY: compat-check
compat-check:
	@echo "==> compat-check"
	@$(GO) run ./dev/release/cmd/compat --check

# Every module in this repository is built against one tree, so each one has to
# require the root at the version that tree is released as, and has to build
# against it with the workspace switched off. Nothing else here checks that:
# deps-check reads the requirement graph rather than the code, compat-check
# compares the manifest with the same requirement, consumer-check exercises a
# module of its own, and cgo0 and generate-check run inside the workspace. The
# four driver modules required a root tag that does not contain half of what
# they import, and all five of those checks passed over them.
.PHONY: lockstep-check
lockstep-check:
	@echo "==> lockstep-check"
	@$(GO) run ./dev/release/cmd/lockstep

# Every module built with the workspace switched off, so that nothing is
# supplied by path except what a module's own go.mod replaces, which is the
# graph a consumer of a published module resolves. The workspace hides a
# missing or wrong requirement, and lockstep-check above supplies the root and
# its siblings by path, so neither sees what a consumer would.
#
# A module that requires a version of the root, or of a sibling, that no tag on
# the remote publishes cannot be resolved by anybody, and its build would fail on
# that and say nothing about the module. It is reported as pending instead,
# naming what it waits for, the way tidy-check reports the same state. Every
# nested module but dev, which replaces the root and every sibling it requires
# by path, was in it when this was written, because no version is tagged on
# origin; the CI job that ran this loop without the distinction failed on every
# nested module the tree then had except dev. A module is pending only on a
# requirement that is neither replaced in its go.mod nor tagged on the remote;
# any other failure fails.
#
# It asks the remote rather than the local tags, since a tag that was cut and
# never pushed publishes nothing, and a remote it cannot ask is a failure rather
# than a reason to call everything pending.
PUBLISHED_REMOTE ?= origin

.PHONY: published-check
published-check:
	@echo "==> published-check"
	@refs=$$(git ls-remote --tags $(PUBLISHED_REMOTE)) || { echo "  cannot list the tags on $(PUBLISHED_REMOTE)"; exit 1; }; \
	status=0; \
	for m in $(MODULES); do \
		waits=""; \
		for req in $$(cd $$m && $(GO) mod edit -print | awk ' \
			$$1 == "replace" && $$2 == "(" { inrep = 1; next } \
			$$1 == "require" && $$2 == "(" { inreq = 1; next } \
			$$1 == ")" { inrep = 0; inreq = 0; next } \
			$$1 == "replace" { rep[$$2] = 1; next } \
			inrep { rep[$$1] = 1; next } \
			$$1 == "require" { req[$$2] = $$3; next } \
			inreq { req[$$1] = $$2; next } \
			END { for (p in req) if (p ~ /^github\.com\/iqhive\/iqkvs(\/|$$)/ && !(p in rep)) print p "@" req[p] }' | sort); do \
			path=$${req%@*}; version=$${req#*@}; sub=$${path#github.com/iqhive/iqkvs}; \
			tag=$${sub#/}$${sub:+/}$$version; \
			printf '%s\n' "$$refs" | awk -v want="refs/tags/$$tag" '$$2 == want { found = 1 } END { exit !found }' || waits="$$waits $$tag"; \
		done; \
		if [ -n "$$waits" ]; then \
			echo "  $$m: pending, it requires what no tag on $(PUBLISHED_REMOTE) publishes:$$waits"; \
			continue; \
		fi; \
		echo "  $$m"; \
		( cd $$m && GOWORK=off $(GO) build ./... ) || status=1; \
	done; \
	exit $$status

# The overhead waivers and the artefact the release publishes, held to each
# other. A cell on the single-key path that is beyond the allowance its own run
# priced it against and that no waiver admits is a driver published past the
# section 3 budget in silence, and a waiver about no such cell is a paragraph
# of the release notes with no measurement behind it. Nothing else here reads
# either: benchgate reads the artefact's manifest and counts its cells without
# reading what any of them says, and until now nothing read the register at all,
# which is how two measurements came to owe a waiver to release notes that
# had none.
#
# The tracking issue section 39 also asks for is required at release time
# rather than here, because a tree whose waivers are right and whose issues are
# not yet filed is a tree that may be worked in. The release workflow passes
# --require-issue.
.PHONY: waivers-check
waivers-check:
	@echo "==> waivers-check"
	@$(GO) run ./dev/release/cmd/waivers --check

# The order this release's tags are cut in, and everything that would refuse it
# before the first push. It is printed rather than written down because the rule
# that creates the order is tagcheck's own.
.PHONY: release-plan
release-plan:
	@$(GO) run ./dev/release/cmd/tagcheck -plan

.PHONY: verify
verify: fmt-check vet lint unsafe-check actions-check artefact-check compat-markers nav-check deps-check compat-check lockstep-check waivers-check tidy-check consumer-check test-race checkptr cgo0 jsonv2-check gates apidiff generate-check docs-check readme-check docs-api-check docs-build bench-smoke
	@echo "==> verify OK"
