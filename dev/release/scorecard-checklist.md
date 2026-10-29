# Supply-chain checklist

OpenSSF Scorecard runs only on public repositories, and this one is private
while it is pre-v1. The exit criterion is a score, so until the tool can run,
this file records each check it runs, what this repository does about it, and
which ones cannot be satisfied yet.

The list is Scorecard v5.5.0's, read from `docs/checks/internal/checks.yaml` in
its repository on 2026-09-21: twenty checks. `.github/workflows/scorecard.yml`
runs the real thing, and publishes its results, the first time the workflow
runs on a public repository; until then it is skipped.

| Check | State | Where |
|---|---|---|
| Binary-Artifacts | No binaries are committed, and a check fails the build if one is. | `dev/tools/cmd/artefactcheck`, `.gitignore` |
| Branch-Protection | **Not configured.** Needs repository settings, which a person applies. | `dev/release/github-chrome.sh` lists it under "not automated" |
| CI-Tests | Every pull request that changes code runs lint, the race tests on Linux and the gates, and every push to main that changes code runs the full Linux set: the race tests at the current and previous Go under every tag set, coverage, GOAMD64=v3 and the integration suites. A `ci:full` label or a manual run gives any branch the full set. The full set includes the Windows race legs at both Go versions, on the self-hosted Windows runners, and the macOS legs run on GitHub-hosted runners only on a manual run with `hosted_os`. A pull request from a fork never runs on the self-hosted runners: once the repository is public it runs lint, the race tests at the current Go, the gates and the documentation checks on GitHub-hosted runners, and a maintainer who has read it runs the rest by hand; actionscheck refuses a job that would send it elsewhere. A pull request that changes only prose runs the docs workflow's checks and no Go tests, since it changed none. | `.github/workflows/ci.yml`, `.github/workflows/docs.yml` |
| CII-Best-Practices | **Not applied for.** The badge is an application a person makes. | — |
| Code-Review | One maintainer's approval is asked for, from a core owner for core packages, and **nothing enforces it** until branch protection does; so far one maintainer has committed everything, which Scorecard scores as unreviewed. | `CODEOWNERS`, `GOVERNANCE.md` |
| Contributors | One organisation so far; Scorecard wants several. | — |
| Dangerous-Workflow | No `pull_request_target`, and no other trigger anybody can cause (`issue_comment`, `workflow_run` and the like), enforced mechanically. | `dev/tools/cmd/actionscheck` |
| Dependency-Update-Tool | No automated version-update tool is configured. | — |
| Fuzzing | Native Go fuzz targets, a weekly campaign whenever main has changed, a cumulative ledger. Scorecard detects Go fuzz functions in the tree. | `.github/workflows/fuzz-campaign.yml`, `.github/workflows/campaigns.yml`, `dev/fuzz/ledger.json` |
| License | Apache-2.0. | `LICENSE` |
| Maintained | Continuous commits. Scorecard also scores zero for a repository created in the last ninety days, which it counts from when the repository becomes visible to it. | — |
| Packaging | Released as Go modules, by tag, through the module proxy. **Scorecard credits a Go packaging workflow only when it uses `goreleaser/goreleaser-action`**, which a library with no binaries has no use for, so this check is expected to score low and the release is still packaged. | `.github/workflows/release.yml` |
| Pinned-Dependencies | Actions pinned by commit SHA, tools installed by `go install` at a full version, container images by digest, module versions by allowlist. | `actionscheck`, `imagepin`, `depcheck`, every workflow |
| SAST | vet, staticcheck, golangci-lint and gosec on every change to code; CodeQL, complete, on every change to code and weekly, runs when the repository is public or Advanced Security is enabled. | `.github/workflows/ci.yml`, `.github/workflows/codeql.yml` |
| SBOM | The release workflow is configured to generate a CycloneDX bill of materials for the published module. Verify the attached artifact for each release. | `.github/workflows/release.yml`, "Software bill of materials for this module" |
| Security-Policy | Private reporting, ninety-day coordinated disclosure. | `SECURITY.md` |
| Signed-Releases | The release workflow is configured to attest its files through Sigstore and attach `*.sigstore.json` bundles. Verify those artifacts for each release before treating the signing criterion as met. | `.github/workflows/release.yml`, "Attest the release's files" |
| Token-Permissions | Read-only by default; write granted per job. The one `actions: write` is the campaigns workflow's, which dispatches the long runs, checks nothing out and runs on its schedule or by hand. | every workflow; `actionscheck` refuses a write default |
| Vulnerabilities | govulncheck per module, on every change to a module's requirements and weekly, and on each released module with the workspace off before a release. | `.github/workflows/security.yml`, `govulncheck ./...` |
| Webhooks | Not visible from the repository. Scorecard checks that each webhook has a secret, which only an administrator can see or set. | — |

## Blocked until the repository is public

- Scorecard itself, CodeQL code scanning, dependency review and secret
  scanning alerts, and the proxy and pkg.go.dev check at the end of a release.

Each is present as a job that starts working the moment the condition is met,
rather than as something to remember later. None of them is a placeholder:
the CodeQL job builds every module into its database, and the Scorecard job
is the action's own publishing configuration.

## Blocked on a person

Branch protection, a rule on who may create a release tag, the CII badge and
webhook secrets are settings or applications rather than files.
`dev/release/github-chrome.sh` lists them under "not automated", and nothing in
this repository runs that script. Two such settings are already on: the tag
ruleset "release tags are immutable", which refuses an update or a deletion of
a release tag, and release immutability.
