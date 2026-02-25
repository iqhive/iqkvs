// Command imagepin refreshes the container image digests in a compose file.
//
// Images are pinned by digest because a tag is a mutable pointer: a conformance
// or benchmark result against "whatever the tag meant that day" is not
// reproducible. Refreshing them is therefore a deliberate act that shows up in
// a diff, which is what this command produces.
//
// Each pinned image carries its human-readable tag in the comment line above
// it; that comment is the source of truth for what to re-resolve.
//
//	# redis:8.2
//	image: redis@sha256:...
//
// Usage:
//
//	go run ./dev/tools/cmd/imagepin dev/integration/compose.yml
package main

import (
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strings"
)

var (
	commentRe = regexp.MustCompile(`^(\s*)#\s*(\S+:[^\s]+)\s*$`)
	imageRe   = regexp.MustCompile(`^(\s*image:\s*)(\S+?)@sha256:[0-9a-f]{64}\s*$`)
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: imagepin <compose-file>")
		os.Exit(2)
	}
	path := os.Args[1]

	b, err := os.ReadFile(path)
	if err != nil {
		fatal(err)
	}
	lines := strings.Split(string(b), "\n")

	changed := 0
	for i := 1; i < len(lines); i++ {
		m := imageRe.FindStringSubmatch(lines[i])
		if m == nil {
			continue
		}
		c := commentRe.FindStringSubmatch(lines[i-1])
		if c == nil {
			fmt.Fprintf(os.Stderr, "%s:%d: pinned image has no tag comment above it; add one so it can be re-resolved\n", path, i+1)
			os.Exit(1)
		}
		tag := c[2]

		digest, derr := resolve(tag)
		if derr != nil {
			fatal(fmt.Errorf("resolving %s: %w", tag, derr))
		}
		want := m[1] + m[2] + "@" + digest
		if lines[i] != want {
			fmt.Printf("%s -> %s\n", tag, digest)
			lines[i] = want
			changed++
		}
	}

	if changed == 0 {
		fmt.Println("imagepin: all digests are current")
		return
	}
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("imagepin: updated %d image(s) in %s\n", changed, path)
}

func resolve(tag string) (string, error) {
	out, err := exec.Command("docker", "buildx", "imagetools", "inspect",
		tag, "--format", "{{.Manifest.Digest}}").Output()
	if err != nil {
		return "", err
	}
	digest := strings.TrimSpace(string(out))
	if !strings.HasPrefix(digest, "sha256:") {
		return "", fmt.Errorf("unexpected digest %q", digest)
	}
	return digest, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "imagepin:", err)
	os.Exit(1)
}
