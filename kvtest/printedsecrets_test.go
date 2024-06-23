package kvtest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The construction the check exists for, and every near neighbour of it that is
// not a leak, written out as source and read the way the check reads a package.
//
// Each case is a whole file rather than a fragment because that is what the
// check is given, and the negative cases are the ones worth having: a check
// that flagged a message reporting a length would send the next author back to
// printing the credential.
func TestTheCheckFindsAMessageThatPrintsWhatItFound(t *testing.T) {
	for _, c := range []struct {
		name   string
		source string
		want   string
	}{
		{
			name: "TheConstructionItself",
			source: `if strings.Contains(rendered, password) {
				t.Errorf("the rendering carries the password: %s", rendered)
			}`,
			want: "rendered",
		},
		{
			name: "TheTextReachedThroughAMethod",
			source: `if strings.Contains(err.Error(), password) {
				t.Errorf("the refusal carries the password: %v", err)
			}`,
			want: "err",
		},
		{
			name: "TheOperandOfThePrinterThatMadeIt",
			source: `if strings.Contains(fmt.Sprintf("%+v", report), password) {
				t.Errorf("the report carries the password: %+v", report)
			}`,
			want: "report",
		},
		{
			name: "ACredentialNamedOnlyByWhatItWasBoundTo",
			source: `for _, fragment := range []string{"SUPERSECRETKEYMATERIAL"} {
				if strings.Contains(refusal, fragment) {
					t.Errorf("the refusal repeats it: %s", refusal)
				}
			}`,
			want: "refusal",
		},
		{
			name: "AFatalOneUnderAPrefixSearch",
			source: `if strings.HasPrefix(rendered, apiKey) {
				t.Fatalf("it begins with the credential: %q", rendered)
			}`,
			want: "rendered",
		},
		{
			name: "TheLengthAMessageShouldReportInstead",
			source: `if strings.Contains(rendered, password) {
				t.Errorf("the rendering of %d bytes carries the password", len(rendered))
			}`,
			want: "",
		},
		{
			name: "TheVerbAMessageMayName",
			source: `if strings.Contains(fmt.Sprintf(verb, value), password) {
				t.Errorf("%s printed it, in %d bytes", verb, len(value))
			}`,
			want: "",
		},
		{
			name: "TheDescribingHelperTwoPackagesHereAlreadyWrote",
			source: `if strings.Contains(rendered, password) {
				t.Errorf("%s", describeRendering("Config.String()", rendered))
			}`,
			want: "",
		},
		{
			name: "AHelperThatIsNotOneOfThose",
			source: `if strings.Contains(rendered, password) {
				t.Errorf("the rendering carries the password: %s", tidy(rendered))
			}`,
			want: "tidy(rendered)",
		},
		{
			name: "TheBranchWhereTheCredentialIsAbsent",
			source: `if !strings.Contains(rendered, password) {
				t.Errorf("the rendering no longer carries it: %s", rendered)
			}`,
			want: "",
		},
		{
			name: "ASearchForSomethingThatIsNotACredential",
			source: `if strings.Contains(document, heading) {
				t.Errorf("the mapping document's row reads %q", document)
			}`,
			want: "",
		},
		{
			name: "TheNeedleAMessageMayName",
			source: `if strings.Contains(message, password) {
				t.Errorf("the message contains %q", password)
			}`,
			want: "",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			source := "package scratch\n\nfunc scratch() {\n" + c.source + "\n}\n"
			if err := os.WriteFile(filepath.Join(dir, "scratch.go"), []byte(source), 0o600); err != nil {
				t.Fatalf("writing the fixture: %v", err)
			}
			complaints, err := CheckPrintedSecrets(dir)
			if err != nil {
				t.Fatalf("reading the fixture: %v", err)
			}
			switch {
			case c.want == "" && len(complaints) > 0:
				t.Errorf("a message that discloses nothing was reported: %s", strings.Join(complaints, "; "))
			case c.want == "":
			case len(complaints) != 1:
				t.Fatalf("a message that prints what it found was reported %d times: %s", len(complaints), strings.Join(complaints, "; "))
			case !strings.Contains(complaints[0], c.want):
				t.Errorf("the complaint does not name %s: %s", c.want, complaints[0])
			}
		})
	}
}

// A package with none of the construction in it is reported as clean, and a
// directory that is not there is an error rather than a clean answer.
//
// The second half is the half worth having: a walk that reported nothing for a
// path it could not read would pass every gate built on it by being pointed at
// the wrong place.
func TestTheCheckSeparatesACleanPackageFromOneItCannotRead(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "clean.go"), []byte("package clean\n"), 0o600); err != nil {
		t.Fatalf("writing the fixture: %v", err)
	}
	complaints, err := CheckPrintedSecrets(dir)
	if err != nil {
		t.Fatalf("reading a clean package: %v", err)
	}
	if len(complaints) != 0 {
		t.Errorf("a clean package was reported: %s", strings.Join(complaints, "; "))
	}
	if _, err := CheckPrintedSecrets(filepath.Join(dir, "absent")); err == nil {
		t.Error("a directory that is not there was read as a package with nothing wrong in it")
	}
}

// Every package of the root module is held to the rule, which is what makes it
// a rule rather than a tidying of three files.
//
// It walks the module rather than this package because the construction was
// written in three packages by three people, and a check that only read its own
// would have found none of them. The driver modules are left to their own
// suites, because this one cannot fail on a tree it does not build: each of the
// four calls [CheckPrintedSecrets] over its own directory in a test of the same
// name. That sentence described nothing for a while, and two files were written
// in the meantime in a module no gate covered, which is why it now names the
// test rather than the arrangement.
func TestNoFailureMessageInTheRootModulePrintsWhatItFound(t *testing.T) {
	root, err := rootModuleDir()
	if err != nil {
		t.Fatalf("finding the root module: %v", err)
	}
	packages, err := rootModulePackages(root)
	if err != nil {
		t.Fatalf("walking the root module: %v", err)
	}
	if len(packages) < 2 {
		t.Fatalf("the walk found %d package directories, so it is not walking the module", len(packages))
	}

	left := messagesLeftToTheirOwner()
	used := make([]bool, len(left))
	for _, dir := range packages {
		complaints, err := CheckPrintedSecrets(dir)
		if err != nil {
			t.Fatalf("reading %s: %v", dir, err)
		}
		where, err := filepath.Rel(root, dir)
		if err != nil {
			where = dir
		}
		for _, complaint := range complaints {
			full := where + "/" + complaint
			exempted := false
			for i, entry := range left {
				if strings.Contains(full, entry.file) && strings.Contains(full, "prints "+entry.prints+",") {
					used[i] = true
					exempted = true
				}
			}
			if !exempted {
				t.Errorf("%s", full)
			}
		}
	}
	for i, entry := range left {
		if !used[i] {
			t.Errorf("%s no longer prints %s under a search for a credential, so the entry that excused it is stale and goes; it was left there because %s",
				entry.file, entry.prints, entry.why)
		}
	}
}

// waived is one message this gate knows about and does not fail on.
type waived struct {
	// file is where it is, and prints is what it prints, which together name
	// the message without depending on a line number that moves.
	file, prints string
	// why is what a reader is owed, because an exemption without a reason is a
	// rule with a hole in it.
	why string
}

// messagesLeftToTheirOwner returns the messages this gate has found and does
// not fail on.
//
// It is driven in both directions, which is what stops it becoming a list
// nobody can retire. A message that is not here fails the gate, and an entry
// here that no longer matches anything fails it too, so the day the owner
// rewrites the message the entry is deleted rather than left standing as a
// warning about something already fixed.
//
// It is empty, and that is the state it is meant to be in. The one entry it
// carried was the file driver's, which quoted a whole captured log at the
// moment that log was found to hold the key or the value a caller had stored;
// its owner has rewritten the message to name what it found and whereabouts,
// so the entry went the way this comment says an entry goes. The next one is a
// debt somebody has taken on rather than the way things are.
func messagesLeftToTheirOwner() []waived { return nil }

// rootModuleDir returns the directory holding the root module's go.mod.
func rootModuleDir() (string, error) {
	here, err := filepath.Abs(".")
	if err != nil {
		return "", err
	}
	dir, _, _, err := enclosingModule(here)
	return dir, err
}

// rootModulePackages returns every directory of the root module that holds Go
// source.
//
// A directory with a go.mod of its own is another module and is skipped with
// everything under it, which is what keeps the driver modules and the
// development module out of a walk made from here.
func rootModulePackages(root string) ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			return nil
		}
		name := entry.Name()
		if path != root {
			if strings.HasPrefix(name, ".") || name == "testdata" {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
				return filepath.SkipDir
			}
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		for _, file := range entries {
			if !file.IsDir() && strings.HasSuffix(file.Name(), ".go") {
				dirs = append(dirs, path)
				return nil
			}
		}
		return nil
	})
	return dirs, err
}
