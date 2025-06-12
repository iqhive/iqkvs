// Package markers finds and rewrites the generated regions in Markdown files.
//
// A generated region looks like this:
//
//	<!-- benchtable:release:headline -->
//	...body owned by a generator...
//	<!-- /benchtable -->
//
// Every performance table in the documentation lives in one, so that no number
// is typed by hand and drift is detectable.
package markers

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	openRe  = regexp.MustCompile(`^<!--\s*benchtable:([A-Za-z0-9_.-]+):([A-Za-z0-9_.-]+)\s*-->\s*$`)
	closeRe = regexp.MustCompile(`^<!--\s*/benchtable\s*-->\s*$`)
)

// Region is one generated block in one file.
type Region struct {
	Suite string
	Cell  string
	// Body is the current content between the markers, without the markers.
	Body string
	// start and end are line indices: start is the opening marker, end the
	// closing one.
	start, end int
}

// File is a Markdown file with its generated regions located.
type File struct {
	Path    string
	Regions []Region
	lines   []string
}

// Scan finds every Markdown file under the given paths that contains at least
// one generated region.
func Scan(root string, paths []string) ([]*File, error) {
	var out []*File
	for _, p := range paths {
		full := filepath.Join(root, p)
		info, err := os.Stat(full)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		var candidates []string
		switch {
		case info.IsDir():
			werr := filepath.WalkDir(full, func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !d.IsDir() && strings.HasSuffix(path, ".md") {
					candidates = append(candidates, path)
				}
				return nil
			})
			if werr != nil {
				return nil, werr
			}
		default:
			candidates = append(candidates, full)
		}

		for _, c := range candidates {
			f, perr := Parse(c)
			if perr != nil {
				return nil, perr
			}
			if len(f.Regions) > 0 {
				out = append(out, f)
			}
		}
	}
	return out, nil
}

// Parse reads one file and locates its generated regions.
func Parse(path string) (*File, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(b), "\n")
	f := &File{Path: path, lines: lines}

	for i := 0; i < len(lines); i++ {
		m := openRe.FindStringSubmatch(lines[i])
		if m == nil {
			continue
		}
		end := -1
		for j := i + 1; j < len(lines); j++ {
			if closeRe.MatchString(lines[j]) {
				end = j
				break
			}
			if openRe.MatchString(lines[j]) {
				return nil, fmt.Errorf("%s:%d: a generated region opens before the previous one closes", path, j+1)
			}
		}
		if end < 0 {
			return nil, fmt.Errorf("%s:%d: generated region %s:%s is never closed", path, i+1, m[1], m[2])
		}
		f.Regions = append(f.Regions, Region{
			Suite: m[1], Cell: m[2],
			Body:  strings.Join(lines[i+1:end], "\n"),
			start: i, end: end,
		})
		i = end
	}
	return f, nil
}

// Render returns the file's contents with each region's body replaced by the
// value the renderer returns for it.
func (f *File) Render(render func(Region) (string, error)) ([]byte, error) {
	out := make([]string, 0, len(f.lines))
	next := 0
	for _, r := range f.Regions {
		out = append(out, f.lines[next:r.start+1]...)
		body, err := render(r)
		if err != nil {
			return nil, fmt.Errorf("%s: region %s:%s: %w", f.Path, r.Suite, r.Cell, err)
		}
		body = strings.Trim(body, "\n")
		if body != "" {
			out = append(out, strings.Split(body, "\n")...)
		}
		next = r.end
	}
	out = append(out, f.lines[next:]...)
	return []byte(strings.Join(out, "\n")), nil
}

// Original returns the file's current contents.
func (f *File) Original() []byte {
	return []byte(strings.Join(f.lines, "\n"))
}
