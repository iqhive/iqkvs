package dsn

import (
	"fmt"
	"sort"
	"strings"
)

// Kind names how a connection-string parameter is read.
type Kind string

// The kinds a parameter can have. Each corresponds to one accessor on Params,
// so a grammar and the code that reads it cannot describe different syntax.
const (
	KindString   Kind = "string"
	KindBool     Kind = "bool"
	KindInt      Kind = "int"
	KindInt64    Kind = "int64"
	KindSize     Kind = "size"
	KindDuration Kind = "duration"
	KindList     Kind = "list"
	KindEnum     Kind = "enum"
)

// Syntax describes what a kind accepts, for a reader of the grammar.
func (k Kind) Syntax() string {
	switch k {
	case KindBool:
		return "true|false"
	case KindInt, KindInt64:
		return "integer"
	case KindSize:
		return "size, such as 64KiB or 2MB"
	case KindDuration:
		return "duration, such as 100ms or 5s"
	case KindList:
		return "comma-separated list"
	case KindEnum:
		return "one of a fixed set"
	default:
		return "string"
	}
}

// Param describes one query parameter of a driver's connection string.
type Param struct {
	// Name is the parameter as it appears in the query string.
	Name string
	// Field is the configuration field it sets.
	Field string
	// Kind is how the value is read.
	Kind Kind
	// Values lists the permitted values, for an enum.
	Values []string
	// Secret marks a parameter whose value must never be printed.
	Secret bool
	// Doc is the one-line description taken from the field.
	Doc string
}

// Grammar describes a driver's whole connection string.
//
// It is generated from the configuration struct rather than written by hand,
// because a grammar maintained separately from the code that reads it
// describes the parameters a driver used to have.
type Grammar struct {
	// Schemes are the schemes this driver answers to.
	Schemes []string
	// Host, User, Password and Path name the configuration fields bound to
	// those parts of the connection string. Each is empty when the driver
	// binds nothing to that part.
	Host, User, Password, Path string
	// Params are the query parameters, in the order the driver declares them.
	Params []Param
}

// Syntax renders the shape of the connection string on one line.
func (g Grammar) Syntax() string {
	var b strings.Builder
	switch len(g.Schemes) {
	case 0:
		b.WriteString("<scheme>")
	default:
		b.WriteString(strings.Join(g.Schemes, "|"))
	}
	b.WriteString("://")
	switch {
	case g.User != "" && g.Password != "":
		b.WriteString("[user[:password]@]")
	case g.User != "":
		b.WriteString("[user@]")
	case g.Password != "":
		b.WriteString("[:password@]")
	}
	if g.Host != "" {
		b.WriteString("host[,host...]")
	}
	if g.Path != "" {
		b.WriteString("/path")
	}
	if len(g.Params) > 0 {
		b.WriteString("[?")
		names := make([]string, 0, len(g.Params))
		for _, p := range g.Params {
			names = append(names, p.Name+"=")
		}
		sort.Strings(names)
		b.WriteString(strings.Join(names, "&"))
		b.WriteString("]")
	}
	return b.String()
}

// String renders the syntax followed by one line per parameter.
func (g Grammar) String() string {
	var b strings.Builder
	b.WriteString(g.Syntax())
	if len(g.Params) == 0 {
		return b.String()
	}
	b.WriteString("\n")

	width := 0
	for _, p := range g.Params {
		if len(p.Name) > width {
			width = len(p.Name)
		}
	}
	for _, p := range g.Params {
		accepts := p.Kind.Syntax()
		if p.Kind == KindEnum {
			accepts = strings.Join(p.Values, "|")
		}
		fmt.Fprintf(&b, "\n  %-*s  %s", width, p.Name, accepts)
		if p.Doc != "" {
			fmt.Fprintf(&b, "  — %s", p.Doc)
		}
		if p.Secret {
			b.WriteString(" (never printed)")
		}
	}
	return b.String()
}
